#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""Select, run, compose and resume local development verification."""
import sys

if __package__ in (None,''):
    from os.path import dirname, realpath
    # Remove the script directory before stdlib imports can resolve select.py.
    script_directory=dirname(realpath(__file__))
    sys.path[:]=[entry for entry in sys.path if realpath(entry)!=script_directory]
    sys.path.insert(0,dirname(script_directory))
    __package__='verification'

import argparse
import json
from pathlib import Path
import subprocess

from . import functional, run, run_store
from .declarations import native_selector_requests, sql_scope, system_scope, validate_declarations
from .materials import read_json
from .model import Scope
from .record import write_record
from .report_inventory import Inventory
from identity_snapshot import atomic_json, source_snapshot


def preparation(repo, root, options, target=None, record_path=None):
    current = source_snapshot(repo)
    if options.prepared:
        inputs = options.prepared.expanduser().resolve()
        if target is not None:
            target.update(inputs=str(inputs), source_start=current, adopted_preparation=True)
            atomic_json(record_path, target)
        receipt = run_store.verified_preparation(repo, inputs)
        if current != receipt['source_start']:
            raise ValueError('source state differs from the latest preparation; start a new run')
    else:
        directory = run_store.exclusive(root / 'preparations', 'prep')
        inputs = directory / 'inputs'
        if target is not None:
            target.update(inputs=str(inputs), source_start=current, adopted_preparation=False)
            atomic_json(record_path, target)
        start = directory / 'source-start.json'
        write_record(start, current)
        run.prepare(repo, root, inputs=inputs, source_path=start, profile=options.profile)
        receipt = run_store.verified_preparation(repo, inputs)
    if target is not None:
        target['preparation_id'] = receipt['preparation_id']
    return inputs


def freeze(repo, options, inputs, declaration):
    return run.freeze_selection(repo, inputs, options.base or 'origin/main',
        declaration, sql_config=options.sql_config, system_role_template_dir=options.system_role_template_dir,
        profile=options.profile)


def declarations(repo, inputs, observer=None):
    observer = observer or Inventory(repo, None)
    native = run.inventory(repo, inputs, observer)
    listing = observer.read('rust', run.native_list, inputs, None, 'all')
    bindings = read_json(inputs / 'test-artifacts.json', 2)
    results = {}
    for request in native_selector_requests(native['metadata']):
        try:
            results[request['key']] = run.native_list(inputs, request['filterset'], 'only')
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            results[request['key']] = {'error': str(error)}
    value = validate_declarations(native['metadata'], listing, bindings, results)
    if not any(not case['ignored'] for suite in listing['rust-suites'].values()
               for case in suite['testcases'].values()):
        value['errors'].append('empty regular Rust test inventory')
        value['ok'] = False
    if value['ok']:
        packages = {item['id']: item for item in native['metadata']['packages']}
        for row in value['coverage']:
            if row['mode'] == 'loom':
                unit = run.UnitKey.parse(row['unit'])
                row['expression'] = run._rust_expression(Scope(str(unit), (unit,)), bindings['binaries'],
                                                          packages, listing)
    value.update(sql_scope=sql_scope(native['sql']), system_scope=system_scope(native['system']),
                 stages=native['stages']['stages'], prepared=str(inputs),
                 preparation_id=run_store.verified_preparation(repo, inputs)['preparation_id'])
    if run.identity_snapshot.source_snapshot(repo) != run_store.verified_preparation(repo, inputs)['source_start']:
        raise ValueError('source state changed while checking declarations')
    print(json.dumps(value, indent=2))
    return 0 if value['ok'] else 1


def require_same_options(repo, options, saved, target):
    base = saved['selection']['base']
    if options.base is not None and options.base not in (base['argument'], base['commit']):
        raise ValueError('explicit base differs from the saved selection')
    if options.prepared and options.prepared.expanduser().resolve() != Path(target['inputs']):
        raise ValueError('explicit preparation differs from the saved selection')
    settings = saved['native']['settings']
    for value, key in ((options.sql_config, 'sql_config'),
                       (options.system_role_template_dir, 'system_role_template_dir')):
        if value and str((repo / value).resolve()) != settings[key]:
            raise ValueError('explicit ' + key + ' differs from the saved selection')
    if options.profile is not None and options.profile != settings['nextest_profile']:
        raise ValueError('explicit nextest profile differs from the saved selection')


def outcome(value, path, target, attempt=None):
    print(json.dumps({'run_id': target['run_id'], 'status': value.get('status'),
                      'layer_ok': value['layer_ok'],
                      'attempt': str(attempt) if attempt else None, 'composition': str(path),
                      'setup_error': value.get('setup_error'),
                      'delivery': value.get('delivery'),
                      'source_errors': value.get('source_errors'),
                      'execution_errors': value.get('execution_errors', [])},
                     indent=2))
    return 0 if value['layer_ok'] else 1


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='action', required=True)
    for name in ('plan', 'run', 'resume', 'compose', 'check-declarations'):
        command = sub.add_parser(name)
        command.add_argument('--root', type=Path)
        command.add_argument('--base')
        command.add_argument('--prepared', type=Path, help='Use the latest successful worktree preparation')
        command.add_argument('--profile')
        command.add_argument('--sql-config', type=Path)
        command.add_argument('--system-role-template-dir', type=Path)
        if name == 'check-declarations':
            command.add_argument('--inventory-dir', type=Path)
        if name in ('plan', 'run'):
            command.add_argument('--declaration', type=Path, required=True)
        if name in ('resume', 'compose'):
            command.add_argument('--run-id')
    confirm = sub.add_parser('confirm-cleanup')
    confirm.add_argument('attempt', type=Path)
    confirm.add_argument('--observation', type=Path)
    options = parser.parse_args(argv)
    repo = Path(__file__).resolve().parents[3]
    if options.action == 'confirm-cleanup':
        value, path = run.cleanup_confirmation(options.attempt, options.observation)
        print(json.dumps({'record': str(path), 'confirmations': value['confirmations']}, indent=2))
        return 0 if value['confirmations'] and all(row['complete'] for row in value['confirmations']) else 1
    root = (options.root or run.default_root(repo)).expanduser().resolve()
    if options.action in ('plan', 'check-declarations'):
        if options.action == 'check-declarations':
            observer = Inventory(repo, options.inventory_dir)
            inputs = observer.read('preparation', preparation, repo, root, options)
            return declarations(repo, inputs, observer)
        declaration = functional.read_declaration(options.declaration)
        inputs = preparation(repo, root, options)
        saved = freeze(repo, options, inputs, declaration)
        print(json.dumps(dict(saved['selection'], scopes=saved['scopes'], prepared=str(inputs),
                              settings=saved['native']['settings']), indent=2))
        return 0
    if options.action == 'run':
        directory = run_store.create_run(repo, root)
        target = read_json(directory / 'run.json')
        phase = 'declaration'
        try:
            author_input = options.declaration.read_bytes()
            declaration = functional.parse_declaration(author_input)
            with (directory / 'declaration.json').open('xb') as frozen:
                frozen.write(author_input)
            phase = 'prepare'
            inputs = preparation(repo, root, options, target, directory / 'run.json')
            atomic_json(directory / 'run.json', target)
            phase = 'selection'
            saved = freeze(repo, options, inputs, declaration)
            write_record(directory / 'selection.json', dict(saved, run_id=target['run_id']))
        except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
            target['setup_error'] = {'phase': phase, 'error': str(error)}
            atomic_json(directory / 'run.json', target)
            value, path = run.compose_root(directory, [], target)
            return outcome(value, path, target)
        value, path, attempt = run.execute(repo, directory, saved['native'], saved['selection'],
            [Scope.parse(scope) for scope in saved['scopes']], target)
        return outcome(value, path, target, attempt)

    resume = options.action == 'resume'
    directory, target = run_store.open_run(repo, root, options.run_id, current=resume)
    if target.get('setup_error') or not (directory / 'selection.json').is_file():
        if 'setup_error' not in target:
            target['setup_error'] = {'phase': 'initialization', 'error': 'no completed selection'}
        value, path = run.compose_root(directory, [], target)
        return outcome(value, path, target)
    if resume:
        receipt = run_store.verified_preparation(repo, Path(target['inputs']))
        if receipt['preparation_id'] != target['preparation_id']:
            raise ValueError('run preparation was superseded; start a new run')
        source = source_snapshot(repo)
        entry = run_store.exclusive(directory / 'resumes', 'resume')
        write_record(entry / 'source-start.json', source)
    saved = read_json(directory / 'selection.json', run.FROZEN_SELECTION_SCHEMA)
    if saved.get('run_id') != target['run_id'] or saved['native']['inputs'] != target['inputs']:
        raise ValueError('saved selection belongs to another run or preparation')
    if functional.read_declaration(directory / 'declaration.json') != saved['selection']['declaration']:
        raise ValueError('frozen verification declaration differs from the saved selection')
    require_same_options(repo, options, saved, target)
    scopes = [Scope.parse(scope) for scope in saved['scopes']]
    if not resume:
        value, path = run.compose_root(directory, scopes, target)
        return outcome(value, path, target)
    prior = run.compose_root(directory, scopes, target)
    if prior[0].get('source_errors'):
        return outcome(*prior, target)
    value, path, attempt = run.execute(repo, directory, saved['native'], saved['selection'],
                                       scopes, target, run.pending_scopes(prior[0]), prior)
    return outcome(value, path, target, attempt)


if __name__=='__main__':
    try:sys.exit(main())
    except (OSError,ValueError,KeyError,subprocess.SubprocessError) as error:
        print('error: '+str(error),file=sys.stderr);sys.exit(2)
