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
"""Bind manual System dispatch to this run's declaration and native preflight."""
import json
import os
from pathlib import Path
import subprocess
import sys

from identity_snapshot import atomic_json, role_template_digest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from verification.collection import check
from verification.dispositions import Dispositions
from verification.run import recorded_invocation


def expected(root, scope):
    manifest = json.loads((root / 'declarations.json').read_text())
    if manifest.get('ok') is not True or scope not in ('default', 'full'):
        raise ValueError('System dispatch requires successful declarations and a complete scope')
    rows = [row for row in manifest['system_scope']
            if not row['paused'] and (scope == 'full' or row['default'])]
    if not rows:
        raise ValueError('System scope has no eligible members')
    return rows


def select(root, scope, runner, output):
    names = [row['name'] for row in expected(root, scope)]
    if scope == 'default':
        listed = subprocess.check_output([runner, '--list-default'], text=True).splitlines()
        if listed != names:
            raise ValueError('native System default differs from declared members')
    Path(output).write_text(''.join(name + '\n' for name in names))


def batches(rows):
    groups = {}
    for row in rows:
        groups.setdefault(row['launch_profile'], []).append(row['id'])
    return [dict(launch_profile=profile, members=members) for profile, members in groups.items()]


def slug(name):
    return name.replace('/', '-')


def prepare(root, scope, selected, runner, server, template, size, timeout, artifacts):
    names = Path(selected).read_text().splitlines()
    if not names or not all(names) or len(set(names)) != len(names):
        raise ValueError('empty or repeated System scenario selection')
    rows = None if scope == 'partial' else expected(root, scope)
    if rows is not None and names != [row['name'] for row in rows]:
        raise ValueError('System dispatch differs from declared scenario order')
    only = [arg for name in names for arg in ('--only', name)]
    exact = json.loads(subprocess.check_output([runner, '--list-declarations', *only]))
    selection = exact['selection']
    units = ['system-scenario:' + name for name in names]
    if (exact.get('schema') != 1 or selection['paused'] or selection['empty']
            or selection['explicit_members'] != units
            or [item['id'] for item in selection['members']] != units
            or [item['id'] for item in exact['scenarios']] != units
            or [item['name'] for item in exact['scenarios']] != names
            or any(item['paused'] for item in exact['scenarios'])
            or rows is not None and exact['scenarios'] != rows):
        raise ValueError('exact System selection differs from requested members or conditions')
    rows = exact['scenarios']
    if batches(rows) != exact['batch_requirements']:
        raise ValueError('native System batches differ from declared profiles')

    directory = root / 'system'
    index = root / 'selection.json'
    value = json.loads(index.read_text()) if index.is_file() else {'schema': 1, 'units': []}
    for name in names:
        unit = dict(kind='system-scenario', id=name, mode='default')
        if unit not in value['units']:
            value['units'].append(unit)
    atomic_json(index, value)

    command = [runner, '--binary', server, '--role-template-dir', template,
               '--cluster-size', size, '--timeout-secs', timeout]
    artifacts = str(Path(artifacts).resolve())
    role = dict(path=str(Path(template).resolve()), sha256=role_template_digest(template))
    atomic_json(directory / 'dispatch.json', dict(schema=1, scope=scope, units=units, calls=[],
                batch_requirements=exact['batch_requirements'], command=command, artifacts=artifacts))
    result = subprocess.run([*command, '--artifact-root', artifacts, '--check-run-inputs', *only],
                            stdout=subprocess.PIPE)
    checked = json.loads(result.stdout)
    if checked.get('selection') != selection:
        raise ValueError('System preflight checked a different selection')
    if result.returncode or 'issue' in checked:
        issue = checked['issue']
        if issue['unit'] not in units or not issue['input']:
            raise ValueError('invalid System preflight issue')
        atomic_json(directory / 'input-issues.json', dict(schema=1, issue=issue))
        raise ValueError(f"System input unavailable for {issue['unit']}: {issue['input']}")
    bindings = checked['bindings']
    if set(bindings) != set(units) or not all(isinstance(b, dict) for b in bindings.values()):
        raise ValueError('System preflight did not bind the selected members')
    for row in rows:
        name, unit = row['name'], row['id']
        declaration = row['declaration']
        inputs = declaration['env_inputs']
        spec = dict(env_inputs=inputs or [], env_inputs_by_owner={unit: inputs},
                    declaration=declaration, role_template=role, batch_requirements=batches([row]))
        atomic_json(directory / (slug(name) + '.bindings.json'), {unit: bindings[unit]})
        atomic_json(directory / (slug(name) + '.inputs.json'), spec)


def invoke(root, repo, name, dispositions):
    directory = root / 'system'
    dispatch = directory / 'dispatch.json'
    plan = json.loads(dispatch.read_text())
    unit = 'system-scenario:' + name
    if plan['units'][len(plan['calls'])] != unit:
        raise ValueError('unexpected System dispatch order')
    label = slug(name)
    spec = json.loads((directory / (label + '.inputs.json')).read_text())
    bindings = directory / (label + '.bindings.json')
    artifact = Path(plan['artifacts']) / label
    artifact.mkdir()
    member = artifact / label
    materials = dict(system_invocation=str(artifact / 'system-invocation.json'),
                     evidence=str(member / 'scenario-evidence.json'),
                     effective_launch_config=str(member / 'scenario-effective-launch-config.json'),
                     teardown=str(member / 'scenario-teardown.json'), input_bindings=str(bindings))
    command = [*plan['command'], '--artifact-root', str(artifact), '--only', name]

    def dispatched(record):
        plan['calls'].append(dict(units=record['units'], invocation_id=record['invocation_id']))
        atomic_json(dispatch, plan)

    code, record = recorded_invocation(
        root, repo, 'system-scenario', name, [unit], command, spec, materials,
        dict(os.environ, NOVA_SYSTEM_INPUT_BINDINGS=str(bindings)),
        owner=artifact / 'process-owner', log=directory / (label + '.log'), on_start=dispatched)
    facts = check('invocation', record, code, run_id=root.name, scope=plan['scope'],
                  dispositions=Dispositions.read(Path(dispositions)))
    atomic_json(root / 'collection/system' / (label + '.json'), facts)
    print('true' if facts['safe_to_continue'] else 'false')
    return code


def finish(root):
    plan = json.loads((root / 'system/dispatch.json').read_text())
    calls = plan['calls']
    if [call['units'] for call in calls] != [[unit] for unit in plan['units']]:
        raise ValueError('incomplete System dispatch')
    for call in calls:
        path = root / 'invocations' / (call['invocation_id'] + '.json')
        receipt = json.loads(path.read_text())
        name = receipt['name']
        facts = json.loads((root / 'collection/system' / (slug(name) + '.json')).read_text())
        if (receipt['units'] != call['units'] or Path(facts['material']) != path
                or facts['safe_to_continue'] is not True):
            raise ValueError('missing settled System result for ' + name)


if __name__ == '__main__':
    action, run, *args = sys.argv[1:]
    try:
        sys.exit(dict(select=select, prepare=prepare, invoke=invoke, finish=finish)[action](
            Path(run).resolve(), *args))
    except (OSError, KeyError, TypeError, ValueError, IndexError, subprocess.CalledProcessError) as error:
        sys.exit(f'error: System {action}: {error}')
