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
"""Opt-in controlled manual runs. Only listing uses the bound product runner."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
sys.path.insert(0, str(HERE.parent / 'lib'))


def read(path):
    return json.loads(path.read_text())


def write(path, value):
    with path.open('x') as stream:
        json.dump(value, stream)


def child(args):
    # All executable test inputs except the registry are local doubles.
    from identity_snapshot import role_template_digest
    candidate, fault = os.environ['REGISTRY'], os.environ['FAULT']
    if args[0] in ('--list-default', '--list-declarations'):
        os.execv(candidate, [candidate, *args])
    names = [args[i + 1] for i, arg in enumerate(args) if arg == '--only']
    if '--check-run-inputs' in args:
        exact = json.loads(subprocess.check_output([candidate, '--list-declarations',
                           *[arg for name in names for arg in ('--only', name)]]))
        selection = exact['selection']
        if fault == 'missing':
            print(json.dumps(dict(selection=selection, issue=dict(unit=exact['scenarios'][1]['id'], input='TrinoImage'))))
            return 1
        print(json.dumps(dict(selection=selection, bindings={r['id']: dict(index=i, profile=r['launch_profile'])
                                                            for i, r in enumerate(exact['scenarios'])})))
        return 0
    name, = names
    unit = 'system-scenario:' + name
    binding = read(Path(os.environ['NOVA_SYSTEM_INPUT_BINDINGS']))
    assert list(binding) == [unit]
    inputs = binding[unit]
    index, profile = inputs['index'], inputs['profile']
    root = Path(args[args.index('--artifact-root') + 1])
    owner = Path(os.environ['NOVAROCKS_TEST_RUN_ROOT'])
    template = args[args.index('--role-template-dir') + 1]
    assert args[args.index('--cluster-size') + 1] == '3'
    assert args[args.index('--timeout-secs') + 1] == '900'
    slug = name.replace('/', '-')
    directory = root / slug
    directory.mkdir()
    source = None
    if index == 0 and fault in ('assertion', 'mixed'):
        source = 'assertion'
    elif index == 1 and fault == 'mixed':
        source = 'preparation'
    status = 'passed' if not source else 'failed'
    roles = [dict(role=role, backend_index=i, effective_config=dict(
        schema_version=2, outcome='prepared', roles=[dict(role=role, properties=[])]))
        for role, i in [('coordinator', None), *[('worker', j) for j in range(3)]]]
    semantics = dict(launch_profile=profile, cluster_size=3, roles=roles)
    config = dict(schema_version=4, semantics=semantics,
                  history_sha256=hashlib.sha256(json.dumps(semantics).encode()).hexdigest())
    path = directory / 'scenario-effective-launch-config.json'
    write(path, config)
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    write(directory / 'scenario-evidence.json', dict(schema_version=6, scenario=name, outcome=status,
          exit_code=int(bool(source)), role_template_dir=template, role_template_sha256=role_template_digest(template),
          cluster_size=3, launch_profile=profile, effective_launch_config_sha256=digest,
          effective_launch_config_semantics_sha256=digest, effective_launch_config=config))
    write(directory / 'scenario-teardown.json', dict(schema=1, scenario=name, cluster=dict(shutdown='ok'),
          fixture=dict(resources=[], teardown=dict(status='ok'))))
    member = dict(id=unit, name=name, artifact_root=slug, state='finished', resource_scope='managed-runtime',
                  evidence=slug + '/scenario-evidence.json', teardown=slug + '/scenario-teardown.json',
                  fixture_registrations=[], registrations=slug + '/resource-registrations', dispatch=status,
                  inputs=inputs, deadline_reached=False,
                  failures=[dict(source=source, phase='controlled')] if source else [])
    ids = {k: os.environ['NOVA_VERIFY_' + k.upper()] for k in ('run_id', 'attempt_id', 'invocation_id')}
    write(root / 'system-invocation.json', dict(schema=1, status=status, verification_run=ids,
          process_owner_root=str(owner), process_exit=str(owner / 'executor.json'),
          process_cleanup=str(owner / 'cleanup-summary.json'), members=[member],
          failure_phase='scenario' if source else None, batches=[dict(launch_profile=profile, members=[unit])]))
    return int(bool(source))


def main(receipt, runner):
    from verification.declarations import system_scope
    from verification.report_inventory import functional, versions
    attempt = Path(receipt).parent
    base = Path(tempfile.mkdtemp(prefix='controlled-system-', dir=attempt))
    print(base, flush=True)
    data = read(attempt / 'system-all.json')
    rows = data['scenarios']
    write(base / 'declarations.json', dict(schema=1, ok=True, system_scope=system_scope(data)))
    inventory = base / 'inventory'
    inventory.mkdir()
    commit = subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip()
    dirty = bool(subprocess.check_output(['git', 'status', '--porcelain']))
    source = dict(commit=commit, dirty=dirty)
    write(inventory / 'preparation.json', dict(schema=1, **source))
    members, files = functional('system', data)
    write(inventory / 'system.json', dict(schema=1, status='listed', members=members,
                                         files=versions(Path.cwd(), files, source)))
    for name, body in [('runner', 'exec python3 -B "$DRIVER" --child "$@"'), ('unused', 'exit 98')]:
        executable = base / name
        executable.write_text('#!/bin/sh\n' + body + '\n')
        executable.chmod(0o700)

    def run(scope, collect, fault='none'):
        root = base / f'{scope}-{"collect" if collect else "first"}-{fault}'
        expected = [row for row in rows if not row['paused'] and (scope == 'full' or row['default'])]
        args = ['bash', HERE / 'candidate-system-entry.sh', root, '--scope', scope]
        if collect:
            args.append('--collect-all')
        env = dict(os.environ, CONTROLLED=str(base), DRIVER=str(Path(__file__).resolve()),
                   REGISTRY=runner, FAULT=fault)
        with root.with_suffix('.log').open('xb') as log:
            result = subprocess.run(args, env=env, stdout=log, stderr=subprocess.STDOUT)
        print(root.name, result.returncode, flush=True)
        assert result.returncode == int(fault != 'none'), root
        coverage = read(root / 'coverage.json')
        assert coverage['outcome']['status'] == result.returncode
        assert coverage['request']['connected']['system']
        if fault == 'model':
            assert not (root / 'system/dispatch.json').exists()
            return
        plan = read(root / 'system/dispatch.json')
        assert plan['units'] == [r['id'] for r in expected]
        limit = {'assertion': 1, 'mixed': 2, 'missing': 0}.get(fault, len(expected))
        assert [call['units'] for call in plan['calls']] == [[r['id']] for r in expected[:limit]]
        for i, (call, row) in enumerate(zip(plan['calls'], expected)):
            record = read(root / 'invocations' / (call['invocation_id'] + '.json'))
            assert record['native_argv'][-2:] == ['--only', row['name']]
            assert record['batch_requirements'] == [dict(launch_profile=row['launch_profile'], members=[row['id']])]
            assert Path(record['role_template']['path']) == HERE.parent / 'fixtures/system-scenarios-base'
            journal = read(Path(record['materials']['system_invocation']))
            assert journal['members'][0]['inputs']['index'] == i
            assert journal['verification_run'] == {k: record[k] for k in ('run_id', 'attempt_id', 'invocation_id')}
            assert record['wrapper_exit'] == record['exit']['code']
        counts = coverage['domains']['system']['counts']
        assert counts['required'] == len(expected)
        assert counts['completed'] == limit - int(fault == 'mixed'), (root, counts)
        assert counts['failed'] == int(fault in ('mixed', 'assertion'))
        if fault == 'missing':
            assert coverage['system_input_failures'][0]['unit'] == expected[1]['id']

    for scope in ('default', 'full'):
        for collect in (False, True):
            run(scope, collect)
    run('default', False, 'assertion')
    run('full', True, 'mixed')
    run('full', True, 'missing')
    run('full', False, 'model')


if __name__ == '__main__':
    if sys.argv[1] == '--child':
        sys.exit(child(sys.argv[2:]))
    main(*sys.argv[1:])
