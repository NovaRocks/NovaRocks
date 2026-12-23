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
"""Durable invocation boundaries and producer-owned cleanup facts."""
import argparse
import datetime
import json
import os
from pathlib import Path
import platform
import re
import signal
import shutil
import subprocess
import sys

from identity_snapshot import atomic_json, env_inputs, role_template_digest


VERIFICATION_ENV = {
    'run_id': 'NOVA_VERIFY_RUN_ID',
    'attempt_id': 'NOVA_VERIFY_ATTEMPT_ID',
    'invocation_id': 'NOVA_VERIFY_INVOCATION_ID',
}


def now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def execution_platform():
    return {'system': platform.system(), 'machine': platform.machine(), 'release': platform.release()}


def stage_descriptor(name, argv, output_args=None, input_args=None):
    output_args = output_args or []
    input_args = input_args or []
    if any(type(index) is not int or not 0 < index < len(argv) for index in output_args + input_args):
        raise ValueError('stage argument indexes must identify non-executable argv values')
    if set(output_args).intersection(input_args):
        raise ValueError('stage input argument indexes must identify non-output argv values')
    return {'schema': 1, 'name': name, 'argv': argv,
            'spec': {'env_inputs': [], 'native_command': argv,
                     'output_args': output_args, 'input_args': input_args}}


def stage_argument_indexes(name):
    value = os.environ.get(name, '')
    return [int(index) for index in value.split(',')] if value else []


def start(root, repo, kind, name, units, argv, spec=None, environment=None, *, run_id=None,
          attempt_id=None, materials=None):
    root, repo = Path(root), Path(repo)
    environment = effective_environment(argv, os.environ if environment is None else environment)
    spec = spec or {}
    native_argv = spec.get('native_command', argv)
    if not isinstance(native_argv, list) or not native_argv or any(not isinstance(arg, str) for arg in native_argv):
        raise ValueError('native execution command must be a nonempty string argv')
    attempt_id = attempt_id or environment.get(VERIFICATION_ENV['attempt_id']) or root.resolve().name
    run_id = run_id or environment.get(VERIFICATION_ENV['run_id']) or attempt_id
    files = command_inputs(native_argv, environment)
    role_template = None
    if kind in {'system-scenario', 'functional-system'} and '--role-template-dir' in files:
        template = (repo / files['--role-template-dir']).resolve()
        role_template = {'path': str(template), 'sha256': role_template_digest(template)}
        if 'role_template' in spec and spec['role_template'] != role_template:
            raise ValueError('role template differs from the frozen verification selection')
    # The bound server is a program path even if an old declaration called it
    # a file input. Its contents are never an invocation input.
    declarations = [item for item in spec.get('env_inputs', []) if item['name'] != 'NOVAROCKS_BIN']
    declared_environment = env_inputs(declarations, environment)
    directory = root / 'invocations'
    directory.mkdir(parents=True, exist_ok=True)
    (directory / '.reservations').mkdir(exist_ok=True)
    # Exclusive reservation also serializes callers selecting the same next sequence.
    for seq in range(1, 1000000):
        reservation = directory / '.reservations' / ('%04d' % seq)
        try:
            descriptor = os.open(str(reservation), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            os.close(descriptor)
            break
        except FileExistsError:
            continue
    else:
        raise ValueError('invocation sequence exhausted')
    slug = re.sub('[^a-zA-Z0-9_.-]+', '-', name).strip('-') or 'invocation'
    invocation_id = '%04d-%s' % (seq, slug)
    path = directory / (invocation_id + '.started.json')
    primary = files.get('--binary') or environment.get('NOVAROCKS_BIN')
    record = {'schema': 2, 'run_id': run_id, 'attempt_id': attempt_id, 'invocation_id': invocation_id,
              'seq': seq, 'kind': kind, 'name': name, 'units': units, 'argv': argv,
              'cwd': str(repo.resolve()), 'started_at': now(), 'platform': execution_platform(),
              'env': declared_environment, 'programs': {'executor': files.get('executor'), 'primary': primary}}
    if kind == 'system-scenario' and 'declaration' in spec:
        record['declaration'] = spec['declaration']
    if 'native_command' in spec:
        record['native_argv'] = native_argv
    if materials is not None:
        record['materials'] = materials
    if 'batch_requirements' in spec:
        record['batch_requirements'] = spec['batch_requirements']
        record['env_inputs_by_owner'] = spec['env_inputs_by_owner']
    if role_template is not None:
        record['role_template'] = role_template
    atomic_json(path, record)
    return path


def child_environment(path):
    record = json.loads(Path(path).read_text())
    return {variable: record[key] for key, variable in VERIFICATION_ENV.items()}


def monitor_cleanup(path):
    path = Path(path)
    try:
        raw = path.read_bytes()
        if not raw.endswith(b'\n'):
            return 'unknown'
        try:
            document = json.loads(raw)
        except ValueError:
            document = None
        values = [document] if isinstance(document, dict) else [json.loads(line) for line in raw.splitlines()]
    except (OSError, ValueError):
        return 'unknown'
    if any(not isinstance(value, dict) for value in values):
        return 'unknown'
    if len(values) == 1 and 'ok' in values[0]:
        value = values[0]
        if value.get('schema') != 1:
            return 'unknown'
        if any(item.get('violations') for item in value.get('records', [])):
            return 'violation'
        if value.get('errors') or value.get('late_registrations'):
            return 'unknown'
        return 'ok' if value.get('ok') is True and value.get('complete') is True and value.get('registration_closed') is True else 'unknown'
    if not values or values[0].get('event') != 'Pending' or any(v.get('schema') != 1 for v in values):
        return 'unknown'
    final = values[-1]
    required = {'status_raw', 'startup_error', 'owner_lost', 'errors', 'cleanup_complete'}
    if final.get('event') != 'Final' or not required.issubset(final):
        return 'unknown'
    if not isinstance(final['errors'], list) or not isinstance(final['cleanup_complete'], bool):
        return 'unknown'
    if final['errors'] or final['cleanup_complete'] is False or any(v.get('event') == 'CleanupIncomplete' for v in values):
        return 'violation'
    if path.with_name('caller-drop-error.txt').exists():
        return 'violation'
    return 'ok'


def external_sql_cleanup(directory):
    directory = directory.resolve()
    prepared = directory / 'prepared.json'
    proof_file = directory / 'proof.json'
    exit_file = directory / 'server-exit.log'
    cleanup_file = directory / 'cleanup.log'
    refs = [str(path) for path in (prepared, proof_file, exit_file)]
    try:
        proof = json.loads(proof_file.read_text())
        stopped = re.fullmatch(r'pid=(\d+)\nport=(\d+)\nwait_exit=(\d+)\n', exit_file.read_text())
        if (stopped is None or Path(proof['prepared']).resolve() != prepared
                or not int(stopped[1]) or not 1 <= int(stopped[2]) <= 65535
                or (int(stopped[1]), int(stopped[2])) != (proof['pid'], proof['port'])):
            return refs, 'unknown'
        if int(stopped[3]) != 0:
            return refs, 'violation'
        binding = json.loads(prepared.read_text())
        if binding.get('version') == 6:
            return refs, 'ok'
        if binding.get('version') != 5:
            return refs, 'unknown'
        refs.append(str(cleanup_file))
        run_id = binding['run_context']['identity']['run_id']
        cleanup = json.loads(cleanup_file.read_text())
        if type(cleanup['complete']) is not bool or not isinstance(cleanup['errors'], list):
            return refs, 'unknown'
        if not cleanup['complete'] or cleanup['errors']:
            return refs, 'violation'
        if cleanup['catalog_barrier'][run_id]['complete'] is not True:
            return refs, 'unknown'
    except (OSError, TypeError, ValueError, KeyError):
        return refs, 'unknown'
    return refs, 'ok'


def cleanup_facts(kind, materials):
    refs, statuses = [], []
    def add(status):
        statuses.append(status)
    def resource(items):
        for item in items:
            if item.get('registration'):
                refs.append(item['registration'])
            add('violation' if item.get('state') == 'cleanup_failed' else 'unknown' if item.get('state') != 'released' else 'ok')
    def monitor(path):
        refs.append(str(path))
        return monitor_cleanup(path)
    if kind == 'system-scenario':
        if materials.get('process_cleanup'):
            add(monitor(materials['process_cleanup']))
        teardown = materials.get('teardown')
        refs += [str(teardown)] if teardown else []
        try:
            value = json.loads(Path(teardown).read_text())
            fixture, cluster = value['fixture'], value['cluster']
            add('violation' if fixture['teardown']['status'] == 'failed' else 'ok')
            resource(fixture.get('resources', []))
            add('violation' if cluster['shutdown'] == 'failed' else 'ok')
            if cluster.get('partial_cleanup') == 'monitor':
                paths = materials.get('monitors', [])
                add('unknown' if not paths else 'ok')
                for path in paths:
                    add(monitor(path))
        except (OSError, TypeError, ValueError, KeyError):
            add('unknown')
    elif kind in ('sql-suite', 'functional-sql'):
        path = materials.get('sql_results')
        refs += [str(path)] if path else []
        try:
            records = [json.loads(line) for line in Path(path).read_text().splitlines()]
            fixtures = [r for r in records if r.get('kind') == 'fixture']
            servers = [r for r in records if r.get('kind') == 'server']
            if not fixtures or (any(r.get('kind') == 'selection' for r in records) and not servers):
                add('unknown')
            for value in fixtures:
                add('violation' if value['shutdown']['status'] == 'failed' else 'ok')
                resource(value.get('resources', []))
            for value in servers:
                status = value['cleanup']['status']
                add('violation' if status == 'failed' else 'unknown' if status == 'unknown' else 'ok')
        except (OSError, TypeError, ValueError, KeyError):
            add('unknown')
        if external := materials.get('external_fixture'):
            external_refs, status = external_sql_cleanup(Path(external))
            refs.extend(external_refs)
            add(status)
    elif kind == 'functional-system':
        return {'source': 'producer', 'refs': [materials['system_invocation']], 'summary': 'unknown'}
    else:
        return {'source': 'none', 'refs': [], 'summary': 'ok'}
    summary = 'violation' if 'violation' in statuses else 'unknown' if 'unknown' in statuses else 'ok'
    return {'source': 'producer', 'refs': refs, 'summary': summary}


def finish(path, code, log=None, materials=None, *, spawn_error=None, wrapper_code=None):
    path = Path(path)
    record = json.loads(path.read_text())
    if record.get('schema') != 2 or path.name != record['invocation_id'] + '.started.json':
        raise ValueError('invalid invocation start record: ' + str(path))
    materials = materials or {}
    inferred = None
    if code is not None and (code < 0 or 129 <= code <= 192):
        try:
            inferred = signal.Signals(-code if code < 0 else code - 128).name
        except ValueError:
            pass
    if code is None and (spawn_error or {}).get('type') == 'UnknownNativeExit':
        record['execution'] = {'started': None, 'error': spawn_error}
        cleanup = {'source': 'producer', 'refs': [materials['process_cleanup']], 'summary': 'unknown'}
    elif code is None:
        record['execution'] = {'started': False, 'error': spawn_error}
        cleanup = {'source': 'none', 'refs': [], 'summary': 'ok'}
    else:
        cleanup = cleanup_facts(record['kind'], materials)
    record.update(ended_at=now(), exit={'code': code, 'signal_inferred': inferred},
                  log=log, materials=materials, cleanup=cleanup)
    if wrapper_code is not None:
        record['wrapper_exit'] = wrapper_code
    destination = path.with_name(record['invocation_id'] + '.json')
    atomic_json(destination, record)
    return destination


def env_command(argv, environment):
    effective = dict(environment)
    if not argv or argv[0] != 'env':
        return argv, effective
    index = 1
    while index < len(argv):
        arg = argv[index]
        if arg == '-u' and index + 1 < len(argv):
            effective.pop(argv[index + 1], None)
            index += 2
            continue
        if '=' not in arg or arg.startswith('-'):
            break
        name, value = arg.split('=', 1)
        effective[name] = value
        index += 1
    return argv[index:], effective


def effective_environment(argv, environment):
    return env_command(argv, environment)[1]


def command_inputs(argv, environment=None):
    """Resolve the executor and explicit input paths without reading them."""
    command, effective = env_command(argv, os.environ if environment is None else environment)
    files = {}
    if not command:
        return files
    executor = shutil.which(command[0], path=effective.get('PATH', os.defpath))
    if executor:
        files['executor'] = executor
    path_options = {'--binary', '--config', '--external-fixture-proof', '--role-template-dir'}
    for index, arg in enumerate(command[1:], 1):
        option, separator, value = arg.partition('=')
        if option in path_options:
            if separator:
                files[option] = value
            elif index + 1 < len(command):
                files[option] = command[index + 1]
    return files


def merge_env_inputs(by_owner):
    environment = {}
    for inputs in by_owner.values():
        for entry in inputs or []:
            previous = environment.setdefault(entry['name'], entry)
            if previous != entry:
                raise ValueError(f"conflicting environment declarations for {entry['name']}")
    return list(environment.values())


def sql_selection(repo, name, argv, files):
    command, environment = env_command(argv, os.environ)
    result = subprocess.run(
        [files['executor'], *command[1:], '--list-declarations'],
        cwd=repo, env=environment, capture_output=True, text=True, check=True,
    )
    document = json.loads(result.stdout)
    declared = {}
    for suite in document['suites']:
        for case in suite['cases']:
            if case['id'] in declared:
                raise ValueError(f"duplicate native SQL unit {case['id']}")
            if not case['disabled_reason']:
                declared[case['id']] = case['conditions'].get('env_inputs')
    return list(declared), {
        'env_inputs': merge_env_inputs(declared),
        'env_inputs_by_owner': declared,
        'batch_requirements': document['batch_requirements'],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='action', required=True)
    begin = sub.add_parser('start')
    begin.add_argument('--root', required=True)
    begin.add_argument('--repo', required=True)
    begin.add_argument('--kind', required=True, choices=['stage', 'sql-suite', 'system-scenario'])
    begin.add_argument('--name', required=True)
    begin.add_argument('--unit', action='append', default=[])
    begin.add_argument('--spec')
    begin.add_argument('argv', nargs=argparse.REMAINDER)
    describe = sub.add_parser('describe-stage')
    describe.add_argument('--name', required=True)
    describe.add_argument('argv', nargs=argparse.REMAINDER)
    end = sub.add_parser('finish')
    end.add_argument('--record', required=True)
    end.add_argument('--code', required=True, type=int)
    end.add_argument('--log')
    end.add_argument('--materials', default='{}')
    options = parser.parse_args()
    if options.action == 'describe-stage':
        argv = options.argv[1:] if options.argv[:1] == ['--'] else options.argv
        print(json.dumps(stage_descriptor(options.name, argv, stage_argument_indexes('CI_STAGE_OUTPUT_ARGS'), stage_argument_indexes('CI_STAGE_INPUT_ARGS'))))
        return
    if options.action == 'start':
        argv = options.argv[1:] if options.argv[:1] == ['--'] else options.argv
        spec = json.loads(Path(options.spec).read_text()) if options.spec else {}
        if options.kind == 'sql-suite':
            if 'bound_argv' in spec:
                if spec.pop('bound_argv') != argv:
                    raise ValueError('SQL arguments differ from the bound selection')
                selected, sql_spec = spec.pop('units'), {}
            else:
                selected, sql_spec = sql_selection(options.repo, options.name, argv, command_inputs(argv))
            if options.unit and sorted(options.unit) != sorted(selected):
                raise ValueError('explicit invocation units differ from the native SQL selection')
            options.unit = selected
            spec.update(sql_spec)
        print(start(options.root, options.repo, options.kind, options.name, options.unit, argv, spec))
    else:
        print(finish(options.record, options.code, options.log, json.loads(options.materials)))


if __name__ == '__main__':
    main()
