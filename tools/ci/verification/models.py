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
"""Run the full regression's models under its original run and attempt."""
import os
from pathlib import Path
import subprocess
import sys

from . import run, run_store
from .collection import check
from .declarations import native_stage_mode
from .materials import read_invocation, read_json
from .model import UnitKey
from .record import write_record


def model_plan(declarations):
    members = {row['unit']: row['expression'] for row in declarations['coverage']
               if row['mode'] == 'loom'}
    stages = [item for item in declarations['stages'] if native_stage_mode(item) != 'default']
    if (not declarations['ok'] or not members or not stages
            or len(members) != sum(row['mode'] == 'loom' for row in declarations['coverage'])
            or len({stage['name'] for stage in stages}) != len(stages)):
        raise ValueError('missing model declarations')
    return members, stages


def embedded(repo, root, declarations, members, env):
    inputs = root / 'rust/inputs'
    output = root / 'rust-loom'
    expected = write_record(root / 'rust-loom.expected.json', sorted(members))
    argv = [sys.executable, repo / 'tools/ci/test-run.py', 'batch', '--prepared', inputs,
            '--output', output, '--run-id', root.name, '--attempt-id', root.name,
            '--expected-selection', expected, '--no-doctest', '--', '--profile',
            read_json(inputs / 'prepared.json', 2)['profile'], '--run-ignored', 'only',
            '-E', ' | '.join(members.values())]
    code, path = run.recorded_invocation(root, repo, 'stage', 'embedded Loom', sorted(members),
        argv, {}, {'execution_index': str(output / 'execution-index.json')}, env)
    invocation = read_json(path, 2)
    if (invocation['run_id'] != root.name or invocation['attempt_id'] != root.name
            or invocation['units'] != sorted(members) or invocation['exit']['code'] != code
            or invocation['materials']['execution_index'] != str(output / 'execution-index.json')):
        raise ValueError('embedded Loom invocation mismatch')
    facts = check('rust', output, code, run_id=root.name, embedded={
        'members': sorted(members), 'prepared': str(inputs),
        'preparation_id': declarations['preparation_id']})
    facts.update(mode='loom', invocation=str(path), members=sorted(members))
    write_record(root / 'rust-loom.json', facts)
    print('Embedded Loom:', facts, flush=True)
    if not facts['safe_to_continue']:
        raise ValueError('embedded Loom batch is incomplete')
    return code


def dedicated(repo, root, stage, env):
    mode = native_stage_mode(stage)
    unit = UnitKey('stage', stage['name'], mode)
    output = root / 'models' / stage['name']
    output.mkdir(parents=True)
    compiler = ['rustc', '-vV']
    if mode == 'miri':
        compiler = ['rustup', 'run', env.get('MIRI_TOOLCHAIN', 'nightly'), *compiler]
    try:
        probe = subprocess.run(compiler, cwd=repo, env=env, text=True,
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        result = {'exit': probe.returncode, 'output': probe.stdout}
    except OSError as error:
        result = {'exit': None, 'error': str(error)}
    toolchain = write_record(output / 'toolchain.json', dict(result, argv=compiler, unit=str(unit)))
    if result['exit'] != 0:
        raise ValueError(f'{unit}: toolchain unavailable: {toolchain}')
    native = {'inputs': str(root / 'rust/inputs')}
    spec = run.stage_spec(repo, native, stage, output, adopted=False)
    code, path = run.recorded_invocation(root, repo, 'stage', stage['name'], [unit],
        run.stage_argv(repo, native, stage, output), spec, {'toolchain': str(toolchain)}, env)
    observations, errors = read_invocation(path, root.name, run_id=root.name)
    if errors or len(observations) != 1 or observations[0].unit != unit:
        raise ValueError(f'{unit}: conflicting model invocation: {path}: {errors}')
    obs = observations[0]
    write_record(output / 'result.json', obs.to_dict())
    print(unit, code, path, flush=True)
    # A dedicated script can fail during build, probing or execution. Only
    # nextest has a distinct, independently witnessed assertion-failure exit.
    if (code or not obs.terminated or not obs.record_complete or obs.cleanup != 'ok'
            or obs.result != 'pass' or obs.applicability != 'canonical'):
        raise ValueError(f'{unit}: unresolved or failed model execution: {path}')


def execute(repo, root, collect):
    overrides = sorted(key for key in os.environ if key.startswith('LOOM_'))
    if overrides:
        raise ValueError('external Loom overrides: ' + ', '.join(overrides))
    inputs = root / 'rust/inputs'
    declarations = read_json(root / 'declarations.json')
    origin = run_store.verified_preparation(repo, inputs)
    if (declarations['prepared'] != str(inputs) or origin['preparation_id'] != declarations['preparation_id']
            or origin['source_start'] != run.identity_snapshot.source_snapshot(repo)):
        raise ValueError('models require the original preparation for this run')
    members, stages = model_plan(declarations)
    env = dict(os.environ, NOVA_VERIFY_RUN_ID=root.name, NOVA_VERIFY_ATTEMPT_ID=root.name)
    env.pop('NOVA_VERIFY_PREPARED', None)
    status = embedded(repo, root, declarations, members, env)
    if not status or collect:
        for stage in stages:
            dedicated(repo, root, stage, env)
    return status


if __name__ == '__main__':
    try:
        failed = execute(Path(__file__).resolve().parents[3], Path(sys.argv[1]), sys.argv[2] == 'true')
        # Reserve a distinct status for complete, safe assertion failures.
        sys.exit(10 if failed else 0)
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
        print(f'error: {error}', file=sys.stderr)
        sys.exit(2)
