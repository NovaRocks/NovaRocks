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
"""Exclusive development attempts and read-only cleanup confirmation."""
from dataclasses import asdict
import copy
import datetime
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys

LIB = Path(__file__).resolve().parents[1] / 'lib'
sys.path.insert(0, str(LIB))
import identity_snapshot
import invocation_record
from .compose import compose
from .dispositions import Dispositions
from . import functional
from .materials import read_attempt, read_rust, read_json, scope_index, read_monitor_cleanup, _sql_case_cleanup_failed
from .model import Attempt, Scope, UnitKey
from .record import write_record
from .select import select, changed_paths, RUST_AGGREGATE, RUST_AGGREGATE_DEFERRED
from .declarations import native_selector_requests, validate_declarations, native_stage_mode
from .scope import required_scopes


from .run_store import default_root, exclusive, verified_preparation
from program_receipt import read_programs


def json_command(argv, repo):
    return json.loads(subprocess.check_output([str(value) for value in argv], cwd=repo, text=True))


def prepare(repo, root, *, inputs=None, source_path=None, profile=None, formal=False):
    inputs = inputs or exclusive(Path(root) / 'preparations', 'prep') / 'inputs'
    argv = [sys.executable, str(Path(repo) / 'tools/ci/test-run.py'), 'prepare', '--output', str(inputs)]
    if source_path is not None:
        argv += ['--source-start', str(source_path)]
    if profile is not None:
        argv += ['--profile', profile]
    if formal:
        argv.append('--formal')
    with (inputs.parent / 'prepare.log').open('xb') as log:
        subprocess.run(argv, cwd=repo, stdout=log, stderr=subprocess.STDOUT, check=True)
    return inputs


def prepared_inventory(repo, inputs):
    inputs = Path(inputs).resolve()
    return {
        'metadata': json.loads((inputs / 'cargo-metadata.json').read_text()),
        'receipt': read_programs(inputs / 'artifacts.json'),
        'inputs': str(inputs),
        'repo': str(Path(repo).resolve()),
    }


RUNNERS = {'sql': 'novarocks-sql-test', 'system': 'novarocks-system-tests'}
FIXTURE_PARENT_INPUTS = ('NOVA_FIXTURE_RUN_CONTEXT', 'NOVA_FIXTURE_RUN_STORAGE')


def runner_declarations(repo, receipt, program, arguments=()):
    argv = [receipt[program]['path'], '--list-declarations', *arguments]
    result = subprocess.run(argv, cwd=repo, text=True, capture_output=True)
    if result.returncode:
        raise ValueError(f"{program} declaration failed: {result.stderr.strip()}")
    return json.loads(result.stdout)


def stage_declarations(repo):
    return json_command(['bash', str(Path(repo) / 'tools/ci/local-full-ci.sh'), '--list-stages'], repo)


def inventory(repo, inputs):
    native = prepared_inventory(repo, inputs)
    return dict(native,
        sql=runner_declarations(repo, native['receipt'], 'novarocks-sql-test'),
        system=runner_declarations(repo, native['receipt'], 'novarocks-system-tests'),
        stages=stage_declarations(repo))


def selection(repo, base, native, declaration):
    def git(*args):
        return subprocess.check_output(['git', *args], cwd=repo, text=True).strip()

    resolved = git('rev-parse', '--verify', '--end-of-options', base + '^{commit}')
    merge_base = git('merge-base', 'HEAD', resolved)
    rules = json.loads((Path(repo) / 'tools/ci/verification/impact-rules.json').read_text())
    paths = changed_paths(repo, resolved, merge_base=merge_base)
    sides, recognized = functional.resolve(
        paths, declaration, native['sql'], native['system'],
        lambda side, arguments: runner_declarations(repo, native['receipt'], RUNNERS[side], arguments))
    chosen = select(paths, native['metadata'], native['stages'], rules, repo,
                    native_inputs=recognized)
    chosen['functional_verification'] = sides
    chosen['declaration'] = declaration
    sql_members = {row['id'] for row in sides['sql']['members'] if row['active']}
    system_members = {row['id'] for row in sides['system']['members'] if row['active']}
    chosen['sql_cases'] = [case for suite in native['sql']['suites'] for case in suite['cases']
                           if case['id'] in sql_members]
    chosen['system_scenarios'] = [scene for scene in native['system']['scenarios']
                                  if f"system-scenario:{scene['name']}" in system_members]
    chosen['base'] = {'argument': base, 'commit': resolved, 'merge_base': merge_base}
    return chosen


FROZEN_SELECTION_SCHEMA = 6
READABLE_FROZEN_SELECTION_SCHEMAS = (5, FROZEN_SELECTION_SCHEMA)
DEFAULT_SYSTEM_ROLE_TEMPLATE_DIR = 'tools/ci/fixtures/system-scenarios-base'


def freeze_selection(repo, inputs, base, declaration, *, sql_config=None, system_role_template_dir=None,
                     profile=None, fixture_budget_secs=3600):
    native = inventory(repo, inputs)
    chosen = selection(repo, base, native, declaration)
    scope_values = scopes(repo, native, chosen)
    formal_scopes = ([scope for scope in scope_values if not scope.key.startswith('functional:')]
                     + sql_scopes(native['sql'], set()) + system_scopes(native['system'], set()))
    prepared = read_json(inputs / 'prepared.json', 2)
    if profile is not None and profile != prepared['profile']:
        raise ValueError('explicit nextest profile differs from preparation profile')

    def config(value):
        return str((Path(repo) / value).resolve()) if value else None

    role_template = config(system_role_template_dir or DEFAULT_SYSTEM_ROLE_TEMPLATE_DIR)
    native['settings'] = {
        'nextest_profile': prepared['profile'],
        'sql_config': config(sql_config or os.environ.get('NOVAROCKS_SQL_TEST_CONFIG')),
        'sql_arguments': ['--mode', 'verify', '--cluster-mode', 'cross-process',
                          '--cluster-size', '3'],
        'system_role_template_dir': role_template,
        'system_role_template_sha256': identity_snapshot.role_template_digest(role_template),
        'system_arguments': ['--cluster-size', '3', '--timeout-secs', '900'],
        'fixture_budget_secs': fixture_budget_secs,
        'fixture_parent_environment': {key: os.environ.get(key) for key in FIXTURE_PARENT_INPUTS},
    }
    native['stage_specs'] = {
        item['name']: stage_spec(repo, native, item, STAGE_OUTPUT)
        for item in chosen['stages'] if native_stage_mode(item) == 'default'
    }
    return {
        'schema': FROZEN_SELECTION_SCHEMA, 'selection': chosen, 'scopes': [scope_dict(scope) for scope in scope_values],
        'formal_scopes': [scope_dict(scope) for scope in formal_scopes],
        'native': {key: native[key] for key in ('receipt', 'settings', 'metadata', 'stage_specs',
                                               'regular_inventory', 'ignored_units', 'repo', 'inputs')},
    }


def native_list(inputs, expression=None, ignored=None):
    inputs = Path(inputs)
    prepared = read_json(inputs / 'prepared.json', 2)
    command = prepared['list_argv'] + ['--profile', prepared['profile']]
    cwd = prepared.get('cwd')
    if expression:
        command += ['-E', expression]
    if ignored:
        command += ['--run-ignored', ignored]
    return json.loads(subprocess.check_output(command, cwd=cwd, text=True))


def ignored_inventory(native, listing):
    """The native selector, rather than Python, resolves every ignored rule."""
    requests = native_selector_requests(native['metadata'])
    results = {request['key']: native_list(native['inputs'], request['filterset'], 'only')
               for request in requests}
    bindings = json.loads((Path(native['inputs']) / 'test-artifacts.json').read_text())
    checked = validate_declarations(native['metadata'], listing, bindings, results)
    if not checked['ok']:
        raise ValueError('invalid native Rust declarations: ' + '; '.join(checked['errors']))
    request_by_key = {request['key']: request for request in requests}
    packages = {package['id']: package for package in native['metadata']['packages']}
    units = {}
    for coverage in checked['coverage']:
        request = request_by_key[coverage['declarations'][0]]
        declaration = packages[request['package_id']]['metadata']['novarocks']['test']['ignored'][request['index']]
        units[coverage['unit']] = dict(declaration, package=request['package'], filterset=request['filterset'])
    native['ignored_units'] = units
    return units


def rust_environment(repo, native):
    return dict(os.environ, NOVAROCKS_BIN=native['receipt']['novarocks']['path'], NOVAROCKS_WORKSPACE_ROOT=str(Path(repo).resolve()))


# Design: ADR-0186 (docs/adr/ADR-0186-layered-verification-and-read-only-evidence-composition.md)
def scopes(repo, native, chosen):
    """Build obligations from native declarations before reading any attempt."""
    return (rust_scopes(native, chosen)
            + functional_scopes(chosen)
            + stage_scopes(native['stages'], {item['name'] for item in chosen['stages']}))


def functional_scopes(chosen):
    scopes = []
    for side, report in chosen['functional_verification'].items():
        units = tuple(UnitKey.parse(row['id']) for row in report['members'] if row['active'])
        if units:
            scopes.append(Scope('functional:' + side, units))
    return scopes


def rust_scopes(native, chosen):
    inputs = Path(native['inputs'])
    listing = native_list(inputs, ignored='all')
    ignored = ignored_inventory(native, listing)
    native['regular_inventory'] = listing
    selected = native_list(inputs, chosen['rust_filterset'], 'all') if chosen['rust_filterset'] else {'rust-suites':{}}
    bindings = read_json(inputs / 'test-artifacts.json', 2)['binaries']
    result = []
    for binary, suite in listing['rust-suites'].items():
        for name, case in suite['testcases'].items():
            classification = ignored.get('rust-test:' + binary + '::' + name)
            if case.get('ignored') and (not classification or classification['class'] != 'heavy'):
                continue
            key = binary + '::' + name
            unit = UnitKey('rust-test', key)
            wanted = selected.get('rust-suites', {}).get(binary, {}).get('testcases', {}).get(name, {}).get('filter-match', {}).get('status') == 'matches'
            if binary not in bindings:
                raise ValueError('native listed test has no prepared binding: ' + str(unit))
            result.append(Scope(str(unit), (unit,), initial_state='isolated', selected=wanted,
                                tier='heavy' if case.get('ignored') else 'regular'))
    chosen['resolved_heavy_ignored'] = [dict(ignored[str(scope.units[0])], unit=str(scope.units[0]), selected=scope.selected)
                                      for scope in result if scope.tier == 'heavy']
    result.append(Scope('rust-doctest:workspace', (UnitKey('rust-doctest','workspace'),),
                        initial_state='isolated', selected=chosen['doctest']))
    return result


def sql_scopes(declarations, selected):
    result = []
    for suite in declarations['suites']:
        groups = {'regular': [], 'heavy': []}
        for case in suite['cases']:
            tier = 'heavy' if case['explicit_only'] else 'regular'
            groups[tier].append(UnitKey.parse(case['id']))
        key = 'sql-suite:' + suite['name']
        for tier, units in groups.items():
            if units:
                suffix = ':explicit' if tier == 'heavy' and groups['regular'] else ''
                result.append(Scope(key + suffix, tuple(units), selected=suite['name'] in selected,
                                    tier=tier, suspended=bool(suite.get('disabled_reason'))))
    return result


def system_scopes(declarations, selected):
    result = []
    for item in declarations['scenarios']:
        unit=UnitKey('system-scenario',item['name'])
        result.append(Scope(str(unit), (unit,),
            selected=item['name'] in selected, tier='regular' if item.get('default') else 'heavy',
            suspended=bool(item.get('paused'))))
    return result


def stage_scopes(declarations, selected):
    result = []
    for item in declarations['stages']:
        mode = native_stage_mode(item)
        unit=UnitKey('stage',item['name'],mode)
        deferred = dict(RUST_AGGREGATE_DEFERRED) if item['name'] == RUST_AGGREGATE else None
        result.append(Scope(str(unit), (unit,), initial_state='immutable',
            selected=item['name'] in selected and deferred is None,
            tier='heavy' if item['tier']=='full' else 'regular', deferred=deferred,
            executor='independent' if mode != 'default' else 'prepared'))
    return result


STAGE_OUTPUT = '/__novarocks_verification_stage_output__'


def stage_spec(repo, native, item, output, *, adopted=True):
    argv=stage_argv(repo,native,item,output)
    argv[2]='--describe-stage'
    environment = dict(os.environ)
    environment.pop('NOVA_VERIFY_PREPARED', None)
    if adopted:
        environment['NOVA_VERIFY_PREPARED'] = native['inputs']
    descriptor = json.loads(subprocess.check_output(argv, cwd=repo, text=True, env=environment))
    if (descriptor.get('schema')!=1 or descriptor.get('name')!=item['name']
            or descriptor.get('argv')!=descriptor.get('spec',{}).get('native_command')):
        raise ValueError('invalid native stage command descriptor')
    spec=descriptor['spec']
    if 'inputs' in item:spec['inputs']=item['inputs']
    if 'env_inputs' in item:spec['env_inputs']=item['env_inputs']
    return spec


def stage_argv(repo,native,item,output):
    return ['bash',str(Path(repo)/'tools/ci/local-full-ci.sh'),'--run-stage',item['name'],str(Path(native['inputs'])/'artifacts.json'),str(output)]


def functional_argv(native, chosen, side, *, output=None):
    settings = native['settings']
    argv = [native['receipt'][RUNNERS[side]]['path']]
    if side == 'system':
        argv += ['--binary', native['receipt']['novarocks']['path'],
                 '--role-template-dir', settings['system_role_template_dir']]
    else:
        config = settings['sql_config']
        if not config:
            raise ValueError('NOVAROCKS_SQL_TEST_CONFIG or --sql-config is required')
        argv += ['--config', config]
    argv += settings[side + '_arguments']
    argv += ['--fixture-budget-secs', str(settings['fixture_budget_secs'])]
    selected = chosen['functional_verification'][side]
    # Schema 5 saved its only argv in arguments. Resume keeps those bytes.
    dispatch_arguments = selected.get('execution_arguments', selected['arguments'])
    argv += dispatch_arguments
    if output is None:
        return argv + ['--check-run-inputs']
    return argv + (['--results-file', str(output)] if side == 'sql'
                   else ['--artifact-root', str(output)])


def functional_spec(native, chosen, side):
    if side == 'sql':
        declared = {case['id']: case['conditions'].get('env_inputs')
                    for case in chosen['sql_cases']}
    else:
        declared = {item['name']: item['declaration'].get('env_inputs')
                    for item in chosen['system_scenarios']}
    spec = {'env_inputs': invocation_record.merge_env_inputs(declared), 'env_inputs_by_owner': declared,
            'batch_requirements': chosen['functional_verification'][side]['batch_requirements']}
    if side == 'system':
        settings = native['settings']
        spec['role_template'] = {'path': settings['system_role_template_dir'],
                                 'sha256': settings['system_role_template_sha256']}
    return spec


def functional_preflight(repo, attempt, native, chosen, selected, environment):
    checks = {}
    for side in functional.SIDES:
        if 'functional:' + side not in selected:
            continue
        try:
            argv = functional_argv(native, chosen, side)
            spec = functional_spec(native, chosen, side)
            if side == 'system':
                role_template = spec['role_template']
                if identity_snapshot.role_template_digest(role_template['path']) != role_template['sha256']:
                    raise ValueError('role template differs from the frozen verification selection')
            result = subprocess.run(argv, cwd=repo, env=environment, text=True, capture_output=True)
            checks[side] = {'exit': result.returncode, 'stderr': result.stderr,
                            'stdout': result.stdout, 'argv': argv}
        except (OSError, ValueError) as error:
            checks[side] = {'exit': None, 'error': str(error)}
    if checks:
        write_record(attempt / 'functional-preflight.json', {'schema': 1, 'checks': checks})
    return checks


def functional_environment(native, environment):
    result = dict(environment)
    for key, value in native['settings']['fixture_parent_environment'].items():
        if value is None:
            result.pop(key, None)
        else:
            result[key] = value
    return result


def invoke(root,repo,kind,name,units,argv,spec,materials,environment=None):
    environment = dict(os.environ if environment is None else environment)
    argv = [str(value) for value in argv]
    native_argv = argv
    if kind == 'functional-system':
        owner = Path(root) / 'system-process-owner'
        materials = dict(materials, process_exit=str(owner / 'executor.json'),
                         process_cleanup=str(owner / 'cleanup-summary.json'))
        spec = dict(spec, native_command=native_argv)
        argv = [sys.executable, str(Path(repo) / 'tools/ci/test-run.py'),
                'functional-side', '--output', str(owner), '--', *native_argv]
    started = invocation_record.start(root, repo, kind, name, [str(unit) for unit in units],
                                      argv, spec, environment,
                                      materials=materials if kind.startswith('functional-') else None)
    record = json.loads(started.read_text())
    log = Path(root) / 'logs' / ('{:04d}.log'.format(record['seq']))
    log.parent.mkdir(parents=True, exist_ok=True)
    if kind in {'sql-suite', 'functional-sql', 'functional-system'}:
        environment.update(invocation_record.child_environment(started))
    code = None
    spawn_error = None
    with log.open('xb') as stream:
        try:
            code = subprocess.run(argv, cwd=repo, env=environment, stdout=stream,
                                  stderr=subprocess.STDOUT).returncode
        except OSError as error:
            spawn_error = {'type': type(error).__name__, 'message': str(error)}
            stream.write(('executor did not start: ' + str(error) + '\n').encode())
    wrapper_code = code
    if kind == 'functional-system' and code is not None:
        try:
            owner_exit = json.loads(Path(materials['process_exit']).read_text())
            if owner_exit.get('argv') != native_argv or owner_exit.get('wait_status') is None:
                raise ValueError('System process owner did not witness the native command exit')
            code = owner_exit['returncode']
        except (OSError, ValueError, KeyError):
            code = None
            spawn_error = {'type': 'UnknownNativeExit',
                           'message': 'System process owner exit record is missing or incomplete'}
    invocation_record.finish(started, code, str(log), materials, spawn_error=spawn_error,
                             wrapper_code=wrapper_code if kind == 'functional-system' else None)
    return wrapper_code if wrapper_code is not None else 127


def confirmations(attempt):
    result=[]
    for path in sorted(Path(attempt).glob('cleanup-confirmation*.json')):
        value=json.loads(path.read_text())
        if value.get('schema')!=1 or value.get('attempt')!=Path(attempt).name:
            raise ValueError('cleanup confirmation belongs to another attempt or schema: '+str(path))
        result.extend(value.get('confirmations',[]))
    return result


def owned_attempt(root, declarations=(), current=False, *, run_id=None, preparation=None):
    """Read only native batch roots referenced by this attempt's own records."""
    root=Path(root).resolve()
    declarations = scope_index(declarations)
    result=read_attempt(root, declarations, current=current, run_id=run_id, preparation=preparation)
    seen={(root/'rust/execution-index.json').resolve()}
    indices=set(root.glob('rust-heavy-*/execution-index.json'))
    if (root/'execution-index.json').is_file():indices.add(root/'execution-index.json')
    for path in sorted((root/'invocations').glob('*.json')):
        if path.name.endswith('.started.json'):
            continue
        record=read_json(path, 2)
        ref=record.get('materials',{}).get('execution_index')
        if ref:
            if isinstance(ref,dict):ref=ref['path']
            path_ref=Path(ref)
            indices.add(path_ref if path_ref.is_absolute() else path.parent/path_ref)
    for index in sorted(indices):
        index=index.resolve()
        if index in seen:
            continue
        if root.resolve() not in index.parents:
            raise ValueError('native batch reference is outside its owning attempt: ' + str(index))
        seen.add(index)
        observations,errors=read_rust(index.parent, result.id, declarations, run_id=result.run_id, preparation=preparation)
        namespace=str(index.parent.relative_to(root)) if root in index.parents else str(index.parent)
        for observation in observations:
            observation.lifecycle=namespace+'/'+observation.lifecycle
        if index.parent.name == 'rust-heavy-java-rest':
            status_path = root / 'java-rest-inputs/owner-result.json'
            command_returned = None
            try:
                status = json.loads(status_path.read_text())
                summary = status.get('cleanup', {}).get('summary', 'unknown')
                command_returned = status.get('command_returned')
                if summary not in ('ok', 'violation') or (command_returned is not True and summary != 'violation'):
                    summary = 'unknown'
            except (OSError, ValueError):
                summary = 'unknown'
            for observation in observations:
                native_cleanup = observation.cleanup
                observation.detail['native_cleanup'] = native_cleanup
                observation.detail['java_rest_owner_cleanup'] = dict(
                    summary=summary, command_returned=command_returned)
                if 'violation' in (native_cleanup, summary):
                    observation.cleanup = 'violation'
                elif native_cleanup != 'ok' or summary != 'ok':
                    observation.cleanup = 'unknown'
                else:
                    observation.cleanup = 'ok'
                observation.detail['java_rest_owner_result'] = str(status_path)
        result.observations.extend(observations)
        result.errors.extend(errors)
    return result


def compose_root(root, scope_values, target, layer='dev', current=None, independent_results=()):
    root = Path(root).resolve()
    attempts, confirmed = [], []
    run_id = target['run_id']
    candidates = sorted(child for child in (root / 'attempts').glob('*')
                        if child.is_symlink() or (child / 'selection.json').is_file())
    start = target.get('source_start')
    source_errors = []
    for observation in sorted((root / 'resumes').glob('*/source-start.json')):
        if root not in observation.resolve().parents:
            raise ValueError('source observation is outside its verification run')
        if read_json(observation, 2) != start:
            source_errors.append(str(observation))
    for child in candidates:
        if child.resolve() != child:
            raise ValueError('attempt reference is outside its verification run')
        selection = read_json(child / 'selection.json', 2)
        if selection.get('run_id') != run_id or selection.get('attempt_id') != child.name:
            raise ValueError('attempt belongs to another verification run: ' + str(child))
        end = child / 'source-end.json'
        if end.is_file():
            if child not in end.resolve().parents:
                raise ValueError('source observation is outside its verification attempt')
            if read_json(end, 2) != start:
                source_errors.append(str(end))
        elif (child / 'execution.json').is_file():
            source_errors.append(str(end))
        attempt = owned_attempt(child, scope_values, current=child.name == current,
                                run_id=run_id, preparation=target.get('inputs'))
        attempts.append(attempt)
        confirmed.extend(confirmations(child))
    if source_errors:
        target = dict(target, source_valid=False)
    disposition = Dispositions.read(Path(__file__).resolve().parents[1]/'baselines/dispositions.json')
    target = dict(target, current_attempt=current or (attempts[-1].id if attempts else None))
    value = compose(target, layer, attempts, scope_values, disposition, confirmed,
                    admission_current=layer == 'admission')
    if source_errors:
        value['source_errors'] = {'reason': 'source state changed during verification run',
                                  'observations': source_errors}
    if current:
        execution = root / 'attempts' / current / 'execution.json'
        if execution.is_file():
            value['execution_errors'] = read_json(execution)['errors']
    if target.get('setup_error'):
        value['setup_error'] = target['setup_error']
        value['layer_ok'] = False
    value['evidence_class']='local-rehearsal' if layer=='admission' else 'local-development'
    if layer=='admission':
        rehearsal_scopes=copy.deepcopy(required_scopes('admission',scope_values))
        for scope in rehearsal_scopes:
            scope.selected=True
            scope.deferred=None
            scope.executor="prepared"
        rehearsal=compose(target,'dev',attempts,rehearsal_scopes,disposition,confirmed)
        value['local_rehearsal']={
            'membership':'all regular units before admission quarantine exclusions',
            'qualifies_for_admission':False,
            'layer_ok_semantics':'development composition of all regular units, including quarantined units',
            'admission_membership_exclusions':{str(unit):entry
                for scope in rehearsal_scopes for unit in scope.units
                for entry in [disposition.excluded(unit)] if entry},
            'layer_ok':rehearsal['layer_ok'],'scopes':rehearsal['scopes']}
    audit_failed = False
    if layer == 'dev':
        # Read deferred-stage observations through the same evidence rules. They
        # do not create a second execution obligation or a synthetic stage PASS.
        deferred = [copy.deepcopy(scope) for scope in scope_values if scope.deferred and not scope.selected]
        for scope in deferred:
            scope.selected = True
        audit = compose(target, 'dev', attempts, deferred, disposition, confirmed)
        value['deferred_scopes'] = audit['scopes']
        audit_failed = any(item['verdict'] in {'failed', 'inconsistent'} or item['cleanup_obligations']
                           for item in audit['scopes'])
        if audit_failed:
            value['layer_ok'] = False
    value['resume_exceptions'] = []
    for child in candidates:
        selection_file = child/'selection.json'
        if selection_file.is_file():
            exception = json.loads(selection_file.read_text()).get('resume_exception')
            if exception:
                value['resume_exceptions'].append({'attempt':child.name,
                    'selection':str(selection_file), 'exception':exception})
    value['unselected_obligations']=unselected_obligations(scope_values)
    value['independent_obligations'] = [scope_dict(scope) for scope in scope_values
                                        if scope.selected and not scope.suspended
                                        and scope.executor == 'independent']
    value['delivery'] = independent_delivery(value, target, independent_results)
    if layer == 'dev':
        saved_path = root / 'selection.json'
        saved = read_json(saved_path, READABLE_FROZEN_SELECTION_SCHEMAS)['selection'] if saved_path.is_file() else {}
        side_reports = saved.get('functional_verification', {})
        active = {row['key']: row for row in value['scopes']}
        preflights = {side: [] for side in side_reports}
        for child in candidates:
            path = child / 'functional-preflight.json'
            if not path.is_file():
                continue
            for side, check in read_json(path)['checks'].items():
                if side in preflights:
                    preflights[side].append({'attempt': child.name, 'ref': str(path), **check})
        value['functional_verification'] = {
            side: dict(report, result=active.get('functional:' + side),
                       preflights=preflights[side],
                       status=active.get('functional:' + side, {}).get('verdict', 'no_obligations'))
            for side, report in side_reports.items()
        }
        workspace = [item for key, item in active.items() if not key.startswith('functional:')]
        workspace_ok = (not audit_failed and not source_errors and all(
            row['verdict'] in {'satisfied', 'known_failure', 'excluded'}
            and not row['cleanup_obligations'] for row in workspace))
        workspace_ok &= all(row['status'] == 'pass' for row in value['delivery']['independent'])
        value['workspace_verification'] = {
            'status': ('FAIL' if not workspace_ok else
                       'PASS' if workspace or value['independent_obligations'] else 'NO_OBLIGATIONS'),
            'scopes': [row['key'] for row in workspace],
        }
        value['joint_full_regression'] = {
            'status': 'NOT_RUN', 'reason': 'normal development verification does not run the joint full suite'}
        no_obligations = not value['scopes'] and not value['independent_obligations']
        if (no_obligations and not audit_failed and not target.get('setup_error')
                and target.get('source_valid', True)):
            value['layer_ok'] = True
            value['delivery']['status'] = 'pass'
            value['status'] = 'NO_OBLIGATIONS'
        else:
            value['layer_ok'] = value['delivery']['status'] == 'pass'
            value['status'] = 'PASS' if value['layer_ok'] else 'FAIL'
    output=exclusive(root/'compositions','composition')/'composition.json'
    write_record(output,value)
    return value,output


def independent_delivery(composition, target, result_paths):
    by_scope = {}
    for path in result_paths:
        record = read_json(path)
        scope = record['scope']
        if scope in by_scope:
            raise ValueError('multiple independent results cited for ' + scope)
        by_scope[scope] = (Path(path).resolve(), record)
    rows = []
    for scope in composition['independent_obligations']:
        key = scope['key']
        if key not in by_scope:
            rows.append({'scope': key, 'status': 'not_run'})
            continue
        path, record = by_scope.pop(key)
        if (record['source_start'] != target['source_start']
                or record['source_end'] != target['source_start']
                or record['run_id'] == target['run_id']):
            raise ValueError('independent result does not bind the target source: ' + str(path))
        status = record['status']
        if status not in {'pass', 'fail', 'not_run'}:
            raise ValueError('unsupported independent result status: ' + str(path))
        native = Path(record['native_invocation']).resolve()
        if path.parent not in native.parents or record['run_id'] != path.parent.name:
            raise ValueError('independent native result is outside its owning run: ' + str(path))
        invocation = read_json(native, 2)
        if (invocation['run_id'] != record['run_id'] or invocation['attempt_id'] != record['run_id']
                or invocation['units'] != [key] or invocation['exit'] != record['exit']
                or invocation['cleanup']['summary'] != record['cleanup']):
            raise ValueError('independent result conflicts with its native invocation: ' + str(path))
        if status == 'pass' and (record['exit']['code'] != 0 or record['cleanup'] != 'ok'):
            raise ValueError('independent result lacks a successful native exit and cleanup')
        rows.append({'scope': key, 'status': status, 'run_id': record['run_id'], 'ref': str(path)})
    if by_scope:
        raise ValueError('independent result is outside the saved selection: ' + ', '.join(by_scope))
    result = 'pass'
    if not composition['layer_ok'] or any(row['status'] == 'fail' for row in rows):
        result = 'fail'
    elif any(row['status'] != 'pass' for row in rows):
        result = 'incomplete'
    return {'status': result, 'independent': rows}


def execute_independent(repo, root, name):
    native = {'inputs': str(root / 'unused')}
    stages = json_command(['bash', str(repo / 'tools/ci/local-full-ci.sh'), '--list-stages'], repo)
    item = next((item for item in stages['stages'] if item['name'] == name), None)
    if item is None or native_stage_mode(item) == 'default':
        raise ValueError('not a declared independent verification stage: ' + name)
    mode = native_stage_mode(item)
    unit = UnitKey('stage', name, mode)
    attempt = exclusive(root / 'independent', mode)
    source = identity_snapshot.source_snapshot(repo)
    write_record(attempt / 'source-start.json', source)
    env = dict(os.environ, NOVA_VERIFY_RUN_ID=attempt.name, NOVA_VERIFY_ATTEMPT_ID=attempt.name)
    env.pop('NOVA_VERIFY_PREPARED', None)
    spec = stage_spec(repo, native, item, attempt / 'stage-runtime', adopted=False)
    if mode == 'miri':
        toolchain = env.get('MIRI_TOOLCHAIN', 'nightly')
        tools_argv = ['rustup', 'run', toolchain, 'rustc', '-vV']
    else:
        tools_argv = ['rustc', '-vV']
    compiler = subprocess.run(tools_argv, cwd=repo, env=env, text=True,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    write_record(attempt / 'toolchain.json', {'argv': tools_argv, 'exit': compiler.returncode,
                                             'output': compiler.stdout})
    code = invoke(attempt, repo, 'stage', name, [unit], stage_argv(repo, native, item, attempt / 'stage-runtime'),
                  spec, {}, env)
    end = identity_snapshot.source_snapshot(repo)
    write_record(attempt / 'source-end.json', end)
    evidence = owned_attempt(attempt, [Scope(str(unit), (unit,))], current=True)
    observation = evidence.observations[0]
    status = ('pass' if code == 0 and compiler.returncode == 0 and source == end
              and observation.terminated and observation.cleanup == 'ok' else
              'fail' if observation.terminated else 'not_run')
    path = write_record(attempt / 'result.json', {
        'schema': 1, 'run_id': attempt.name, 'scope': str(unit), 'mode': mode,
        'source_start': source, 'source_end': end, 'status': status,
        'exit': observation.detail['invocation']['exit'], 'cleanup': observation.cleanup,
        'native_invocation': observation.ref, 'toolchain': str(attempt / 'toolchain.json'),
    })
    return status, path


def _resource_checks(path, run_command):
    """A referenced registration is required evidence, including failed reads."""
    path=Path(path)
    try:
        value=json.loads(path.read_text())
    except (OSError,ValueError) as error:
        return [{'ref':str(path),'ok':False,'error':str(error)}]
    if (value.get('schema')!=1 or not all(isinstance(value.get(key),str) and value[key]
            for key in ('owner','id','label')) or value.get('state') not in {'registered','released','cleanup_failed'}):
        return [{'ref':str(path),'ok':False,'reason':'unsupported external resource registration'}]
    if value['state']=='released':
        return [{'ref':str(path),'ok':True,'state':'released','source':'resource-owner'}]
    label='label=com.docker.compose.project='+value['label']
    checks=[]
    for command in (['docker','ps','-aq','--filter',label],['docker','network','ls','-q','--filter',label],
                    ['docker','volume','ls','-q','--filter',label]):
        try:
            result=run_command(command,capture_output=True,text=True,check=False)
            checks.append({'ref':str(path),'argv':command,'exit':result.returncode,
                           'empty':not result.stdout.strip(),'ok':result.returncode==0 and not result.stdout.strip()})
        except (OSError,subprocess.SubprocessError) as error:
            checks.append({'ref':str(path),'argv':command,'ok':False,'error':str(error)})
    return checks


def _resolve_ref(base, ref):
    if isinstance(ref,dict):ref=ref['path']
    path=Path(ref)
    return path if path.is_absolute() else Path(base)/path


def _producer_cleanup_checks(observation, attempt, run_command, cache):
    invocation=observation.detail.get('invocation',{})
    if invocation.get('execution',{}).get('started') is False and invocation['execution'].get('error'):
        return [{'ref':observation.ref,'ok':True,'source':'executor','reason':'native process did not start'}]
    refs=list(invocation.get('cleanup',{}).get('refs',[]))
    materials=invocation.get('materials',{})
    checks=[]
    base=Path(observation.ref.split('#',1)[0]).parent
    def registration(ref):
        path=_resolve_ref(base,ref).resolve()
        if path not in cache:cache[path]=_resource_checks(path,run_command)
        return cache[path]
    def monitor(ref):
        path=_resolve_ref(base,ref)
        status=read_monitor_cleanup(path)
        return {'ref':str(path),'ok':status=='ok','status':status,'source':'monitor'}
    def resources(values):
        result=[]
        for value in values:
            ref=value.get('registration')
            if not ref:
                result.append({'ok':False,'reason':'resource registration reference is missing'})
            else:
                result.extend(registration(ref))
        return result
    if observation.unit.kind=='system-scenario':
        if invocation.get('kind') == 'functional-system' and (
                observation.detail.get('invocation_exited') is not True
                or observation.detail.get('process_cleanup') not in {'ok', 'owner_lost_reaped'}):
            return [{'ref': observation.ref, 'ok': False,
                     'reason': 'the original System process owner must close its managed process registry'}]
        ref=materials.get('teardown')
        if not ref:
            return [{'ref':observation.ref,'ok':False,'reason':'System teardown reference is missing'}]
        path=_resolve_ref(base,ref)
        try:
            value=json.loads(path.read_text())
            if value.get('schema')!=1:raise ValueError('unsupported System teardown schema')
            fixture,cluster=value['fixture'],value['cluster']
            resource_values=fixture.get('resources',[])
            resource_checks=resources(resource_values)
            checks.extend(resource_checks)
            fixture_status=fixture['teardown']['status']
            checks.append({'ref':str(path),'domain':'fixture','ok':fixture_status=='ok' or
                           (fixture_status=='failed' and bool(resource_values) and all(c['ok'] for c in resource_checks))})
            if cluster.get('partial_cleanup')=='monitor' or cluster['shutdown']=='failed':
                monitors=materials.get('monitors',[])
                checks.extend(monitor(ref) for ref in monitors)
                if not monitors:checks.append({'ref':str(path),'domain':'cluster','ok':False,'reason':'exact monitor references are missing'})
            else:
                checks.append({'ref':str(path),'domain':'cluster','ok':cluster['shutdown'] in {'ok','not_applicable'}})
            producer_refs={str(_resolve_ref(base,ref))}
            producer_refs.update(str(_resolve_ref(base,r['registration'])) for r in resource_values if r.get('registration'))
            producer_refs.update(str(_resolve_ref(base,r)) for r in materials.get('monitors',[]))
            for ref in refs:
                path_ref=_resolve_ref(base,ref)
                if str(path_ref) not in producer_refs:
                    checks.append({'ref':str(path_ref),'ok':False,'reason':'unclassified required cleanup reference'})
        except (OSError,ValueError,KeyError,TypeError) as error:
            checks.append({'ref':str(path),'ok':False,'error':str(error)})
        return checks
    if observation.unit.kind=='sql-case':
        if invocation.get('kind') == 'functional-sql' and (
                observation.detail.get('invocation_exited') is not True
                or observation.detail.get('scratch_cleanup') not in {'ok', 'not_needed'}):
            return [{'ref': observation.ref, 'ok': False,
                     'reason': 'the original SQL process exit and run scratch cleanup are required'}]
        path=Path(observation.ref.split('#',1)[0])
        try:
            raw=path.read_bytes()
            if not raw.endswith(b'\n'):raise ValueError('unfinished SQL result record')
            records=[json.loads(line) for line in raw.splitlines()]
            suite_name,case_name=observation.unit.id.split('/',1)
            if observation.ref.partition('#')[2]!=observation.unit.id:
                raise ValueError('SQL cleanup reference does not identify the observed case')
            cases=[value for value in records if value.get('kind')=='case'
                   and value.get('suite')==suite_name and value.get('case')==case_name
                   and value.get('lifecycle_id')==observation.detail.get('native_lifecycle')]
            closures=[value for value in records if value.get('kind')=='suite'
                      and value.get('suite')==suite_name
                      and value.get('lifecycle_id')==observation.detail.get('native_lifecycle')]
            if len(cases)!=1 or len(closures)!=1:
                checks.append({'ref':observation.ref,'domain':'case/suite','ok':False,
                               'reason':'exact SQL case and suite cleanup lifecycle records are missing or ambiguous'})
            else:
                if _sql_case_cleanup_failed(cases[0].get('failure')):
                    checks.append({'ref':observation.ref,'domain':'case','ok':False,
                                   'reason':'case cleanup failed; no exact independent case cleanup confirmation is available'})
                suite_status=closures[0].get('cleanup',{}).get('status')
                if suite_status!='ok':
                    checks.append({'ref':observation.ref,'domain':'suite','ok':False,
                                   'reason':'suite cleanup failed or is unknown; no exact independent suite cleanup confirmation is available'})
            fixtures=[value for value in records if value.get('kind')=='fixture']
            servers=[value for value in records if value.get('kind')=='server']
            if not fixtures or (any(value.get('kind')=='selection' for value in records) and not servers):
                checks.append({'ref':str(path),'ok':False,'reason':'SQL cleanup producer records are missing'})
            for fixture in fixtures:
                resource_values=fixture.get('resources',[])
                resource_checks=resources(resource_values);checks.extend(resource_checks)
                checks.append({'ref':str(path),'domain':'fixture','ok':fixture['shutdown']['status']!='failed' or
                               (bool(resource_values) and all(c['ok'] for c in resource_checks))})
            for server in servers:
                cleanup=server['cleanup'];status=cleanup['status']
                if status!='failed':
                    checks.append({'ref':str(path),'domain':'server','ok':status in {'ok','not_launched','external'}})
                elif cleanup.get('residual_pids'):
                    for pid in cleanup['residual_pids']:
                        try:
                            os.kill(int(pid),0)
                            absent=False
                        except ProcessLookupError:absent=True
                        except (PermissionError,ValueError):absent=False
                        checks.append({'ref':str(path),'domain':'server','pid':pid,'ok':absent})
                else:
                    checks.append({'ref':str(path),'domain':'server','ok':False,'reason':'failed Server cleanup has no exact residual process facts'})
        except (OSError,ValueError,KeyError,TypeError) as error:
            checks.append({'ref':str(path),'ok':False,'error':str(error)})
        return checks
    if observation.unit.kind.startswith('rust-'):
        raw_path=Path(observation.ref.split('#',1)[0])
        root=raw_path.parent
        while root!=root.parent and not (root/'execution-index.json').is_file():root=root.parent
        try:
            index=json.loads((root/'execution-index.json').read_text())
            key='doctest_cleanup' if observation.unit.kind=='rust-doctest' else 'rust_cleanup'
            return [monitor(_resolve_ref(root,index['materials'][key]))]
        except (OSError,ValueError,KeyError) as error:
            return [{'ref':str(raw_path),'ok':False,'error':str(error)}]
    for ref in refs:
        path=_resolve_ref(base,ref)
        try:value=json.loads(path.read_text())
        except (OSError,ValueError):value=None
        if isinstance(value,dict) and all(key in value for key in ('owner','id','label')):
            checks.extend(registration(ref))
            continue
        status=read_monitor_cleanup(path)
        if status=='ok':checks.append({'ref':str(path),'ok':True,'source':'monitor'})
        else:checks.append({'ref':str(path),'ok':False,'status':status,'reason':'required cleanup reference is missing or unconfirmed'})
    return checks or [{'ref':observation.ref,'ok':False,'reason':'no exact cleanup facts are available'}]


def cleanup_confirmation(attempt,observation=None,run_command=subprocess.run):
    """Only observe exact resources named by producer materials; never clean them."""
    attempt=Path(attempt).resolve()
    if not (attempt / 'source-start.json').is_file() and not (attempt / 'selection.json').is_file():
        raise ValueError('cleanup confirmation requires an existing verification attempt')
    run_id = attempt.name
    selection = attempt / 'selection.json'
    if selection.is_file():
        run_id = read_json(selection, 2)['run_id']
    raw = owned_attempt(attempt, run_id=run_id)
    if not raw.observations:
        raise ValueError('cleanup confirmation requires recorded native observations')
    confirmations_out=[];cache={}
    for obs in raw.observations:
        if obs.cleanup=='ok':continue
        checks=_producer_cleanup_checks(obs,attempt,run_command,cache)
        complete=bool(checks) and all(item['ok'] for item in checks)
        confirmations_out.append({'schema':1,'attempt':attempt.name,'scope':obs.scope,'lifecycle':obs.lifecycle,'observation':obs.ref,
            'complete':complete,'summary':'ok' if complete else 'unknown','checks':checks})
    value={'schema':1,'attempt':attempt.name,'recorded_at':datetime.datetime.now(datetime.timezone.utc).isoformat(),'confirmations':confirmations_out}
    if observation is not None:
        value['manual_observation']={'path':str(Path(observation).resolve()),'sha256':identity_snapshot.digest(observation),'content':Path(observation).read_text()}
    path=attempt/'cleanup-confirmation.json'
    if path.exists():path=attempt/('cleanup-confirmation-'+secrets.token_hex(6)+'.json')
    write_record(path,value)
    return value,path


def scope_dict(scope):
    value=asdict(scope)
    value['units']=[str(unit) for unit in scope.units]
    return value


def pending_scopes(composition):
    pending = set()
    for item in composition['scopes']:
        if item['key'].startswith('functional:') and (
                item['cleanup_obligations'] or item['verdict'] in {'failed', 'inconsistent'}):
            continue
        if item['verdict'] not in {'satisfied', 'known_failure', 'excluded'} or item['cleanup_obligations']:
            pending.add(item['key'])
    return pending


def unselected_obligations(scope_values):
    return [{'key':scope.key,'reason':(scope.deferred or {}).get('reason','outside this development impact selection'),
             'backstop':(scope.deferred or {}).get('backstop','full verification' if scope.tier=='heavy' else 'admission verification'),
             'suspended':scope.suspended} for scope in scope_values if not scope.selected]


def requirement_checks(requirements, environment, native, run_command=subprocess.run):
    """Check supplied inputs without probing or provisioning the environment.

    Configuration checks only establish that the fixture was supplied. The
    native owner retains live readiness, exact input validation and cleanup.
    """
    checks=[]
    configured={
        'fixture:iceberg-rest':('NOVAROCKS_ICEBERG_REST_URI','NOVA_ENV_REST_ENV_FILE'),
        'fixture:minio':('AWS_S3_ENDPOINT','AWS_S3_ACCESS_KEY_ID','AWS_S3_SECRET_ACCESS_KEY'),
        'fixture:iceberg-rest-publication':('UEA7_TEST_CONTROL_URI',),
        'dataset:iceberg-java-oracle':('NOVAROCKS_UEA4G_ORACLE_RECEIPT','NOVAROCKS_UEA4G_ORACLE_OUTPUT'),
    }
    for requirement in requirements:
        check={'requirement':requirement,'ok':False}
        if requirement=='binary:novarocks':
            binding=native['receipt']['novarocks']
            path = Path(binding['path'])
            check.update(ok=path.is_file() and os.access(path, os.X_OK), path=str(path))
        elif requirement in {'toolchain:java','fixture:docker'}:
            check.update(ok=True, basis='delegated to the actual native command; no environment preflight')
        elif requirement in configured:
            names=configured[requirement]
            missing=[name for name in names if not environment.get(name)]
            for name in names:
                if name.endswith(('_ENV_FILE','_RECEIPT')) and environment.get(name) and not Path(environment[name]).is_file():
                    missing.append(name)
            check.update(ok=not missing,missing=sorted(set(missing)),basis='declared effective configuration; native owner validates runtime facts')
        else:
            check['reason']='no native availability contract for this requirement'
        checks.append(check)
    return checks


def _rust_binding(scope, bindings, listing=None):
    native_id=scope.units[0].id
    candidates=[]
    for binary in bindings:
        if not native_id.startswith(binary+'::'):
            continue
        name=native_id[len(binary)+2:]
        if listing is None or name in listing['rust-suites'].get(binary,{}).get('testcases',{}):
            candidates.append((binary,name))
    if len(candidates)!=1:
        raise ValueError('native Rust unit has no unique binary/test binding: '+str(scope.units[0]))
    return candidates[0]


def _rust_expression(scope, bindings, metadata, listing=None):
    if len(scope.units) > 1:
        return ' | '.join(_rust_expression(Scope(str(unit), (unit,)), bindings, metadata, listing)
                          for unit in scope.units)
    binary,name=_rust_binding(scope,bindings,listing)
    binding=bindings[binary]
    package=metadata[binding['package-id']]['name']
    for other,value in bindings.items():
        if (other!=binary and value['package-id']==binding['package-id']
                and value['binary-name']==binding['binary-name']
                and (listing is None or name in listing['rust-suites'].get(other,{}).get('testcases',{}))):
            raise ValueError('native package/binary/test selector is not unique: '+str(scope.units[0]))
    return '(package(={}) & binary(={}) & test(={}))'.format(package,binding['binary-name'],name)


def _regular_expression(scopes, bindings, metadata, listing):
    """Compress native binary sets, before native batch verification."""
    groups = {}
    for scope in scopes:
        binary,name = _rust_binding(scope, bindings, listing)
        groups.setdefault(binary, []).append(name)
    expressions = []
    for binary, names in sorted(groups.items()):
        binding = bindings[binary]
        package = metadata[binding['package-id']]['name']
        prefix = '(package(={}) & binary(={})'.format(package, binding['binary-name'])
        all_regular = {name for name, case in listing['rust-suites'][binary]['testcases'].items()
                       if not case.get('ignored')}
        if set(names) == all_regular:
            expressions.append(prefix+')')
        else:
            included = prefix+' & ('+' | '.join('test(={})'.format(name) for name in sorted(names))+'))'
            excluded = prefix+' & not ('+' | '.join('test(={})'.format(name) for name in sorted(all_regular-set(names)))+'))'
            # Resume may omit only a few already satisfied tests from a large
            # binary. Keep the shorter exact set expression below argv limits.
            expressions.append(min((included, excluded), key=lambda value: len(value.encode())))
    expression = ' | '.join(expressions)
    return expression


def _rust_batch(repo, attempt, output, expression, environment, native, scopes, *, ignored=False, doctest=True):
    expected = attempt / (output.name + '.expected.json')
    write_record(expected, sorted(str(unit) for scope in scopes for unit in scope.units))
    argv = [sys.executable, str(repo/'tools/ci/test-run.py'), 'batch', '--output', str(output),
            '--prepared', native['inputs'], '--run-id', environment['NOVA_VERIFY_RUN_ID'],
            '--attempt-id', attempt.name, '--expected-selection', str(expected)]
    if not doctest:
        argv.append('--no-doctest')
    argv += ['--', '--profile', native['settings']['nextest_profile'], '-E', expression]
    if ignored:
        argv += ['--run-ignored', 'only']
    write_record(attempt/(output.name+'.command.json'), {'argv': argv, 'cwd': str(repo)})
    with (attempt/(output.name+'.log')).open('xb') as log:
        try:
            result = subprocess.run(argv, cwd=repo, env=environment, stdout=log, stderr=subprocess.STDOUT)
            code = result.returncode
        except OSError as error:
            code = None
            log.write(('executor did not start: ' + str(error) + '\n').encode())
    write_record(attempt/(output.name+'.exit.json'), {'code': code})
    return code


def execute(repo, root, native, chosen, scope_values, target, pending=None, prior=None):
    repo=Path(repo).resolve();root=Path(root).resolve()
    env=rust_environment(repo,native)
    selected = [scope for scope in required_scopes('dev', scope_values)
                if not scope.deferred and (pending is None or scope.key in pending)]
    bindings=json.loads((Path(native['inputs'])/'test-artifacts.json').read_text())['binaries']
    metadata={package['id']:package for package in native['metadata']['packages']}
    exception=None
    candidate_refusals=[]
    # An explicit resume plus a fresh composition is required. A caller-provided
    # pending set alone cannot establish that another scope was satisfied.
    if pending is not None and {scope.key for scope in selected} == {'rust-doctest:workspace'}:
        previous, prior_path = prior
        if pending_scopes(previous) == {'rust-doctest:workspace'}:
            satisfied={item['key']:item for item in previous['scopes'] if item['verdict']=='satisfied'
                       and item['accepted_execution'] and not item['cleanup_obligations']}
            candidates=sorted((scope for scope in scope_values if scope.selected and not scope.suspended
                               and scope.tier=='regular' and scope.units[0].kind=='rust-test'
                               and scope.key in satisfied),key=lambda scope:scope.key)
            for repeated in candidates:
                try:
                    expression=_rust_expression(repeated,bindings,metadata,native.get('regular_inventory'))
                except ValueError as error:
                    candidate_refusals.append({'scope':repeated.key,'error':str(error)})
                    continue
                selected.append(repeated)
                exception={'kind':'doctest-only-native-batch',
                    'reason':'only workspace doctest remains; native G6a batch requires nonempty nextest',
                    'pending_scopes':['rust-doctest:workspace'],'repeated_satisfied_scopes':[repeated.key],
                    'actual_filterset':expression,
                    'prior_composition':str(prior_path),
                    'accepted_execution':satisfied[repeated.key]['accepted_execution']}
                break
    if not selected:
        result, path = prior or compose_root(root, scope_values, target)
        return result, path, None
    attempt = exclusive(root / 'attempts')
    env.update(NOVA_VERIFY_RUN_ID=target['run_id'], NOVA_VERIFY_ATTEMPT_ID=attempt.name,
               NOVA_VERIFY_PREPARED=native['inputs'],
               NOVA_CI_ARTIFACT_RECEIPT=str(Path(native['inputs']) / 'artifacts.json'),
               NEXTEST_PROFILE=native['settings']['nextest_profile'])
    if exception:
        exception['batch_output']=str(attempt/'rust')
    selected_keys={scope.key for scope in selected}
    write_record(attempt/'selection.json',{'schema':2, 'run_id':target['run_id'], 'attempt_id':attempt.name,
        'executed_scope_keys':sorted(selected_keys),'unselected_obligations':unselected_obligations(scope_values),
        'resume_exception':exception,'resume_candidate_refusals':candidate_refusals})
    errors=[]
    write_record(attempt / 'source-start.json', target['source_start'])
    rust=[scope for scope in selected if scope.units[0].kind=='rust-test']
    regular=[scope for scope in rust if scope.tier=='regular']
    heavy=[scope for scope in rust if scope.tier=='heavy']
    doc=any(scope.units[0].kind=='rust-doctest' for scope in selected)
    workspace=next((item for item in chosen['stages'] if item['name']=='workspace nextest and doctests'
                    and 'stage:'+item['name'] in selected_keys),None)
    batch_attempted=False
    def record_error(kind,name,code=None,error=None):
        value={'kind':kind,'name':name}
        if code is not None:value['exit']=code
        if error is not None:value['error']=str(error)
        errors.append(value)
    def run_stage(item):
        mode=native_stage_mode(item)
        unit=UnitKey('stage',item['name'],mode)
        output=attempt/'stage-runtime'/hashlib.sha256(item['name'].encode()).hexdigest()[:12]
        output.mkdir(parents=True,exist_ok=False)
        spec = native['stage_specs'][item['name']]
        spec = dict(spec, native_command=[value.replace(STAGE_OUTPUT, str(output))
                                         for value in spec['native_command']])
        materials={}
        if item['name']=='workspace nextest and doctests':
            materials={'execution_index':str(output/'rust-stage/execution-index.json')}
        elif item['name'] in {'joint tests and binaries preparation', 'main binary build information'}:
            materials = {'preparation': str(Path(native['inputs']) / 'preparation.json'),
                         'adopted': target['adopted_preparation']}
        code=invoke(attempt,repo,'stage',item['name'],[unit],stage_argv(repo,native,item,output),spec,materials,env)
        if code:record_error('stage',item['name'],code=code)
    side_env = (functional_environment(native, env) if any(
        key.startswith('functional:') for key in selected_keys) else env)
    checks = functional_preflight(repo, attempt, native, chosen, selected_keys, side_env)
    if any(result['exit'] != 0 for result in checks.values()):
        for side, result in checks.items():
            if result['exit'] != 0:
                record_error('functional-preflight', side, code=result['exit'],
                             error=result.get('error') or result['stderr'].strip()
                             or 'native runner refused the configuration')
        close_attempt(repo, attempt, errors)
        return result_for_attempt(root, scope_values, target, attempt, errors)
    try:
        if workspace:
            # This is an actual full-workspace command. A selected rdeps batch
            # can never stand in for the native orchestration stage.
            try:run_stage(workspace)
            except (OSError,ValueError,subprocess.SubprocessError) as error:record_error('stage',workspace['name'],error=error)
            batch_attempted=True
        elif regular:
            batch_attempted=True
            try:
                if not exception and native.get('regular_inventory') is not None:
                    expression = _regular_expression(regular, bindings, metadata, native['regular_inventory'])
                else:
                    expression=' | '.join(_rust_expression(scope,bindings,metadata,native.get('regular_inventory')) for scope in regular)
                code=_rust_batch(repo, attempt, attempt/'rust', expression, env, native, regular, doctest=doc)
                if code!=0:record_error('rust-batch','regular native tests',code=code,error='executor did not start' if code is None else None)
            except (OSError,ValueError,subprocess.SubprocessError) as error:
                record_error('rust-batch','regular native tests',error=error)
        groups={}
        for scope in heavy:
            declaration=native.get('ignored_units',{}).get(str(scope.units[0]))
            if not declaration or declaration.get('class')!='heavy':
                record_error('rust-heavy',str(scope.units[0]),error='native heavy declaration is unavailable')
                continue
            requirements=declaration.get('requires',[])
            checks=requirement_checks(requirements,env,native)
            checked={'schema':1,'unit':str(scope.units[0]),'requires':requirements,'checks':checks,
                     'ok':bool(checks) and all(check['ok'] for check in checks)}
            path=attempt/'prerequisites'/(hashlib.sha256(str(scope.units[0]).encode()).hexdigest()[:16]+'.json')
            write_record(path,checked)
            if not checked['ok']:
                record_error('rust-heavy',str(scope.units[0]),error='declared prerequisite is unavailable or unconfirmed; see '+str(path))
                continue
            groups.setdefault(tuple(sorted(requirements)),[]).append(scope)
        for index,group in enumerate(groups.values(),1):
            output=attempt/('rust-heavy-%04d'%index)
            try:
                expression=' | '.join(_rust_expression(scope,bindings,metadata,native.get('regular_inventory')) for scope in group)
                code=_rust_batch(repo, attempt, output, expression, env, native, group, ignored=True,
                                 doctest=doc and not batch_attempted)
                batch_attempted=True
                if code!=0:record_error('rust-heavy',output.name,code=code,error='executor did not start' if code is None else None)
            except (OSError,ValueError,subprocess.SubprocessError) as error:
                record_error('rust-heavy',output.name,error=error)
        if doc and not batch_attempted:
            reason='doctest-only resume has no eligible satisfied regular nextest scope, or other target obligations remain'
            write_record(attempt/'doctest-only-gap.json',{'schema':1,'scope':'rust-doctest:workspace',
                'status':'not_run','reason':reason})
            record_error('rust-doctest','workspace',error=reason)
        for side in functional.SIDES:
            scope = next((item for item in selected if item.key == 'functional:' + side), None)
            if scope is None:
                continue
            kind = 'functional-' + side
            try:
                if side == 'sql':
                    output = attempt / 'sql' / 'results.jsonl'
                    output.parent.mkdir()
                    materials = {'sql_results': str(output)}
                else:
                    output = attempt / 'system'
                    materials = {'system_invocation': str(output / 'system-invocation.json')}
                argv = functional_argv(native, chosen, side, output=output)
                code = invoke(attempt, repo, kind, side, scope.units, argv,
                              functional_spec(native, chosen, side), materials, side_env)
                if code != 0:
                    record_error(kind, side, code=code)
            except (OSError, ValueError, subprocess.SubprocessError) as error:
                record_error(kind, side, error=error)
        for item in chosen['stages']:
            if item is workspace or item['name']=='workspace nextest and doctests':continue
            mode=native_stage_mode(item)
            if str(UnitKey('stage',item['name'],mode)) not in selected_keys:continue
            try:run_stage(item)
            except (OSError,ValueError,subprocess.SubprocessError) as error:record_error('stage',item['name'],error=error)
    finally:
        close_attempt(repo, attempt, errors)
    return result_for_attempt(root, scope_values, target, attempt, errors)


def close_attempt(repo, attempt, errors):
    try:
        identity_snapshot.atomic_json(attempt / 'source-end.json', identity_snapshot.source_snapshot(repo))
    except (OSError, subprocess.SubprocessError) as error:
        errors.append({'kind': 'source-end', 'name': 'attempt source', 'error': str(error)})
    write_record(attempt / 'execution.json', {'schema': 1, 'errors': errors})


def result_for_attempt(root, scope_values, target, attempt, errors):
    result, path = compose_root(root, scope_values, target, current=attempt.name)
    write_record(attempt/'result.json',{'schema':1,'composition':str(path),'execution_errors':errors})
    return result, path, attempt
