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
"""Explain one manual run from native records. Never dispatch or reclassify."""
from collections import Counter, defaultdict
import hashlib
import json
from pathlib import Path
import re
import sys

from . import materials
from .model import UnitKey
from .record import write_record
from .report_inventory import fingerprint


def local_file(root, reference):
    """Resolve only a portable, owned reference, including after relocation."""
    path = Path(reference)
    if path.is_absolute() or '..' in path.parts:
        raise ValueError('nonlocal report reference')
    root = Path(root).resolve()
    target = (root / path).resolve()
    if root not in target.parents:
        raise ValueError('reference outside the run')
    return target


def load_report(root):
    return materials.read_json(local_file(root, 'coverage.json'))


def optional(root, ref, schema=1):
    try:
        return materials.read_json(local_file(root, ref), schema)
    except materials.MaterialError:
        return {}


def relative(root, path):
    path = Path(path)
    if path.is_absolute():
        path = path.relative_to(root)
    local_file(root, path)
    return str(path)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def attachments(root, case):
    """Resolve registered directories only. A snapshot is not a row diff."""
    oracle = case.get('oracle') or {}
    for ref in dict.fromkeys(case.get('artifacts', []) + oracle.get('artifacts', [])):
        try:
            name = relative(root, ref)
            path = local_file(root, name)
        except (ValueError, RuntimeError):
            yield dict(status='external' if Path(ref).is_absolute() and root not in Path(ref).parents
                       else 'outside')
            continue
        if not path.is_dir():
            yield dict(path=name, status='missing')
            continue
        files = []
        for file in ('expected.result', 'actual.result', 'diff.txt', 'case.json', 'failure.txt', 'case.sql'):
            try:
                if local_file(root, Path(name) / file).is_file():
                    files.append(file)
            except ValueError:
                continue
        kind = ('snapshot' if 'case.json' in files else 'difference' if
                {'expected.result', 'actual.result', 'diff.txt'} <= set(files) else 'partial')
        yield dict(path=name, files=files, status=kind)


def pick(value, *keys):
    return {key: value[key] for key in keys if key in value}


def sql_conditions(run, plan, selection, suite, case, obs, prepared, config_verified):
    """Compare stable member inputs. Whole-file hashes authenticate this run only."""
    if run.get('sql_evidence_version') != materials.SQL_EVIDENCE_VERSION:
        return dict(unknown='unversioned or unsupported SQL comparison evidence')
    if not materials.sql_regression_run(run):
        return dict(unknown='not a plain NovaRocks verification of suite members')
    if not config_verified:
        return dict(unknown='missing or changed effective SQL configuration')
    comparison = obs.detail['raw'].get('comparison') or {}
    required = (obs.detail.get('oracle') or {}).get('required')
    if not comparison.get('criteria_sha256') or not isinstance(required, list):
        return dict(unknown='missing stable SQL criteria')
    bindings = comparison.get('bindings')
    needs = comparison.get('requires')
    if not isinstance(needs, list) or not isinstance(bindings, dict):
        return dict(unknown='missing SQL binding information')
    for key in needs:
        if key not in ('spark', 'ready', 'trino', 'hms'):
            return dict(unknown='unsupported SQL binding')
        if not bindings.get(key):
            return dict(unknown='missing ' + key + ' binding')
    image = (case.get('reference') or {}).get('trino_image')
    if 'trino' in needs or image:
        ident = (image or {}).get('image_id')
        if not re.fullmatch(r'sha256:[0-9a-f]{64}', ident or '') or ident != bindings.get('trino'):
            return dict(unknown='unconfirmed Trino image ID')
    receipt = prepared.get(case['case']) if 'hms' in needs else None
    if 'hms' in needs and not receipt:
        return dict(unknown='unconfirmed HMS prepared input')
    topology = pick(run.get('topology', {}), 'cluster_mode', 'cluster_size')
    batch = pick(plan, 'fixture', 'storage', 'profile')
    datasets = {}
    if 'ready' in needs or str(batch.get('fixture')).startswith('dataset/'):
        datasets = selection.get('fixture', {}).get('datasets', {})
        keys = ('dataset_key', 'exact_warehouse', 'publication_identity')
        if (not bindings.get('ready') or not datasets
                or any(not all(d.get(k) for k in keys) for d in datasets.values())):
            return dict(unknown='unconfirmed READY publication')
        datasets = {name: pick(data, *keys) for name, data in datasets.items()}
    inputs = pick(suite, 'init_sha256', 'cleanup_sha256')
    inputs.update(pick(case, 'source_sha256', 'expected_sha256'))
    owners = suite.get('env_inputs_by_member', {}).get(case.get('case'), [])
    env = {item['name']: suite.get('env', {}).get(item['name']) for item in owners}
    complete = (obs.detail.get('inputs_observed') and suite.get('manifest_sha256')
                and len(topology) == 2 and len(batch) == 3 and comparison.get('effective_sha256')
                and inputs.get('source_sha256') and len(inputs) == 4
                and (not case.get('expected') or inputs['expected_sha256'])
                and run.get('verification') and suite.get('verify_enabled') is not None)
    return dict(definition=fingerprint(inputs), environment=fingerprint([env, bindings, receipt, datasets]),
                session=fingerprint([case.get('session'), run.get('corpus_session')]),
                execution=fingerprint([topology, batch, run.get('platform'), run.get('mode'),
                                       comparison.get('effective_sha256')]),
                verification=fingerprint([run.get('verification'), suite.get('verify_enabled'),
                                          suite.get('query_timeout_secs'), required, comparison['criteria_sha256']]),
                unknown=None if complete else 'missing SQL input or condition')


def sql_details(root, path, invocation=None, *, locate=True):
    """Also usable by an independent SQL reader without inventing a manual run."""
    rows, problems = materials.sql_records(path)
    run = rows[0] if rows and rows[0].get('kind') == 'run' else {}
    end = rows[-1] if rows and rows[-1].get('kind') == 'end' else {}
    observations, errors = materials.read_sql(path, invocation['attempt_id'] if invocation else path.stem,
                                             invocation=invocation, parsed=(rows, problems))
    config_verified = False
    if run.get('sql_evidence_version') == materials.SQL_EVIDENCE_VERSION:
        # The raw path can point at the machine that originally ran the tests.
        # The writer always stores this file next to the native result.
        try:
            config = local_file(root, path.relative_to(root).with_suffix('.effective-config.json'))
            config_verified = digest(config) == run.get('config', {}).get('sha256')
        except (OSError, ValueError):
            pass
    batches, inputs = [], {}
    for plan in run.get('selection', {}).get('batches', []):
        index = plan['index']
        records = [r for r in rows if r.get('batch') == index]
        closing = [r for r in records if r['kind'] == 'batch_end']
        selection = next((r for r in records if r['kind'] == 'selection'), {})
        prepared = {r['case']: r['sha256'] for r in records
                    if r['kind'] == 'prepared_input' and r.get('phase') == 'bound'}
        for suite in selection.get('suites', []):
            for case in suite['cases']:
                inputs[index, 'sql-case:' + suite['suite'] + '/' + case['case']] = plan, selection, suite, case, prepared
        issues = materials.sql_batch_errors({'selection': {'batches': [plan]}}, records)
        batches.append(dict(**pick(plan, 'index', 'profile', 'fixture', 'storage', 'members'),
                            selected=bool(selection), ended=len(closing) == 1,
                            unstarted=any(r['kind'] == 'batch_unstarted' for r in records),
                            preparation_failed=bool(not selection and len(closing) == 1 and closing[0].get('error')),
                            exit=closing[0].get('exit_code') if len(closing) == 1 else None,
                            cleanup=materials.sql_cleanup(records), complete=not issues))
    for obs in observations:
        raw = obs.detail.get('raw')
        if not isinstance(raw, dict):
            continue
        key = obs.detail.get('batch'), str(obs.unit)
        if key in inputs:
            plan, selection, suite, case, prepared = inputs[key]
            obs.detail['conditions'] = sql_conditions(run, plan, selection, suite, case, obs,
                                                       prepared, config_verified)
        if locate:
            obs.detail['attachments'] = list(attachments(root, raw))
    terminal = (end.get('completed') is True and end.get('exit_code') in (0, 1)
                and sum(r.get('kind') == 'end' for r in rows) == 1 and not problems
                and (not invocation or end['exit_code'] == invocation.get('exit', {}).get('code')))
    return observations, batches, terminal, errors


def requested(domain, row, request):
    scope = request['scope']
    if row.get('paused'):
        return False
    if domain == 'sql':
        if request.get('cargo_only'):
            return False
        if request.get('suites') and row['unit'].split(':', 1)[1].split('/')[0] not in request['suites']:
            return False
        if request.get('suites') or request.get('all_discovered'):
            return True
        if request.get('tier') not in (None, 'full') and request['tier'] not in row.get('groups', []):
            return False
    if domain == 'system' and (request.get('cargo_only') or request.get('skip_system')):
        return False
    if domain == 'rust' and request.get('skip_cargo_test'):
        return False
    if domain == 'stages':
        if row['category'] == 'selection':
            return not (request.get('cargo_only') or request.get('skip_system'))
        if row['category'] in ('preparation', 'diagnostic'):
            return bool(request.get('skip_cargo_test'))
    return row.get('default', False) or (scope == 'full' and row.get('explicit', False))


def inventory(root, request):
    domains, members, versions = {}, {}, {}
    declarations = optional(root, 'declarations.json')
    ignored = {r['unit']: r for r in declarations.get('coverage', [])}
    for domain in ('sql', 'system', 'stages', 'rust'):
        native = optional(root, f'inventory/{domain}.json')
        domains[domain] = {'status': native.get('status', 'unknown')}
        versions.update(native.get('files', {}))
        domains[domain].update(pick(native, 'programs', 'build'))
        for row in native.get('members', []):
            if row.get('ignored'):
                rule = ignored.get(row['unit'], {})
                row['class'] = rule.get('class', 'unresolved')
                if rule.get('mode') == 'loom':
                    row.update(unit=row['unit'] + '#loom', explicit=True)
            unit = row.pop('unit')
            if unit in members:
                raise ValueError('duplicate native member')
            group = 'doctest' if unit == 'rust-doctest:workspace' else domain
            members[unit] = dict(row, domain=group, required=requested(domain, dict(row, unit=unit), request),
                                 selected=False, observations=[])
    domains['doctest'] = {'status': domains['rust']['status']}
    if domains['stages']['status'] == 'listed':
        members['stage:native declarations'] = dict(domain='stages', category='declaration',
            selected=False, required=not request.get('skip_cargo_test'), observations=[])
    return domains, members, versions


def rust_conditions(row, domain, versions):
    program = domain.get('programs', {}).get(row.get('program'), {})
    inputs = {name: versions.get(name) for name in program.get('inputs', [])}
    files = {name: versions.get(name) for name in program.get('definitions', [])}
    definition = fingerprint(files) if files and all(files.values()) else None
    known = (program.get('definition_known') and definition and all(inputs.values())
             and program.get('input_state') in ('empty', 'files') and domain.get('build'))
    return dict(definition=definition, inputs=fingerprint(inputs), build=fingerprint(domain.get('build')),
                package=program.get('package'), unknown=None if known else 'unconfirmed Rust definition or inputs')


def system_conditions(row, versions, obs, invocation):
    evidence = obs.detail.get('evidence') or {}
    files = {name: versions.get(name) for name in row.get('inputs', [])}
    config = evidence.get('effective_launch_config', {}).get('history_sha256')
    inputs = obs.detail.get('inputs')
    requirements = row.get('requirements')
    known = (requirements and requirements == fingerprint(invocation.get('declaration'))
             and files and all(files.values()) and re.fullmatch('[0-9a-f]{64}', config or '')
             and 'env' in invocation and materials.platform_recorded(invocation.get('platform'))
             and isinstance(inputs, dict) and evidence.get('role_template_sha256')
             and row.get('launch_profile') == evidence.get('launch_profile'))
    return dict(definition=fingerprint(files), requirements=requirements, execution=config,
                references=fingerprint(inputs),
                template=evidence.get('role_template_sha256'),
                environment=fingerprint([invocation.get('env'), invocation.get('platform')]),
                unknown=None if known else 'unconfirmed System inputs or launch')


def system_assertion_only(sources):
    return bool(sources) and set(sources) == {'assertion'}


def failure_locations(failure):
    """Expose statement locations, never the native error text or actual rows."""
    if 'primary_failure' in failure:
        yield from failure_locations(failure['primary_failure'])
    else:
        yield pick(failure, 'class', 'error_code', 'statement_index', 'source', 'cleanup')
    for additional in failure.get('additional_failures', []):
        yield from failure_locations(additional)


def fact(obs, call, decision):
    raw = obs.detail.get('raw')
    failure = obs.failure or {}
    primary = failure.get('primary_failure', failure)
    reason = obs.detail.get('reason')
    setup = reason in ('load_failed', 'suite_init_failed') or primary.get('class') == 'load'
    sources = obs.detail.get('failure_sources', [])
    actual_failure = (obs.result == 'fail' and obs.terminated and not setup and not primary.get('cleanup')
                      and obs.unit.kind == 'rust-test')
    if obs.unit.kind == 'sql-case':
        actual_failure = obs.result == 'fail' and 'assertion' in sources
    if obs.unit.kind == 'system-scenario':
        actual_failure = 'assertion' in sources
    result = dict(invocation_id=call['invocation_id'], result=obs.result,
                  record_complete=obs.record_complete, terminated=obs.terminated,
                  cleanup=obs.cleanup, applicability=obs.applicability, native_failure=actual_failure,
                  **pick(obs.detail, 'batch', 'attachments', 'conditions', 'raw_result',
                         'failure_sources', 'sql_evidence_version'))
    if obs.unit.kind == 'system-scenario':
        result['process_cleanup'] = obs.detail.get('process_cleanup')
        result['failures'] = [pick(f, 'source', 'phase') for f in obs.detail.get('failures', [])
                              if isinstance(f, dict)]
    if setup:
        result['preparation'] = 'suite_init' if reason == 'suite_init_failed' else 'load'
    elif 'preparation' in sources:
        result['preparation'] = 'preparation'
    if primary and obs.unit.kind == 'sql-case':
        result['failure'], *additional = failure_locations(failure)
        if additional:
            result['additional_failures'] = additional
        if primary.get('class') == 'mismatch' and not any(
                a['status'] in ('external', 'difference', 'partial', 'outside', 'missing')
                for a in result.get('attachments', [])):
            result.setdefault('attachments', []).append({'status': 'missing'})
    elif primary:
        result['failure'] = pick(primary, 'class', 'error_code', 'statement_index')
    if isinstance(raw, dict) and 'lifecycle_id' in raw:
        result['lifecycle'] = raw['lifecycle_id']
    if decision:
        result['decision'] = pick(decision, 'status', 'raw_status', 'native_failure')
        disposition = decision.get('disposition')
        if disposition:
            result['decision']['disposition'] = pick(disposition, 'id', 'issue', 'review_by', 'expires')
    return result


def reference(root, call, key, path, required=True):
    if not path:
        if required:
            call['issues'].append('missing ' + key)
        return None
    ref = relative(root, path)
    target = local_file(root, ref)
    if not target.is_file():
        if required:
            call['issues'].append('missing ' + key)
        return None
    call['refs'][key] = ref
    if required:
        call['digests'][ref] = digest(target)
    return target


def rust_batch(root, call, inv):
    embedded = inv['name'] == 'embedded Loom'
    directory = 'rust-loom' if embedded else 'rust'
    path = local_file(root, directory + '/execution-index.json')
    if relative(root, inv['materials']['execution_index']) != directory + '/execution-index.json':
        raise ValueError('unexpected index')
    reference(root, call, 'index', path)
    index = materials.read_json(path, 2)
    inputs = local_file(root, 'rust/inputs')
    for key in ('inputs', 'test_bindings', 'selection', 'tool_config', 'junit', 'rust_cleanup', 'doctest_cleanup'):
        if key == 'doctest_cleanup' and embedded:
            continue
        item = index['materials'].get(key, {})
        if not item.get('path'):
            call['issues'].append('missing ' + key)
            continue
        target = path.parent / item['path']
        if key == 'inputs':
            if target.resolve() != inputs:
                raise ValueError('different preparation')
        else:
            reference(root, call, key, target.resolve())
    origin = reference(root, call, 'preparation', inputs / 'preparation.json')
    reference(root, call, 'prepared', inputs / 'prepared.json')
    model = None
    if embedded:
        if Path(index['preparation']['inputs']).resolve() != inputs:
            raise ValueError('different model preparation')
        model = dict(members=inv['units'], prepared=str(inputs),
                     preparation_id=materials.read_json(origin)['preparation_id'])
    observations, errors = materials.read_rust_batch(path.parent, call['exit'], run_id=inv['run_id'], embedded=model)
    call['complete'] &= index.get('complete') is True and index.get('exit_code') == call['exit']
    return observations, errors


def read_call(root, path, call, inv, report):
    identifier = call['invocation_id']
    if (inv['run_id'] != report['run_id'] or inv['attempt_id'] != report['attempt_id']
            or inv['invocation_id'] != identifier):
        raise ValueError('invocation identity mismatch')
    name = inv['name']
    kind = inv['kind']
    rust = kind == 'stage' and name in ('workspace nextest and doctests', 'embedded Loom')
    code = inv.get('exit', {}).get('code')
    call.update(pick(inv, 'seq', 'kind', 'name', 'started_at', 'ended_at'), exit=code,
                complete=type(code) is int and bool(inv.get('ended_at')))
    reference(root, call, 'invocation', path)
    refs = inv.get('materials', {})
    decisions, collection = {}, None
    members = report['members']
    if kind in ('system-scenario', 'sql-suite'):
        call['selection'] = inv['units']
        if any(unit not in members for unit in inv['units']):
            domain = 'sql' if kind == 'sql-suite' else 'system'
            if report['domains'][domain]['status'] == 'listed':
                call['issues'].append('invocation outside inventory')
    for unit in inv.get('units', []):
        if unit in members:
            members[unit]['selected'] = True
    if kind == 'sql-suite':
        # Archive names are invocation-scoped even if the suite is requested twice.
        archive = local_file(root, 'sql/by-invocation/' + identifier)
        classification = archive / 'classification.json'
        collection = archive / 'collection.json'
        reference(root, call, 'log', archive / 'run.log', False)
        if inv.get('exit', {}).get('signal_inferred'):
            call['signal_inferred'] = inv['exit']['signal_inferred']
            for unit in inv['units']:
                if unit in members:
                    members[unit]['interrupted'] = True
        target = refs.get('sql_results')
        if target and not Path(target).is_absolute():
            target = path.parent / target
        output = reference(root, call, 'sql', target)
        if not output:
            call['complete'] = False
            return
        observations, batches, ended, errors = sql_details(root, output, inv)
        config = output.with_suffix('.effective-config.json')
        if config.is_file():
            reference(root, call, 'sql_config', config)
        call['complete'] &= ended
        call['batches'] = batches
        for batch in batches:
            for unit in batch['members']:
                if unit not in members:
                    continue
                if batch['unstarted']:
                    members[unit]['start_blocked'] = True
                if batch['preparation_failed']:
                    members[unit]['batch_preparation_failed'] = True
        if sorted(u for b in batches for u in b['members']) != sorted(inv['units']):
            call['issues'].append('selection conflict')
        if reference(root, call, 'classification', classification, False):
            original = materials.read_json(classification)
            decisions = {item['unit']: item for item in original['rows']}
            call['classification'] = original['status']
    elif rust:
        observations, errors = rust_batch(root, call, inv)
        collection = root / ('rust-loom.json' if name == 'embedded Loom' else 'collection/rust.json')
    else:
        if kind == 'system-scenario':
            collection = root / 'collection/system' / (name.replace('/', '-') + '.json')
            call['wrapper_exit'] = inv.get('wrapper_exit')
            for key in ('evidence', 'effective_launch_config', 'teardown', 'system_invocation',
                        'process_exit', 'process_cleanup', 'input_bindings'):
                reference(root, call, key, refs.get(key))
            for i, ref in enumerate(refs.get('monitors', [])):
                reference(root, call, f'monitor-{i}', ref)
        elif refs.get('toolchain'):
            reference(root, call, 'toolchain', refs['toolchain'])
            reference(root, call, 'result', root / 'models' / name / 'result.json')
        observations, errors = materials.read_invocation(path, inv['attempt_id'], run_id=inv['run_id'])
    if errors:
        call['issues'].append('incomplete or inconsistent native evidence')
    if 'log' not in call['refs'] and kind != 'sql-suite':
        reference(root, call, 'log', inv.get('log'), False)
    if collection and reference(root, call, 'collection', collection, False):
        original = materials.read_json(collection)
        call.update(pick(original, 'safe_to_continue', 'all_failures_quarantined'))
        for unit, disposition in original.get('quarantine', {}).items():
            decisions[unit] = dict(status='QUARANTINED', disposition=disposition)
    for obs in observations:
        unit = str(obs.unit)
        if unit not in members:
            domain = {'sql-case': 'sql', 'system-scenario': 'system', 'stage': 'stages'}.get(obs.unit.kind, 'rust')
            members[unit] = dict(domain=domain, required=unit == 'stage:native declarations',
                                 undeclared=True, observations=[])
        row = members[unit]
        row['selected'] = True
        item = fact(obs, call, decisions.get(unit))
        if obs.unit.kind == 'rust-test':
            item['conditions'] = rust_conditions(row, report['domains']['rust'], report['files'])
        if obs.unit.kind == 'system-scenario':
            for i, monitor in enumerate(obs.detail.get('monitor_refs', [])):
                reference(root, call, f'process-monitor-{i}', monitor)
            item['conditions'] = system_conditions(row, report['files'], obs, inv)
            if (obs.detail.get('evidence') or {}).get('outcome') != ('passed' if code == 0 else 'failed'):
                call['issues'].append('inconsistent System result')
        row['observations'].append(item)


INPUT_LABELS = {'HMS', 'Spark', 'Trino', 'READY', 'role input', 'selection', 'configuration',
                'exclusive fixture', 'shared fixture', 'env_inputs', 'binding', 'catalog credentials'}


def sql_preparation(root, report):
    """A refusal before invocation start has no case result or cleanup outcome."""
    calls = report['calls']
    members = report['members']
    failures = report['sql_input_failures'] = []
    directory = local_file(root, 'sql/input-issues')
    for path in sorted(directory.glob('*.json')):
        try:
            ref = relative(root, path)
            data = materials.read_json(path)
            suite = data['suite']
            if not re.fullmatch(r'[a-zA-Z0-9_.+-]+', suite):
                raise ValueError('invalid suite')
            prefix = 'sql-case:' + suite + '/'
            candidates = {key: call for key, call in calls.items()
                          if call.get('kind') == 'sql-suite' and call.get('name') == suite}
            key = data.get('invocation_id')
            if key is None and len(candidates) == 1:
                key = next(iter(candidates))
            if key is not None and key not in candidates:
                raise ValueError('foreign invocation')
            failure = dict(suite=suite, ref=ref, issues=[])
            if data.get('log'):
                failure['log'] = relative(root, data['log'])
            if key:
                failure['invocation_id'] = key
            for issue in data['issues']:
                unit, category = issue.get('unit'), issue['category']
                if category not in ('authorization', 'missing_input', 'target_mismatch', 'service', 'preparation'):
                    raise ValueError('invalid SQL input category')
                if unit and (not unit.startswith(prefix) or
                             (key and unit not in candidates[key]['selection'])):
                    raise ValueError('foreign member')
                item = dict(category=category, unit=unit)
                if issue.get('input') in INPUT_LABELS:
                    item['input'] = issue['input']
                failure['issues'].append(item)
            failures.append(failure)
            for unit, row in members.items():
                if row['required'] and unit.startswith(prefix) and (not key or unit in candidates[key]['selection']):
                    row['start_blocked'] = True
            for item in failure['issues']:
                if item['unit'] in members:
                    members[item['unit']].setdefault('input_issues', []).append(item)
        except (OSError, KeyError, ValueError, TypeError, AttributeError):
            report['issues'].append('invalid SQL input issue record')
    # An entry-point rejection can precede the native issue writer and the
    # invocation. The stop position identifies the suite, never its culprit.
    outcome = report['outcome']
    stopped = outcome.get('member')
    if (outcome.get('last_step') == 'sql-preparation' and stopped
            and not any(f['suite'] == stopped for f in failures)):
        failures.append(dict(suite=stopped, issues=[]))
        for unit, row in members.items():
            if row['required'] and unit.startswith('sql-case:' + stopped + '/'):
                row['start_blocked'] = True


def system_preparation(root, report):
    failures = report['system_input_failures'] = []
    path = local_file(root, 'system/input-issues.json')
    if not path.is_file():
        return
    issue = materials.read_json(path)['issue']
    unit, label = issue['unit'], issue['input']
    row = report['members'].get(unit)
    if not row or row['domain'] != 'system':
        report['issues'].append('unbound System preflight issue')
        return
    # Never copy diagnostics or environment values to the published report.
    if not re.fullmatch(r'[A-Za-z0-9_. -]+', label):
        label = 'unconfirmed input'
    failure = dict(category='preparation', unit=unit, input=label)
    if issue.get('reason') in ('missing local image', 'cannot inspect local image'):
        failure['reason'] = issue['reason']
    failures.append(failure)
    row['input_issues'] = [failure]


def summarize(report):
    counts = defaultdict(Counter)
    faults = defaultdict(list)
    setup = set()
    calls = report['calls']
    faults[None].extend(report['system_input_failures'])
    for failure in report['sql_input_failures']:
        faults[failure.get('invocation_id')].extend(failure['issues'] or [dict(category='preparation')])
    for key, call in calls.items():
        for batch in call.get('batches', []):
            if batch['preparation_failed']:
                setup.add((key, batch['index']))
                faults[key].append(dict(category='preparation', batch=batch['index']))
    for unit, row in report['members'].items():
        count = counts[row['domain']]
        observations = row['observations']
        sql = row['domain'] == 'sql'
        service = any(item['category'] == 'service' for item in row.get('input_issues', []))
        completed, failed, started, unsettled = False, False, False, False
        for obs in observations:
            key = obs['invocation_id']
            call = calls[key]
            batch = next((b for b in call.get('batches', []) if b['index'] == obs.get('batch')), {})
            valid = (obs['terminated'] and obs['record_complete'] and obs['cleanup'] == 'ok'
                     and obs['applicability'] == 'canonical' and obs['result'] in ('pass', 'fail'))
            sources = obs.get('failure_sources', [])
            service |= 'service' in sources
            if sql and obs['result'] == 'fail':
                valid &= sources == ['assertion']
            if row['domain'] == 'system' and obs['result'] == 'fail':
                valid &= system_assertion_only(sources)
            obs['covered'] = (valid and call['complete'] and not call['issues']
                              and batch.get('complete', row['domain'] != 'sql'))
            completed |= obs['covered']
            failed |= obs['native_failure']
            started |= obs['terminated'] or obs['result'] == 'cancelled'
            unsettled |= obs['cleanup'] != 'ok' and not row.get('start_blocked')
            if 'preparation' in obs:
                group = (key, obs.get('batch'), obs.get('lifecycle'), unit.split('/')[0]
                         if obs['preparation'] == 'suite_init' else unit)
                if group not in setup:
                    setup.add(group)
                    faults[key].append(dict(category=obs['preparation'], unit=group[-1]))
            if sql:
                for item in [obs.get('failure', {})] + obs.get('additional_failures', []):
                    if item.get('source') in ('service', 'assertion'):
                        faults[key].append(dict(category=item['source'], unit=unit, failure=item,
                                                **pick(obs, 'batch')))
                if obs['cleanup'] != 'ok' and not row.get('start_blocked'):
                    faults[key].append(dict(category='cleanup', unit=unit, **pick(obs, 'batch')))
                if obs['result'] == 'cancelled':
                    faults[key].append(dict(category='cancelled', unit=unit, **pick(obs, 'batch')))
            elif row['domain'] == 'system':
                for source in dict.fromkeys(sources):
                    if source != 'preparation':
                        faults[key].append(dict(category=source, unit=unit))
                if obs['cleanup'] != 'ok' and 'cleanup' not in sources:
                    faults[key].append(dict(category='cleanup', unit=unit))
                if obs['result'] == 'cancelled':
                    faults[key].append(dict(category='cancelled', unit=unit))
            elif 'preparation' not in obs and (obs['result'] in ('cancelled', 'fail') or obs['cleanup'] != 'ok'):
                category = ('execution' if obs['native_failure'] else 'cleanup' if obs['cleanup'] != 'ok'
                            else 'cancelled' if obs['result'] == 'cancelled' else 'stage')
                faults[key].append(dict(category=category, unit=unit, **pick(obs, 'batch', 'failure')))
        row['conflict'] = {'fail', 'pass'} <= {o['result'] for o in observations if o['terminated']}
        if row['conflict']:
            report['issues'].append('conflicting results for ' + unit)
        if row.get('explicit') and not row.get('paused'):
            count['increment'] += 1
        if row.get('paused'):
            state = 'paused'
        elif not row['required']:
            state = 'unlisted' if row.get('undeclared') else 'outside'
        else:
            count.update(required=1, started=int(started), failed=int(failed), completed=int(completed),
                         unstarted=int(not started), cleanup_pending=int(unsettled), gaps=int(not completed))
            if row['domain'] in ('system', 'sql'):
                count.update(raw_failures=int(any(o['result'] == 'fail' for o in observations)),
                             service_failures=int(service))
            if completed:
                state = 'covered'
            elif (row.get('explicit') and row['domain'] in ('sql', 'system')
                  and report['request']['scope'] == 'full'
                  and not report['request'].get('connected', {}).get(row['domain'])):
                state = 'unconnected'
            elif service:
                state = 'service'
            elif row.get('input_issues'):
                state = row['input_issues'][0]['category']
            elif row.get('start_blocked'):
                state = 'not_started'
            elif (row.get('batch_preparation_failed') or any(o.get('preparation') for o in observations)):
                state = 'preparation'
            elif row.get('probe_failed'):
                state = 'missing_input'
            elif row.get('interrupted') or any(o['result'] == 'cancelled' for o in observations):
                state = 'cancelled'
            elif row['domain'] in ('sql', 'system') and unsettled:
                state = 'cleanup_unresolved'
            elif not row['selected']:
                state = 'undispatched'
            else:
                state = 'insufficient'
        row['state'] = state
        count[state] += 1
    for name, data in report['domains'].items():
        count = counts[name]
        data['counts'] = dict(count)
        for key in ('required', 'started', 'failed', 'completed', 'unstarted', 'cleanup_pending',
                    'outside', 'paused', 'gaps', 'increment'):
            data['counts'][key] = count[key] if data['status'] == 'listed' else None
    runtime_failed = report['outcome'].get('first_error') == 'runtime-preparation'
    report['preparation_failures'] = len(setup) + len(report['sql_input_failures']) + len(report['system_input_failures']) + int(runtime_failed)
    report['first_faults'] = []
    report['first_blocker'] = None
    earliest_end = None
    for key, call in sorted(calls.items(), key=lambda pair: pair[1].get('started_at', '')):
        if not (call.get('exit') or call['issues'] or faults[key] or not call['complete']
                or call.get('safe_to_continue') is False or call.get('classification') in ('FAIL', 'UNEXPECTED_PASS')):
            continue
        if not faults[key]:
            faults[key].append(dict(category='invocation'))
        if not earliest_end or call.get('started_at', '') <= earliest_end:
            first = faults[key]
            if call.get('kind') == 'sql-suite':
                batch = min((f.get('batch') or 0 for f in first), default=0)
                first = [f for f in first if (f.get('batch') or 0) == batch]
            report['first_faults'].extend(dict(f, invocation_id=key) for f in first)
            if call.get('ended_at'):
                earliest_end = min(earliest_end or call['ended_at'], call['ended_at'])
        if not report['first_blocker'] and not (call.get('all_failures_quarantined') or
                (call.get('classification') in ('PASS', 'KNOWN_FAIL') and call.get('safe_to_continue'))):
            report['first_blocker'] = key
    outcome = report['outcome']
    if not report['first_faults']:
        report['first_faults'] = faults[None]
    if not report['first_blocker'] and outcome.get('status'):
        report['first_blocker'] = outcome.get('stop')
    if not report['first_faults'] and outcome.get('status'):
        report['first_faults'] = [dict(category=outcome.get('first_error') or outcome.get('stop'))]
    if outcome.get('status') == 0 and (any(d['counts']['gaps'] for d in report['domains'].values())
                                       or report['first_blocker']):
        report['issues'].append('original success with evidence gaps')


def build(root):
    root = Path(root).resolve()
    request = materials.read_json(local_file(root, 'request.json'))
    outcome = materials.read_json(local_file(root, 'outcome.json'))
    domains, members, versions = inventory(root, request)
    sources = [pick(optional(root, f'source-{side}.json', 2).get('source', {}), 'commit', 'dirty')
               for side in ('start', 'end')]
    prep = optional(root, 'inventory/preparation.json')
    stable = (sources[0] == sources[1] and sources[0].get('dirty') is False
              and sources[0].get('commit') == prep.get('commit') and prep.get('dirty') is False)
    if not stable:
        versions = dict.fromkeys(versions)
    calls = {}
    report = dict(schema=1, run_id=root.name, attempt_id=root.name, request=request, outcome=outcome,
                  source_start=sources[0], source_end=sources[1], domains=domains, members=members,
                  calls=calls, files=versions, preparation=prep, issues=[])
    report['inventory_digests'] = {}
    for name in ('preparation', 'rust', 'stages', 'system', 'sql'):
        ref = 'inventory/' + name + '.json'
        path = local_file(root, ref)
        if path.is_file():
            report['inventory_digests'][ref] = digest(path)
    if outcome.get('report_issue'):
        report['issues'].append(outcome['report_issue'])
    dispatch = optional(root, 'sql/dispatch.json')
    if dispatch:
        report['sql_dispatch'] = dict(ref='sql/dispatch.json', suites=dispatch['suites'],
                                      calls=[pick(item, 'suite', 'invocation_id') for item in dispatch['calls']])
    selection = local_file(root, 'sql/selected.txt')
    if selection.is_file():
        suites = selection.read_text().splitlines()
        report['selected_suites'] = suites
        selected = set(suites)
        for unit, row in members.items():
            if row['domain'] == 'sql':
                row['suite_selected'] = UnitKey.parse(unit).id.split('/')[0] in selected
    for item in optional(root, 'selection.json').get('units', []):
        unit = str(UnitKey.parse(item))
        if unit in members:
            members[unit]['selected'] = True
    for unit, row in members.items():
        if row.get('category') == 'model':
            path = 'models/' + UnitKey.parse(unit).id + '/toolchain.json'
            if local_file(root, path).is_file():
                raw = json.loads(local_file(root, path).read_text())
                row.update(probe=path, probe_failed=raw.get('exit') != 0)
    directory = local_file(root, 'invocations')
    identifiers = {p.name.removesuffix('.json').removesuffix('.started') for p in directory.glob('*.json')}
    for identifier in sorted(identifiers):
        call = calls[identifier] = dict(invocation_id=identifier, complete=False, issues=[], refs={}, digests={})
        try:
            path = local_file(root, f'invocations/{identifier}.json')
            if not path.exists():
                path = local_file(root, f'invocations/{identifier}.started.json')
            read_call(root, path, call, materials.read_json(path, 2), report)
        except (ValueError, OSError, KeyError, TypeError, AttributeError) as error:
            call['complete'] = False
            conflict = 'another verification invocation' in str(error)
            if conflict:
                ref = call['refs'].pop('sql', None)
                call['digests'].pop(ref, None)
            call['issues'].append('ownership conflict' if conflict else 'invalid native record')
    # Unknown differs from a successfully enumerated empty registry.
    for domain, data in domains.items():
        if data['status'] != 'listed':
            data['reason'] = ('enumeration failed' if data['status'] == 'failed' else
                              'preparation failed' if prep.get('status') == 'failed' else
                              'declarations not reached or not retained')
    if any(call.get('name') == 'native declarations' and call.get('exit') == 0
           for call in calls.values()) and any(d['status'] != 'listed' for d in domains.values()):
        report['issues'].append('declarations passed but inventory is incomplete')
    sql_preparation(root, report)
    system_preparation(root, report)
    summarize(report)
    return report


def summary(report):
    lines = ['## Coverage', '', '[Member details and original evidence](coverage.json)', '',
             'Stop: ' + report['outcome']['stop'] + ' ' + (report['outcome'].get('member') or ''),
             'First blocker: ' + str(report['first_blocker'] or 'none')]
    for fault in report['first_faults'][:5]:
        key = fault.get('invocation_id')
        call = report['calls'].get(key, {})
        refs = call.get('refs', {})
        path = refs.get('sql') or refs.get('junit') or refs.get('log') or refs.get('invocation')
        link = f'[{key}](<{path}>)' if path else ''
        failure = fault.get('failure', {})
        statement = failure.get('statement_index')
        location = f' statement {statement}' if statement is not None else ''
        code = failure.get('error_code') or ''
        lines.append(f"- First fault: {fault['category']} {fault.get('unit') or ''}{location} {code} {link}")
    lines += ['', '| Domain | Required | Started | Failed | Complete | Gaps | Not started | Cleanup pending | Outside | Paused | Full increment |',
              '|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|']
    for name, domain in report['domains'].items():
        counts = domain['counts']
        lines.append('| ' + name + ' | ' + ' | '.join(str(counts[k]) if counts[k] is not None else 'unknown'
            for k in ('required', 'started', 'failed', 'completed', 'gaps', 'unstarted',
                      'cleanup_pending', 'outside', 'paused', 'increment')) + ' |')
    lines += ['', f"Preparation failures: {report['preparation_failures']}"]
    system = report['domains']['system']['counts']
    if 'raw_failures' in system:
        lines.append(f"System raw failures: {system['raw_failures']}, assertion failures: {system['failed']}, "
                     f"service faults: {system['service_failures']}")
    for item in report['system_input_failures']:
        lines.append(f"- System preparation: {item['unit']} ({item['input']})")
    sql = report['domains']['sql']['counts']
    if 'raw_failures' in sql:
        lines.append(f"SQL raw failures: {sql['raw_failures']}, assertion failures: {sql['failed']}, "
                     f"service faults: {sql['service_failures']}")
    for item in report['sql_input_failures']:
        reasons = sorted({issue['category'] for issue in item['issues']})
        ref = item.get('log') or item.get('ref')
        label = f"[{item['suite']}](<{ref}>)" if ref else item['suite']
        lines.append(f"- SQL preparation: {label} " + (', '.join(reasons) or 'cause unconfirmed'))
    for name, domain in report['domains'].items():
        if domain.get('reason'):
            lines.append(f"- {name}: {domain['reason']}")
    for key, call in report['calls'].items():
        if call['issues']:
            lines.append(f"- {key}: " + ', '.join(call['issues']))
    lines.extend('- ' + issue for issue in report['issues'])
    examples = defaultdict(list)
    for unit, row in report['members'].items():
        if row['required'] and row['state'] != 'covered':
            samples = examples[row['domain'], row['state']]
            if len(samples) < 2:
                samples.append(unit)
    for (domain, state), units in examples.items():
        lines.append(f"- {domain} ({state}): " + ', '.join(units))
    return '\n'.join(lines) + '\n'


def main(root):
    report = build(root)
    write_record(Path(root) / 'coverage.json', report)
    for issue in report['issues']:
        print('Coverage warning: ' + issue, file=sys.stderr)
    print(summary(report))


if __name__ == '__main__':
    main(sys.argv[1])
