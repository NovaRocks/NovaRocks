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


def sql_conditions(run, plan, selection, suite, case, obs):
    """Use the executed member, never the suite digest or run-wide mixed profile."""
    topology = pick(run.get('topology', {}), 'cluster_mode', 'cluster_size')
    batch = pick(plan, 'fixture', 'storage', 'profile')
    fixture = pick(selection.get('fixture', {}), 'datasets', 'env_file_sha256', 'ready_schema')
    policy = [pick(item, 'step', 'kind', 'policy')
              for item in (obs.detail.get('oracle') or {}).get('executed', [])]
    inputs = pick(suite, 'init_sha256', 'cleanup_sha256', 'manifest_sha256')
    inputs.update(pick(case, 'source_sha256', 'expected_sha256'))
    owners = suite.get('env_inputs_by_member', {}).get(case.get('case'), [])
    env = {item['name']: suite.get('env', {}).get(item['name']) for item in owners}
    complete = (obs.detail.get('inputs_observed') and len(topology) == 2 and len(batch) == 3
                and inputs.get('source_sha256') and len(inputs) == 5
                and (not case.get('expected') or inputs['expected_sha256'])
                and (not str(batch['fixture']).startswith('dataset/') or fixture.get('datasets'))
                and run.get('verification') and suite.get('verify_enabled') is not None)
    return dict(definition=fingerprint(inputs), environment=fingerprint([env, fixture]),
                session=fingerprint([case.get('session'), run.get('corpus_session')]),
                execution=fingerprint([topology, batch, run.get('platform'), run.get('mode'),
                                       run.get('config', {}).get('sha256')]),
                verification=fingerprint([run.get('verification'), suite.get('verify_enabled'),
                                          suite.get('query_timeout_secs'), policy]),
                unknown=None if complete else 'missing SQL input or condition')


def sql_details(root, path, invocation=None, *, locate=True):
    """Also usable by an independent SQL reader without inventing a manual run."""
    rows, problems = materials.sql_records(path)
    run = rows[0] if rows and rows[0].get('kind') == 'run' else {}
    end = rows[-1] if rows and rows[-1].get('kind') == 'end' else {}
    observations, errors = materials.read_sql(path, invocation['attempt_id'] if invocation else path.stem,
                                             invocation=invocation, parsed=(rows, problems))
    batches, inputs = [], {}
    for plan in run.get('selection', {}).get('batches', []):
        index = plan['index']
        records = [r for r in rows if r.get('batch') == index]
        closing = [r for r in records if r['kind'] == 'batch_end']
        selection = next((r for r in records if r['kind'] == 'selection'), {})
        for suite in selection.get('suites', []):
            for case in suite['cases']:
                inputs[index, 'sql-case:' + suite['suite'] + '/' + case['case']] = plan, selection, suite, case
        issues = materials.sql_batch_errors({'selection': {'batches': [plan]}}, records)
        batches.append(dict(**pick(plan, 'index', 'profile', 'fixture', 'storage', 'members'),
                            selected=bool(selection), ended=len(closing) == 1,
                            exit=closing[0].get('exit_code') if len(closing) == 1 else None,
                            cleanup=materials.sql_cleanup(records), complete=not issues))
    for obs in observations:
        raw = obs.detail.get('raw')
        if not isinstance(raw, dict):
            continue
        key = obs.detail.get('batch'), str(obs.unit)
        if key in inputs:
            obs.detail['conditions'] = sql_conditions(run, *inputs[key], obs)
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
    config = evidence.get('effective_launch_config_semantics_sha256')
    known = (files and all(files.values()) and config and 'env' in invocation
             and row.get('launch_profile') == evidence.get('launch_profile'))
    return dict(definition=fingerprint(files), execution=config,
                environment=fingerprint([invocation.get('env'), invocation.get('platform'),
                                         evidence.get('role_template_sha256')]),
                unknown=None if known else 'unconfirmed System inputs or launch')


def fact(obs, call, decision):
    raw = obs.detail.get('raw')
    failure = obs.failure or {}
    primary = failure.get('primary_failure', failure)
    reason = obs.detail.get('reason')
    setup = reason in ('load_failed', 'suite_init_failed') or primary.get('class') == 'load'
    actual_failure = (obs.result == 'fail' and obs.terminated and not setup and not primary.get('cleanup')
                      and obs.unit.kind in ('rust-test', 'sql-case', 'system-scenario'))
    if obs.unit.kind == 'system-scenario':
        actual_failure &= (obs.detail.get('evidence') or {}).get('outcome') == 'failed'
    result = dict(invocation_id=call['invocation_id'], result=obs.result,
                  record_complete=obs.record_complete, terminated=obs.terminated,
                  cleanup=obs.cleanup, applicability=obs.applicability, native_failure=actual_failure,
                  **pick(obs.detail, 'batch', 'attachments', 'conditions', 'raw_result'))
    if setup:
        result['preparation'] = 'suite_init' if reason == 'suite_init_failed' else 'load'
    if primary:
        result['failure'] = pick(primary, 'class', 'error_code', 'statement_index')
        if primary.get('class') == 'mismatch' and not any(
                a['status'] in ('external', 'difference', 'partial', 'outside', 'missing')
                for a in result.get('attachments', [])):
            result.setdefault('attachments', []).append({'status': 'missing'})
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
        target = refs.get('sql_results')
        if target and not Path(target).is_absolute():
            target = path.parent / target
        output = reference(root, call, 'sql', target)
        if not output:
            call['complete'] = False
            return
        observations, batches, ended, errors = sql_details(root, output, inv)
        call['complete'] &= ended
        call['batches'] = batches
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
            for key in ('evidence', 'effective_launch_config', 'teardown'):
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
            item['conditions'] = system_conditions(row, report['files'], obs, inv)
            if (obs.detail.get('evidence') or {}).get('outcome') != ('passed' if code == 0 else 'failed'):
                call['issues'].append('inconsistent System result')
        row['observations'].append(item)


def summarize(report):
    counts = defaultdict(Counter)
    faults = defaultdict(list)
    setup = set()
    calls = report['calls']
    for unit, row in report['members'].items():
        count = counts[row['domain']]
        observations = row['observations']
        completed, failed, started, unsettled = False, False, False, False
        for obs in observations:
            key = obs['invocation_id']
            call = calls[key]
            batch = next((b for b in call.get('batches', []) if b['index'] == obs.get('batch')), {})
            valid = (obs['terminated'] and obs['record_complete'] and obs['cleanup'] == 'ok'
                     and obs['applicability'] == 'canonical' and obs['result'] in ('pass', 'fail'))
            obs['covered'] = (valid and call['complete'] and not call['issues']
                              and batch.get('complete', row['domain'] != 'sql'))
            completed |= obs['covered']
            failed |= obs['native_failure']
            started |= obs['terminated'] or obs['result'] == 'cancelled'
            unsettled |= obs['cleanup'] != 'ok'
            if 'preparation' in obs:
                group = (key, obs.get('batch'), obs.get('lifecycle'), unit.split('/')[0]
                         if obs['preparation'] == 'suite_init' else unit)
                if group not in setup:
                    setup.add(group)
                    faults[key].append(dict(category=obs['preparation'], unit=group[-1]))
            elif obs['result'] in ('cancelled', 'fail') or obs['cleanup'] != 'ok':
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
            if completed:
                state = 'covered'
            elif row.get('explicit') and row['domain'] in ('sql', 'system') and report['request']['scope'] == 'full':
                state = 'unconnected'
            elif row.get('probe_failed'):
                state = 'missing_input'
            elif any(o['result'] == 'cancelled' for o in observations):
                state = 'cancelled'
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
    report['preparation_failures'] = len(setup)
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
    summarize(report)
    return report


def summary(report):
    lines = ['## Coverage', '', '[Member details and original evidence](coverage.json)', '',
             'Stop: ' + report['outcome']['stop'], 'First blocker: ' + str(report['first_blocker'] or 'none')]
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
        lines.append(f"- First fault: {fault['category']} {fault.get('unit', '')}{location} {code} {link}")
    lines += ['', '| Domain | Required | Started | Failed | Complete | Gaps | Not started | Cleanup pending | Outside | Paused | Full increment |',
              '|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|']
    for name, domain in report['domains'].items():
        counts = domain['counts']
        lines.append('| ' + name + ' | ' + ' | '.join(str(counts[k]) if counts[k] is not None else 'unknown'
            for k in ('required', 'started', 'failed', 'completed', 'gaps', 'unstarted',
                      'cleanup_pending', 'outside', 'paused', 'increment')) + ' |')
    lines += ['', f"Preparation failures: {report['preparation_failures']}"]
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
