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
"""Read a manual run and compare its failures with explicitly supplied evidence."""
import argparse
from collections import Counter
from datetime import datetime, timezone
from functools import lru_cache
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from xml.etree import ElementTree

from . import materials, regression_report as report
from .record import write_record
from .regression_report import digest, load_report, local_file, optional, pick

BROKEN = (OSError, ValueError, TypeError, AttributeError, KeyError, ElementTree.ParseError, RuntimeError)
MARKERS = {'coverage.json', 'request.json', 'source-start.json', 'summary.md', 'invocations', 'collection.json'}


def timestamp(value):
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
        return parsed.astimezone(timezone.utc).isoformat() if parsed.tzinfo else None
    except (ValueError, AttributeError, OverflowError):
        return None


@lru_cache(maxsize=None)
def ancestor(left, right):
    """Three outcomes. An unavailable local commit is not a side branch."""
    if not all(re.fullmatch(r'(?:[a-f0-9]{40}|[a-f0-9]{64})', ref or '') for ref in (left, right)):
        return None
    try:
        result = subprocess.run(['git', 'merge-base', '--is-ancestor', left, right],
                                env=dict(os.environ, GIT_NO_LAZY_FETCH='1', GIT_NO_REPLACE_OBJECTS='1'),
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except OSError:
        return None
    return {0: True, 1: False}.get(result.returncode)


def bound(rows, target):
    if not target['comparable']:
        return 'target has no comparable execution failure'
    if not target['stable']:
        return 'target source dirty or unconfirmed'
    commit = target['commit']
    eligible = []
    unknown = False
    for row in rows:
        if not row['comparable']:
            continue
        if not row['stable']:
            row['relation'] = 'unconfirmed source'
            continue
        before = ancestor(row['commit'], commit)
        if before is None:
            row['relation'] = 'unknown'
            unknown = True
        elif not before:
            after = ancestor(commit, row['commit'])
            row['relation'] = 'descendant' if after else 'side branch' if after is False else 'unknown'
            unknown |= after is None
        else:
            row['relation'] = 'target' if row['commit'] == commit else 'ancestor'
            eligible.append(row)
    if unknown:
        return 'Git ancestry unavailable'
    seen = {}
    for row in eligible:
        if seen.setdefault(row['commit'], row['result']) != row['result']:
            return 'conflicting observations on the same commit'
    if any(not r['start'] or not r['end'] or r['start'] > r['end'] for r in eligible):
        return 'unknown observation order'
    # Retests remain visible and cannot replace the original target.
    prefix = []
    for row in eligible:
        if row is not target and (row['role'] == 'retest' or row['start'] > target['end']):
            if row['relation'] == 'ancestor' and row['role'] != 'retest':
                return 'observation order contradicts ancestry'
            continue
        if prefix:
            prior = prefix[-1]
            if prior['end'] >= row['start']:
                return 'overlapping observations'
            ordered = ancestor(prior['commit'], row['commit'])
            if ordered is None:
                return 'Git ancestry unavailable'
            if not ordered:
                return 'incomparable merge parents or reversed observation order'
        prefix.append(row)
    first = target
    for row in reversed(prefix):
        if row['result'] == 'fail':
            first = row
        else:
            if row['commit'] == first['commit'] or not ancestor(row['commit'], first['commit']):
                return 'no strict passing ancestor'
            first['endpoint'] = 'first visible failure'
            row['endpoint'] = 'last comparable pass'
            return dict(passing=row['commit'], first_failure=first['commit'],
                        passing_run=row['run_id'], first_failure_run=first['run_id'])
    first['endpoint'] = 'first visible failure'
    return 'no earlier comparable pass'


def audit(root, run, info):
    """Recheck each shared file once, even for an otherwise green target."""
    missing, verified, calls = [], {}, {}

    def check(ref, expected=None):
        if ref not in verified:
            try:
                path = local_file(root, ref)
                verified[ref] = (path, digest(path) if expected else None) if path.is_file() else (None, None)
            except BROKEN:
                verified[ref] = (None, None)
        path, actual = verified[ref]
        if expected and expected != actual:
            return None
        return path

    for ref, expected in run.get('inventory_digests', {}).items():
        if not check(ref, expected):
            missing.append(ref if ref.startswith('inventory/') and '..' not in Path(ref).parts else 'invalid inventory reference')
    for identifier, call in run.get('calls', {}).items():
        paths, lost = {}, []
        for key, ref in call.get('refs', {}).items():
            path = check(ref, call.get('digests', {}).get(ref))
            if path:
                paths[key] = path
            else:
                lost.append(key)
                missing.append(identifier + '/' + key)
        calls[identifier] = paths, lost
    info['missing_or_changed'] = missing
    return calls


def native_results(root, run, call, paths, inventory, wanted):
    """Read a candidate invocation once. Original absolute paths are never opened."""
    inv = materials.read_json(paths['invocation'], 2)
    if (inv['run_id'] != run['run_id'] or inv['attempt_id'] != run['attempt_id']
            or inv['invocation_id'] != call['invocation_id'] or inv.get('exit', {}).get('code') != call['exit']
            or inv.get('started_at') != call.get('started_at') or inv.get('ended_at') != call.get('ended_at')):
        raise ValueError('invocation mismatch')
    if inv['kind'] == 'sql-suite':
        observations, batches, ended, errors = report.sql_details(root, paths['sql'], inv, locate=False)
        if sorted(u for b in batches for u in b['members']) != sorted(inv['units']):
            raise ValueError('SQL selection mismatch')
        results = {}
        for obs in observations:
            unit = str(obs.unit)
            if unit not in wanted:
                continue
            if unit in results or unit not in inv['units']:
                raise ValueError('duplicate or unbound SQL member')
            conditions = obs.detail.get('conditions') or {}
            sources = obs.detail.get('failure_sources', [])
            reason = conditions.get('unknown')
            if 'service' in sources:
                reason = 'SQL service failure'
            elif 'preparation' in sources:
                reason = 'preparation failure'
            elif 'cleanup' in sources:
                reason = 'unresolved SQL cleanup'
            elif not reason and obs.result == 'fail' and sources != ['assertion']:
                reason = 'unconfirmed SQL failure source'
            elif not reason and paths.get('sql_config') != paths['sql'].with_suffix('.effective-config.json'):
                reason = 'unbound effective SQL configuration'
            complete = (ended and not errors and obs.record_complete and obs.terminated
                        and obs.cleanup == 'ok' and obs.applicability == 'canonical')
            results[unit] = (obs.result, conditions, complete, obs.detail.get('batch'), reason)
        return results
    if inv['kind'] == 'system-scenario':
        # Resolve every original reference against this copy, even if the
        # absolute path recorded on the build host still exists.
        relative = Path(call['refs']['system_invocation'])
        original = Path(inv['materials']['system_invocation'])
        original_root = original.parents[len(relative.parts) - 1]
        if original_root / relative != original or not original_root.is_absolute():
            raise ValueError('unbound System invocation')
        observations, errors = materials.read_functional_system(
            paths['invocation'], inv, original_root=original_root)
        records = {row['unit']: row for row in inventory['members']}
        results = {}
        for obs in observations:
            unit = str(obs.unit)
            conditions = report.system_conditions(records[unit], inventory['files'], obs, inv)
            complete = (not errors and obs.record_complete and obs.terminated
                        and obs.cleanup == 'ok' and obs.applicability == 'canonical')
            reason = None
            if obs.result == 'fail' and not report.system_assertion_only(obs.detail.get('failure_sources', [])):
                reason = 'mixed or unconfirmed System failure'
            results[unit] = (obs.result, conditions, complete, None, reason)
        return results
    if inv['kind'] == 'stage' and inv['name'] in ('workspace nextest and doctests', 'embedded Loom'):
        index = materials.read_json(paths['index'], 2)
        if (index['run_id'] != run['run_id'] or index['attempt_id'] != run['attempt_id']
                or index['exit_code'] != call['exit']):
            raise ValueError('Rust execution mismatch')
        if 'test_bindings' not in paths or 'preparation' not in paths:
            raise ValueError('Rust preparation unavailable')
        done = index['complete'] and materials._rust_cleanup(materials.read_json(paths['rust_cleanup'])) == 'ok'
        selected = json.loads(paths['selection'].read_text())['rust-suites']
        mode = '#loom' if inv['name'] == 'embedded Loom' else ''
        results = {}
        for suite in ElementTree.parse(paths['junit']).iter('testsuite'):
            for case in suite.findall('testcase'):
                binary = case.get('classname') or suite.get('name')
                name = case.get('name')
                unit = f'rust-test:{binary}::{name}{mode}'
                if unit not in wanted or case.find('skipped') is not None:
                    continue
                if selected[binary]['testcases'][name]['filter-match']['status'] != 'matches':
                    continue
                failed = case.find('error') is not None or case.find('failure') is not None
                conditions = report.rust_conditions(run['members'][unit], inventory, inventory['files'])
                results[unit] = ('fail' if failed else 'pass', conditions, done, None, None)
        return results
    return {}


def rejection(unit, obs, expected, call, native, stable):
    actual = obs.get('conditions')
    if obs.get('preparation'):
        return 'preparation failure'
    if not native or unit not in native:
        return 'missing, changed or unbound native evidence'
    result, conditions, complete, batch, reason = native[unit]
    # V2 indexes could label a transport failure as a product error. Use
    # only the failure origin and stable criteria the original writer knew.
    if reason:
        return reason
    if not obs.get('terminated') or obs.get('result') not in ('pass', 'fail'):
        return 'no terminal execution'
    if unit.startswith('system-scenario:') and not (
            complete and call.get('complete') and not call.get('issues')):
        return 'incomplete System result or unresolved cleanup'
    if unit.startswith('sql-case:') and result == 'fail' and not (
            complete and call.get('complete') and not call.get('issues')):
        return 'incomplete SQL failure or unresolved cleanup'
    if (result != obs['result'] or batch != obs.get('batch')
            or (conditions is not None and conditions != actual)):
        return 'contradictory native evidence'
    if obs['result'] == 'fail' and not obs.get('native_failure'):
        return 'no member execution failure'
    if not actual or actual.get('unknown') or not expected or expected.get('unknown'):
        return 'unknown definition, input or condition'
    changed = sorted(k for k in actual.keys() | expected.keys() if k != 'unknown' and actual.get(k) != expected.get(k))
    if changed:
        return 'different ' + ', '.join(changed)
    if obs.get('applicability') != 'canonical':
        return 'diagnostic or invalid observation'
    if result == 'pass':
        if not stable:
            return 'dirty or unconfirmed passing source'
        if obs.get('decision', {}).get('status') == 'QUARANTINED':
            return 'quarantined pass'
        if not (complete and obs.get('covered') and obs.get('record_complete') and obs.get('cleanup') == 'ok'
                and call.get('complete') and not call.get('issues')):
            return 'incomplete pass or unresolved cleanup'
    return None


def read_run(root, role):
    names = {p.name for p in root.iterdir()}
    if 'coverage.json' not in names:
        if role == 'target' and not names.intersection(MARKERS):
            raise ValueError('no manual evidence in target directory')
        outcome = optional(root, 'outcome.json')
        request = optional(root, 'request.json')
        exits = Counter()
        if 'invocations' in names:
            for invocation in local_file(root, 'invocations').glob('*.json'):
                if invocation.name.endswith('.started.json'):
                    continue
                native = optional(root, invocation.relative_to(root), 2)
                code = native.get('exit', {}).get('code')
                if type(code) is int:
                    exits[str(code)] += 1
        source = optional(root, 'source-start.json', 2).get('source', {})
        return dict(role=role, issue='missing coverage index', status=outcome.get('status'),
                    commit=source.get('commit'), scope=request.get('scope'), invocation_exits=dict(exits),
                    available=sorted(names & MARKERS)), {}
    run = load_report(root)
    if (not run['run_id'] or not run['attempt_id'] or not isinstance(run['calls'], dict)
            or not isinstance(run['members'], dict)):
        raise ValueError('invalid manual run')
    start = run['source_start']
    stable = bool(start.get('commit') and start.get('dirty') is False and start == run['source_end'])
    for side in ('start', 'end'):
        source = optional(root, f'source-{side}.json', 2).get('source', {})
        stable &= pick(source, 'commit', 'dirty') == start
    info = dict(role=role, run_id=run['run_id'], attempt_id=run['attempt_id'], scope=run['request']['scope'],
                status=run['outcome'].get('status'), commit=start.get('commit'), stable=stable,
                member_states=dict(Counter(m['state'] for m in run['members'].values())),
                coverage={key: pick(domain['counts'], 'required', 'completed', 'failed', 'gaps', 'outside', 'paused')
                          for key, domain in run['domains'].items()})
    if not stable:
        info['issue'] = 'dirty or unconfirmed source'
    return info, run


def observations(root, info, run, targets):
    calls = audit(root, run, info)
    cache, inventories = {}, {}
    wanted = {comparison['unit'] for comparison, _ in targets}
    for comparison, expected in targets:
        unit = comparison['unit']
        member = run.get('members', {}).get(unit, {})
        entries = member.get('observations', [])
        if not entries:
            comparison['observations'].append(dict(info_ref(info), result='not_run',
                comparable=False, reason=member.get('state', info.get('issue', 'not listed'))))
        for obs in entries:
            key = obs['invocation_id']
            call = run['calls'].get(key, {})
            paths, lost = calls.get(key, ({}, []))
            if key not in cache:
                domain = 'rust' if 'junit' in paths else member.get('domain')
                try:
                    if domain in ('rust', 'system') and domain not in inventories:
                        ref = 'inventory/' + domain + '.json'
                        for required in (ref, 'inventory/preparation.json'):
                            if required in info['missing_or_changed'] or not run['inventory_digests'].get(required):
                                raise ValueError('unverified inventory')
                        inventories[domain] = materials.read_json(local_file(root, ref))
                    if any(call['refs'][name] in call['digests'] for name in lost):
                        raise ValueError('missing native materials')
                    valid = {name: path for name, path in paths.items() if call['refs'][name] in call['digests']}
                    cache[key] = native_results(root, run, call, valid, inventories.get(domain), wanted)
                except BROKEN:
                    cache[key] = None
            reason = rejection(unit, obs, expected, call, cache[key], info.get('stable'))
            row = dict(info_ref(info), **pick(obs, 'invocation_id', 'result', 'batch', 'cleanup', 'preparation'),
                       comparable=not reason, reason=reason, start=timestamp(call.get('started_at')),
                       end=timestamp(call.get('ended_at')), time_basis='invocation')
            if obs.get('decision'):
                row['decision'] = obs['decision'].get('status')
            row['materials'] = {name: call['refs'][name] for name in paths}
            if lost:
                row['missing'] = lost
            for attachment in obs.get('attachments', []):
                value = dict(status=attachment['status'])
                if attachment.get('path'):
                    try:
                        path = local_file(root, attachment['path'])
                        files = [name for name in attachment['files']
                                 if local_file(root, Path(attachment['path']) / name).is_file()]
                        value.update(path=attachment['path'], files=files)
                        if not path.is_dir() or files != attachment['files']:
                            value['status'] = 'partial' if files else 'missing'
                    except BROKEN:
                        value['status'] = 'missing or outside'
                row.setdefault('attachments', []).append(value)
            comparison['observations'].append(row)


def info_ref(info):
    return pick(info, 'role', 'run_id', 'attempt_id', 'commit', 'stable')


def history_roots(root):
    children = list(root.iterdir())
    if MARKERS.intersection(p.name for p in children):
        yield root
    else:
        for child in sorted(children):
            if not child.is_symlink() and child.is_dir():
                yield child


def compare(root, histories, retest, fix):
    info, target = read_run(root, 'target')
    runs = [info]
    seen = {(info.get('run_id'), info.get('attempt_id'))}
    targets = []
    for unit, member in target.get('members', {}).items():
        for obs in member['observations']:
            if obs['result'] == 'fail':
                targets.append((dict(unit=unit, invocation_id=obs['invocation_id'], observations=[]),
                                obs.get('conditions')))
    observations(root, info, target, targets)
    del target
    visited = {root}
    inputs = [(retest, 'retest')] if retest else []
    inputs += [(child, 'history') for history in histories for child in history_roots(history)]
    for index, (path, role) in enumerate(inputs, 1):
        if path in visited:
            continue
        visited.add(path)
        try:
            info, run = read_run(path, role)
            if 'run_id' in info:
                identity = info['run_id'], info['attempt_id']
                if identity in seen:
                    continue
                seen.add(identity)
            observations(path, info, run, targets)
            del run
        except BROKEN:
            info = dict(role=role, issue='invalid or unreadable run')
        runs.append(dict(info, input_index=index))
    for comparison, _ in targets:
        rows = comparison['observations']
        rows.sort(key=lambda r: r.get('start') or '~')
        target_row = next(r for r in rows if r['role'] == 'target' and r['result'] == 'fail'
                          and r.get('invocation_id') == comparison['invocation_id'])
        result = bound(rows, target_row)
        comparison['interval'] = result if isinstance(result, dict) else None
        comparison['reason'] = None if comparison['interval'] else result
    return dict(schema=1, runs=runs, fix=fix, comparisons=[entry for entry, _ in targets])


def render(value):
    lines = ['# Manual regression comparison', '', 'Statuses come from the original runs. Evidence paths in comparison.json are relative to each run.',
             'Observation times use UTC invocation start and end. Overlap does not establish order.', '']
    for run in value['runs']:
        lines.append(f"- {run['role']} {run.get('run_id', '?')} · {run.get('scope', '?')} · "
                     f"status {run.get('status')} · {run.get('commit') or '?'} · {run.get('issue', '')}")
        for missing in run.get('missing_or_changed', []):
            lines.append('  - Missing or changed ' + missing)
    lines += ['', '## Original target coverage', '',
              '| Domain | Required | Completed | Failed | Gaps | Outside | Paused |', '|---|---:|---:|---:|---:|---:|---:|']
    for name, counts in value['runs'][0].get('coverage', {}).items():
        totals = [str(counts[key]) if counts.get(key) is not None else 'unknown'
                  for key in ('required', 'completed', 'failed', 'gaps', 'outside', 'paused')]
        lines.append('| ' + name + ' | ' + ' | '.join(totals) + ' |')
    lines.append('')
    if value['fix']:
        lines.append('Reported fix reference (unverified) ' + value['fix'])
    if not value['comparisons']:
        lines.append('\nNo failed target member observations available.')
    for comparison in value['comparisons']:
        lines += ['', '## ' + comparison['unit'] + ' · ' + comparison['invocation_id'], '']
        interval = comparison['interval']
        lines.append('Possible change interval (' + interval['passing'] + ', ' + interval['first_failure'] + ']'
                     if interval else 'No interval — ' + comparison['reason'])
        for row in comparison['observations']:
            label = row.get('reason') or row.get('endpoint') or row.get('relation') or 'comparable'
            lines.append(f"- {row['role']} {row.get('run_id', '?')} · {row.get('invocation_id', '?')} · "
                         f"{row.get('start') or '?'} · {row['result']} · {label}")
    return '\n'.join(lines) + '\n'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run', type=Path, required=True, help='target manual run directory')
    parser.add_argument('--history', action='append', type=Path, default=[], help='run or parent directory, repeatable')
    parser.add_argument('--retest', type=Path, help='explicit retest run')
    parser.add_argument('--fix', help='optional repair commit reference, recorded only')
    parser.add_argument('--output', type=Path, help='new directory outside all inputs (default logs/ci-report/...)')
    args = parser.parse_args()
    if args.fix and not re.fullmatch(r'[a-zA-Z0-9_./+@^~-]+', args.fix):
        parser.error('invalid repair reference')
    try:
        root = args.run.resolve(strict=True)
        histories = [path.resolve(strict=True) for path in args.history]
        retest = args.retest.resolve(strict=True) if args.retest else None
        if retest:
            list(retest.iterdir())
        parent = Path(__file__).resolve().parents[3] / 'logs/ci-report'
        dest = (args.output or parent).resolve()
        for path in [root, *histories, *([retest] if retest else [])]:
            if dest == path or path in dest.parents:
                parser.error('output would modify an input')
        result = compare(root, histories, retest, args.fix)
        if args.output:
            dest.mkdir(mode=0o700, parents=True, exist_ok=False)
        else:
            dest.mkdir(parents=True, exist_ok=True)
            dest = Path(tempfile.mkdtemp(prefix='comparison-', dir=dest))
        write_record(dest / 'comparison.json', result)
        summary = dest / 'summary.md'
        with summary.open('x', encoding='utf-8') as stream:
            stream.write(render(result))
        print(summary)
        return 0
    except BROKEN as error:
        print(f'Cannot read or publish manual comparison ({type(error).__name__})', file=sys.stderr)
        return 1
