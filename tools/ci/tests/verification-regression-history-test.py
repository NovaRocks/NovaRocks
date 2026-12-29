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
"""Compare independently versioned producer-format runs through the public shell."""
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

CI = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CI))
from verification import regression_report as report

spec = importlib.util.spec_from_file_location('owner', CI / 'tests/verification-regression-report-test.py')
owner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(owner)


class History(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.repo = self.root / 'repo'
        self.repo.mkdir()
        self.logs = self.root / 'runs'
        self.env = {k: v for k, v in os.environ.items() if not k.startswith('GIT_')}
        self.env['GIT_CEILING_DIRECTORIES'] = str(self.root.parent)
        self.git('init', '-q')
        self.git('config', 'user.name', 'History fixture')
        self.git('config', 'user.email', 'history@example.org')
        self.commits = {}
        for name in 'ABCDE':
            self.commit(name)
        self.git('checkout', '-qb', 'peer', self.commits['A'])
        self.commit('X')
        self.git('merge', '--no-ff', '-m', 'Merge test branches', self.commits['D'])
        self.commits['M'] = self.git('rev-parse', 'HEAD')
        self.index = 0

    def git(self, *args):
        return subprocess.check_output(['git', '-c', 'commit.gpgSign=false', '-c', 'core.hooksPath=/dev/null',
                                        *args], cwd=self.repo, text=True, env=self.env,
                                       stderr=subprocess.PIPE).strip()

    def commit(self, name):
        self.git('commit', '--allow-empty', '-qm', name)
        self.commits[name] = self.git('rev-parse', 'HEAD')

    def create(self, name, code=0, commit=None, dirty=False):
        fixture = owner.Coverage()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.root = fixture.fixture.root = self.logs / name
        source = dict(commit=self.commits[commit or name], dirty=dirty)
        for side in ('start', 'end'):
            fixture.put('source-' + side + '.json', dict(schema=2, source=source))
        fixture.put('inventory/preparation.json', dict(schema=1, preparation_id='prep', **source))
        fixture.put('request.json', dict(schema=1, scope='default'))
        fixture.put('outcome.json', dict(schema=1, status=code, stop='end'))
        return fixture

    def publish(self, fixture, hour):
        for file in (fixture.root / 'invocations').glob('*.json'):
            inv = json.loads(file.read_text())
            inv.update(run_id=fixture.root.name, attempt_id=fixture.root.name)
            if hour is not None:
                inv.update(started_at=f'2026-01-01T{hour:02}:00:00+00:00',
                           ended_at=f'2026-01-01T{hour:02}:15:00+00:00')
            if inv['kind'] != 'system-scenario':
                inv['argv'] = ['secret-command', 'secret-credential', 'secret-result-row']
            file.write_text(json.dumps(inv))
        fixture.put('coverage.json', report.build(fixture.root))
        return fixture.root

    def sql(self, name, hour, fail=False, dop=5, policy=False, profile='functional',
            setup=False, cleanup=False, quarantine=False, change=None, **kwargs):
        f = self.create(name, int(fail), **kwargs)
        f.put('inventory/sql.json', dict(schema=1, status='listed', members=[
            dict(unit=unit, default=True) for unit in f.units]))
        rows = f.sql(int(fail))
        rows[0]['selection']['batches'][0]['profile'] = profile
        suite = rows[2]['suites'][0]
        # Different runs have different unrelated manifest entries and paths.
        config = f.put('results.effective-config.json',
                       dict(schema=1, source_hashes={'runner': 'toml-' + name},
                            configured_values=dict(hms_prepared_input='secret-receipt-' + name)))
        rows[0]['config'] = dict(path=str(config), sha256=report.digest(config))
        suite.update(init_sha256='init', cleanup_sha256='cleanup', manifest_sha256='suite-' + name)
        suite['cases'][0].update(expected_sha256='golden', session={'dop': dop})
        suite['cases'][1]['source_sha256'] = 'unrelated-' + name
        rows[3]['oracle']['executed'][0]['policy']['sensitive'] = policy
        rows[3]['comparison'] = dict(effective_sha256=report.fingerprint('roles and effective config'),
                                     criteria_sha256=report.fingerprint(policy), requires=[], bindings={})
        if fail:
            rows[3].update(status='fail', failure={'class': 'error_code', 'error_code': 'E',
                                                  'source': 'preparation' if setup else 'assertion'})
            folder = f.root / 'diff'
            folder.mkdir()
            for file in ('actual.result', 'expected.result', 'diff.txt'):
                (folder / file).write_text('secret-result-row')
            rows[3]['artifacts'] = [str(folder)]
        if setup:
            rows[3]['reason'] = 'suite_init_failed'
        if cleanup:
            rows[5]['cleanup']['status'] = 'failed'
        if change:
            change(rows)
        classification = 'QUARANTINED' if quarantine else 'NEW_FAILURE' if fail else 'PASS'
        f.put('sql/by-invocation/0001-s/classification.json', dict(schema=1, status='FAIL' if fail else 'PASS',
              rows=[dict(unit=f.units[0], status=classification)]))
        f.fixture.sql_file(rows, 'results.jsonl')
        return self.publish(f, hour)

    def system(self, name, hour, fail=False, shared='stable', member='stable'):
        f = self.create(name, int(fail))
        f.fixture.system(code=int(fail), outcome='failed' if fail else 'passed', run_id=name, attempt_id=name)
        inv = json.loads((f.root / 'invocations/0001-test.json').read_text())
        f.put('invocations/0001-test.json', dict(inv, env={}))
        f.put('inventory/system.json', dict(schema=1, status='listed',
              files={'shared.rs': shared, 'probe.java': member, 'other.rs': name},
              members=[dict(unit='system-scenario:test', default=True, launch_profile='fault-scenario',
                            inputs=['shared.rs', 'probe.java'], requirements=report.fingerprint(inv['declaration']))]))
        return self.publish(f, hour)

    def rust(self, name, hour, fail=False, assertion='same', runtime='same'):
        f = self.create(name, int(fail))
        directory = f.root / 'rust'
        f.fixture.root = directory
        f.fixture.rust(doctest=True)
        f.put('inputs/preparation.json', dict(schema=1, preparation_id='prep', exit_code=0))
        index = json.loads((directory / 'execution-index.json').read_text())
        index.update(run_id=name, attempt_id=name, complete=True, exit_code=int(fail), cancelled=[],
                     preparation=dict(id='prep', inputs=str(directory / 'inputs')))
        for stage in ('prepare', 'error_manifest', 'nextest', 'doctest'):
            index['stages'][stage] = dict(started=True, errors=[], returncode=100 if fail and stage == 'nextest' else 0)
        if fail:
            junit = directory / 'nextest/default/junit.xml'
            junit.write_text(junit.read_text().replace('name="test_a"/>', 'name="test_a"><failure/></testcase>'))
        path = f.put('execution-index.json', index)
        f.put('inputs/test-artifacts.json', {'schema': 2, 'binaries': {'pkg::integration': {'path': '/bin/' + name}}})
        f.fixture.root = f.root
        stage = 'workspace nextest and doctests'
        f.put('invocations/0001-rust.json', dict(schema=2, invocation_id='0001-rust', seq=1,
              kind='stage', name=stage, units=['stage:' + stage], materials=dict(execution_index=str(path)),
              exit=dict(code=int(fail))))
        program = dict(package='pkg', entry='test.rs', definitions=['test.rs'], definition_known=assertion is not None,
                       inputs=['dataset.txt'], input_state='files')
        f.put('inventory/rust.json', dict(schema=1, status='listed', build=dict(profile='default', host='test'),
              files={'test.rs': assertion, 'dataset.txt': runtime}, programs={'pkg::integration': program},
              members=[dict(unit='rust-test:pkg::integration::test_a', program='pkg::integration', default=True),
                       dict(unit='rust-doctest:workspace', default=True)]))
        return self.publish(f, hour)

    def snapshot(self):
        return {str(p): p.read_bytes() if p.is_file() and not p.is_symlink() else None
                for p in self.logs.rglob('*')}

    def compare(self, target, *args, offline=False, error=False, output=None):
        self.index += 1
        output = output or self.root / f'out-{self.index}'
        original = self.snapshot()
        proc = subprocess.run([CI / 'regression-report.sh', '--run', target, *args, '--output', output],
                              text=True, capture_output=True, cwd=self.root if offline else self.repo, env=self.env)
        self.assertEqual(original, self.snapshot())
        if error:
            self.assertNotEqual(proc.returncode, 0)
            return
        self.assertEqual(proc.returncode, 0, proc.stderr)
        data = (output / 'comparison.json').read_text()
        self.assertNotIn('secret-', data + (output / 'summary.md').read_text())
        return json.loads(data)

    def test_target_ancestry_retest_deduplication_and_relocation(self):
        a = self.sql('A', 1)
        self.publish(self.create('B'), 2)
        self.sql('C', 3, dop=6)
        self.sql('X', 4, True)
        old = self.sql('D', 5, True)
        target = old.rename(self.logs / 'moved')
        old.mkdir()
        (old / 'results.jsonl').write_text('secret-command')
        retest = self.sql('E', 6)
        shutil.copytree(a, self.logs / 'copy')
        value = self.compare(target, '--history', self.logs, '--history', a,
                             '--retest', retest, '--fix', self.commits['E'])
        comparison, = value['comparisons']
        self.assertEqual(comparison['interval']['passing'], self.commits['A'])
        self.assertEqual(comparison['interval']['first_failure'], self.commits['D'])
        rows = {row.get('run_id'): row for row in comparison['observations']}
        self.assertEqual(rows['E']['role'], 'retest')
        self.assertEqual(rows['E']['result'], 'pass')
        self.assertEqual(rows['X']['relation'], 'side branch')
        self.assertIn('session', rows['C']['reason'])
        self.assertFalse(rows['B']['comparable'])
        self.assertEqual(rows['D']['attachments'][0]['status'], 'difference')
        self.assertIn('classification', rows['D']['materials'])
        self.assertEqual(sum(r.get('run_id') == 'A' for r in value['runs']), 1)
        self.assertEqual(len(self.compare(target)['runs']), 1)
        item = self.compare(target, '--history', a, offline=True)['comparisons'][0]
        self.assertIsNone(item['interval'])
        self.assertIn('Git', item['reason'])
        self.assertTrue(all(r['comparable'] for r in item['observations']))

    def test_earliest_runtime_failure_and_uncertain_bounds(self):
        a = self.sql('A', 1)
        prep = self.sql('B', 2, True, setup=True)
        c = self.sql('C', 3, True)
        d = self.sql('D', 4, True)
        item = self.compare(d, '--history', self.logs)['comparisons'][0]
        self.assertEqual(item['interval']['first_failure_run'], 'C')
        self.assertEqual(item['observations'][1]['reason'], 'preparation failure')
        self.assertIsNone(self.compare(prep, '--history', a)['comparisons'][0]['interval'])
        self.sql('X', 2, True)
        merged = self.sql('M', 5, True)
        self.assertIsNone(self.compare(merged, '--history', self.logs)['comparisons'][0]['interval'])
        for name, hour, kwargs in [('conflict', 2, dict(commit='D')), ('unknown', None, dict(commit='B')),
                                   ('overlap', 4, dict(commit='C'))]:
            extra = self.sql(name, hour, **kwargs)
            item = self.compare(d, '--history', a, '--history', extra)['comparisons'][0]
            self.assertIsNone(item['interval'])
        self.assertIsNotNone(self.compare(c, '--history', a)['comparisons'][0]['interval'])
        (a / 'source-end.json').unlink()
        rows = self.compare(c, '--history', a)['comparisons'][0]['observations']
        self.assertIn('source', rows[0]['reason'])
        self.assertFalse(rows[0]['comparable'])

    def test_condition_changes_and_incomplete_passes(self):
        self.sql('A', 1, profile='performance')
        self.sql('B', 2, policy=True)
        self.sql('C', 3, cleanup=True)
        self.sql('X', 4, quarantine=True)
        d = self.sql('D', 5, True)
        result = self.compare(d, '--history', self.logs)['comparisons'][0]
        self.assertIsNone(result['interval'])
        reasons = {r['run_id']: r['reason'] for r in result['observations']}
        for run, key in zip('ABCX', ('execution', 'verification', 'cleanup', 'quarantined')):
            self.assertIn(key, reasons[run])

    def test_update_count_compares_required_policy_not_observation_or_execution_progress(self):
        def update_count(query, expected=1, actual=1, early=False):
            def change(rows):
                checks = [dict(step=8, kind='update_count', expected_update_count=expected),
                          dict(step=9, kind='result_set')]
                observed = [dict(step=8, kind='update_count', outcome='pass' if expected == actual else 'fail',
                                 policy=dict(query_id=query, expected_update_count=expected,
                                             actual_update_count=actual))]
                if not early:
                    observed.append(dict(step=9, kind='result_set', outcome='pass', policy={}))
                rows[3]['oracle'] = dict(required=checks, executed=observed)
            return change
        self.sql('A', 1, change=update_count('secret-1'))
        self.sql('B', 2, change=update_count('secret-2', expected=2, actual=2))
        self.sql('C', 3, change=update_count('secret-3', early=True))
        failed = self.sql('D', 4, True, change=update_count('secret-4', actual=2, early=True))
        item = self.compare(failed, '--history', self.logs)['comparisons'][0]
        self.assertEqual(item['interval']['passing_run'], 'A')
        self.assertIn('verification', item['observations'][1]['reason'])
        self.assertFalse(item['observations'][2]['comparable'])

    def test_binding_change_affects_only_the_member_using_it(self):
        def binding(key, value):
            def change(rows):
                selection = rows[2]
                comparison = rows[3]['comparison']
                comparison['requires'] = [key]
                comparison['bindings'][key] = value
                if key == 'trino':
                    case = selection['suites'][0]['cases'][0]
                    case['reference'] = dict(trino_image=dict(alias='same-alias', image_id=value))
                if key == 'ready':
                    selection['fixture'].update(ready_schema=rows[0]['verification_run']['run_id'],
                        datasets={'tpc-h': dict(dataset_key=dict(scale='1'), exact_warehouse='secret-warehouse',
                                                publication_identity=value)})
                if key == 'hms':
                    rows.insert(2, dict(kind='prepared_input', phase='bound', case='a', batch=1, sha256=value))
            return change
        for key in ('ready', 'hms', 'trino', 'spark'):
            prefix = 'sha256:' if key == 'trino' else ''
            old = binding(key, prefix + 'a' * 64)
            changed = binding(key, prefix + 'b' * 64)
            a = self.sql(key + 'A', 1, commit='A', change=old)
            b = self.sql(key + 'B', 2, commit='B', change=changed)
            failed = self.sql(key + 'D', 4, True, commit='D', change=old)
            item = self.compare(failed, '--history', a, '--history', b)['comparisons'][0]
            self.assertEqual(item['interval']['passing_run'], key + 'A')
            self.assertIn('environment', item['observations'][1]['reason'])
            (a / 'results.effective-config.json').write_text('{}')
            item = self.compare(failed, '--history', a)['comparisons'][0]
            self.assertIsNone(item['interval'])

    def test_only_a_plain_novarocks_run_bounds_an_interval(self):
        side = dict(name='global-runtime-filter-off', side='baseline')
        others = {'diff': dict(mode='diff', engines=['novarocks', 'trino']), 'record': dict(mode='record'),
                  'trino': dict(engines=['trino'], server=None, topology=None),
                  'profile': dict(verify_profile=side), 'ad-hoc': dict(ad_hoc=True),
                  'old': dict(sql_evidence_version=1)}
        self.sql('A', 1, commit='A')
        for name, changes in others.items():
            self.sql(name, 2, commit='B', change=lambda rows, changes=changes: rows[0].update(changes))
        target = self.sql('D', 4, True, commit='D')
        item = self.compare(target, '--history', self.logs)['comparisons'][0]
        self.assertEqual(item['interval']['passing_run'], 'A')
        reasons = {row['run_id']: row['reason'] for row in item['observations'] if row['run_id'] in others}
        old = reasons.pop('old')
        self.assertIn('version', old)
        self.assertEqual(reasons, dict.fromkeys(
            set(others) - {'old'}, 'not a plain NovaRocks verification of suite members'))

    def test_legacy_or_service_records_cannot_bound_an_interval(self):
        def legacy(rows):
            del rows[0]['sql_evidence_version']
            rows[3].pop('comparison')
            rows[3]['failure'].pop('source')

        def missing_id(rows):
            rows[3]['comparison']['requires'] = ['trino']
            rows[2]['suites'][0]['cases'][0]['reference'] = dict(trino_image=dict(alias='same-alias'))

        a = self.sql('A', 1)
        old = self.sql('B', 2, True, change=legacy)
        service = self.sql('C', 3, True, change=lambda rows: rows[3]['failure'].update(source='service'))
        self.sql('X', 4, change=missing_id)
        target = self.sql('D', 5, True)
        for path in (old, service):
            index = path / 'coverage.json'
            saved = json.loads(index.read_text())
            obs = saved['members']['sql-case:s/a']['observations'][0]
            obs.update(native_failure=True, failure_sources=['assertion'], applicability='canonical', covered=True)
            index.write_text(json.dumps(saved))
            self.assertIsNone(self.compare(path, '--history', a)['comparisons'][0]['interval'])
        item = self.compare(target, '--history', self.logs)['comparisons'][0]
        self.assertEqual(item['interval']['first_failure_run'], 'D')
        for row, reason in zip(item['observations'][1:4], ('version', 'service', 'trino')):
            self.assertIn(reason, row['reason'])

    def test_mixed_assertion_and_service_preserves_counterexample_but_blocks_bounds(self):
        def mixed(rows):
            record = rows[3]
            record['failure'] = dict(primary_failure=record['failure'],
                                     additional_failures=[dict(source='service', statement_index=2)])
        a = self.sql('A', 1)
        b = self.sql('B', 2, True, change=mixed)
        member = json.loads((b / 'coverage.json').read_text())['members']['sql-case:s/a']
        first, = member['observations']
        self.assertTrue(first['native_failure'])
        self.assertEqual(member['state'], 'service')
        comparison, = self.compare(b, '--history', a)['comparisons']
        self.assertIsNone(comparison['interval'])
        self.assertIn('service', comparison['observations'][-1]['reason'])
        c = self.sql('C', 3, True)
        comparison, = self.compare(c, '--history', self.logs)['comparisons']
        self.assertEqual(comparison['interval']['first_failure_run'], 'C')

    def test_rust_binding_and_junit(self):
        a = self.rust('A', 1)
        self.rust('B', 2, assertion='changed')
        self.rust('C', 3, runtime='changed')
        self.rust('D', 4, assertion=None)
        e = self.rust('E', 5, True)
        result = self.compare(e, '--history', self.logs)['comparisons'][0]
        self.assertEqual(result['interval']['passing_run'], 'A')
        for row in result['observations'][1:-1]:
            self.assertFalse(row['comparable'])
        (a / 'rust/nextest/default/junit.xml').unlink()
        readback = self.compare(a)['runs'][0]
        self.assertIn('0001-rust/junit', readback['missing_or_changed'])
        self.assertEqual(readback['coverage']['rust']['completed'], 1)
        self.assertIsNone(self.compare(e, '--history', a)['comparisons'][0]['interval'])

    def test_system_requires_confirmed_reference_and_process_owner_after_relocation(self):
        original = self.system('A', 1)
        target = self.system('B', 2, True)
        moved = self.root / 'portable'
        original.rename(moved)
        result = self.compare(target, '--history', moved)['comparisons'][0]
        self.assertEqual(result['interval']['passing_run'], 'A')
        (moved / 'process-owner/cleanup-summary.json').unlink()
        result = self.compare(target, '--history', moved)['comparisons'][0]
        self.assertIsNone(result['interval'])
        self.assertTrue(any('process_cleanup' in row.get('missing', []) for row in result['observations']))

    def test_system_compare_preserves_references_and_authorization(self):
        from types import SimpleNamespace
        def conditions(image, abi, permission, launch):
            observation = SimpleNamespace(detail=dict(inputs=dict(
                image_id=image, platform='linux/amd64', jdbc_sha256='e' * 64, abi=abi),
                evidence=dict(effective_launch_config=dict(history_sha256=launch),
                              role_template_sha256='a' * 64, launch_profile='fault-scenario')))
            return report.system_conditions(
                dict(inputs=['case.rs'], requirements=report.fingerprint({}), launch_profile='fault-scenario'), {'case.rs': 'v1'}, observation,
                dict(declaration={}, env={'permission': permission}, platform=dict(system='Linux', machine='x86_64')))
        args = ['image1', 'cpython-314', 'read-only', 'f' * 64]
        expected = conditions(*args)
        self.assertIsNone(expected['unknown'])
        for i, change in enumerate(['image2', 'cpython-313', 'read-write', '1' * 64]):
            other = args.copy()
            other[i] = change
            actual = conditions(*other)
            self.assertNotEqual(actual, expected)
            self.assertIsNone(actual['unknown'])
        self.assertIsNotNone(conditions(*args[:3], None)['unknown'])

    def test_system_owned_files(self):
        a = self.system('A', 1)
        self.system('B', 2, shared='changed')
        self.system('C', 3, member='changed')
        target = self.system('D', 4, True)
        result = self.compare(target, '--history', self.logs)['comparisons'][0]
        self.assertEqual(result['interval']['passing_run'], 'A')
        self.assertEqual(result['observations'][0]['materials']['evidence'], 'scenario-evidence.json')
        (a / 'inventory/system.json').unlink()
        self.assertIsNone(self.compare(target, '--history', a)['comparisons'][0]['interval'])

    def test_missing_damaged_and_nonlocal_inputs(self):
        a = self.sql('A', 1)
        d = self.sql('D', 2, True)
        self.compare(d, '--history', self.root / 'missing', error=True)
        self.compare(d, output=d / 'inside', error=True)
        self.compare(d, output=self.logs, error=True)
        (a / 'coverage.json').unlink()
        self.assertEqual(self.compare(a)['runs'][0]['issue'], 'missing coverage index')
        (a / 'coverage.json').write_text('{')
        self.compare(a, error=True)
        self.assertIn('issue', self.compare(d, '--history', a)['runs'][1])
        ref = d / 'results.jsonl'
        ref.rename(self.root / 'escaped')
        ref.symlink_to(self.root / 'escaped')
        self.assertFalse(self.compare(d)['comparisons'][0]['observations'][0]['comparable'])


if __name__ == '__main__':
    unittest.main()
