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
import importlib.util
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from verification.model import Observation
from verification import regression_report as report

spec = importlib.util.spec_from_file_location('native', Path(__file__).with_name('verification-materials-test.py'))
native = importlib.util.module_from_spec(spec)
spec.loader.exec_module(native)


class Coverage(unittest.TestCase):
    def setUp(self):
        self.fixture = native.Materials()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.root = self.fixture.root.resolve()
        self.put = self.fixture.put
        self.put('request.json', dict(schema=1, scope='default'))
        self.put('outcome.json', dict(schema=1, status=1, stop='sql'))
        self.units = ['sql-case:s/a', 'sql-case:s/b']
        self.put('inventory/sql.json', dict(schema=1, status='listed', members=[
            dict(unit=u, default=True) for u in self.units] + [
            dict(unit='sql-case:s/matrix', default=False, explicit=True),
            dict(unit='sql-case:s/paused', default=False, paused='offline')]))

    def sql(self, code=1):
        identity = dict(run_id=self.root.name, attempt_id=self.root.name, invocation_id='0001-s')
        path = self.root / 'results.jsonl'
        self.put('invocations/0001-s.json', dict(identity, schema=2, seq=1, name='s', kind='sql-suite',
                 units=self.units, argv=['secret-command'], materials=dict(sql_results=str(path)),
                 exit=dict(code=code), ended_at='later'))
        batch = dict(index=1, members=self.units, storage='minio', fixture='private-rest', profile='functional')
        rows = self.fixture.sql(verification_run=identity, selection=dict(batches=[batch]))
        for row in rows[1:-1]:
            row['batch'] = 1
        rows[-1]['exit_code'] = code
        rows.insert(1, dict(kind='batch_start', batch=1, planned=batch))
        rows.insert(-1, dict(kind='batch_end', batch=1, index=1, exit_code=code))
        return rows

    def render(self, rows):
        self.fixture.sql_file(rows, 'results.jsonl')
        value = report.build(self.root)
        self.assertNotIn('secret', json.dumps(value) + report.summary(value))
        return value

    def test_lifecycle_failure_is_one_issue_not_two_member_failures(self):
        rows = self.sql()
        for row in rows[3:5]:
            row.update(status='fail', reason='suite_init_failed', failure={'class': 'error', 'error': 'secret'})
        rows[5]['init'] = dict(status='failed')
        value = self.render(rows)
        self.assertEqual(value['preparation_failures'], 1)
        self.assertEqual(len(value['first_faults']), 1)
        counts = value['domains']['sql']['counts']
        self.assertEqual((counts['required'], counts['failed'], counts['unstarted']), (2, 0, 2))
        for unit in self.units:
            self.assertEqual(value['members'][unit]['observations'][0]['result'], 'fail')
        rows[3].update(reason='load_failed')
        self.assertEqual(self.render(rows)['preparation_failures'], 2)

    def test_native_failure_survives_cleanup_and_missing_tails(self):
        rows = self.sql()
        rows[3].update(status='fail', failure={'class': 'error_code', 'error_code': 'E', 'statement_index': 1})
        rows[5]['cleanup']['status'] = 'failed'
        value = self.render(rows)
        self.assertEqual(value['domains']['sql']['counts']['failed'], 1)
        self.assertEqual(value['domains']['sql']['counts']['cleanup_pending'], 2)
        self.assertFalse(self.render(rows[:-1])['calls']['0001-s']['complete'])
        call = self.render(rows[:-2] + rows[-1:])['calls']['0001-s']
        self.assertTrue(call['complete'])
        self.assertFalse(call['batches'][0]['ended'])
        rows[0]['verification_run']['invocation_id'] = 'another'
        value = self.render(rows)
        self.assertIn('ownership conflict', value['calls']['0001-s']['issues'])
        self.assertFalse(value['members'][self.units[0]]['observations'])

    def test_selection_and_original_classification(self):
        rows = self.sql()
        rows[3].update(status='fail', failure={'class': 'error_code', 'error_code': 'E'})
        self.put('sql/by-invocation/0001-s/classification.json', dict(schema=1, status='KNOWN_FAIL',
                 rows=[dict(unit=self.units[0], status='KNOWN_FAIL', disposition=dict(reason='secret'))]))
        value = self.render(rows)
        row = value['members'][self.units[0]]
        self.assertEqual(row['observations'][0]['decision']['status'], 'KNOWN_FAIL')
        self.assertEqual(row['state'], 'covered')
        self.assertEqual(value['domains']['sql']['counts']['increment'], 1)
        self.assertIsNone(value['domains']['rust']['counts']['required'])
        self.put('request.json', dict(schema=1, scope='full'))
        self.assertEqual(self.render(rows)['members']['sql-case:s/matrix']['state'], 'unconnected')
        (self.root / 'results.jsonl').unlink()
        value = report.build(self.root)
        self.assertEqual(value['calls']['0001-s']['exit'], 1)
        self.assertFalse(value['members'][self.units[0]]['observations'])

    def test_system_exit_does_not_settle_teardown(self):
        self.fixture.root = self.root
        path = self.fixture.system(teardown=dict(schema=1))
        inv = json.loads(path.read_text())
        inv.update(run_id=self.root.name, attempt_id=self.root.name)
        self.put('invocations/0001-test.json', inv)
        self.put('inventory/system.json', dict(schema=1, status='listed', members=[
            dict(unit='system-scenario:test', default=True)]))
        value = report.build(self.root)
        self.assertEqual(value['domains']['system']['counts']['cleanup_pending'], 1)
        self.assertEqual(value['domains']['system']['counts']['completed'], 0)
        inv['exit']['code'] = -9
        self.put('invocations/0001-test.json', inv)
        row = report.build(self.root)['members']['system-scenario:test']
        self.assertEqual(row['state'], 'cancelled')

    def test_portable_differences_and_escape(self):
        path = self.root / 'attempt'
        path.mkdir()
        for name in ('expected.result', 'actual.result', 'diff.txt'):
            (path / name).write_text('secret')
        (self.root / 'escape').symlink_to(self.root.parent)
        case = dict(artifacts=[str(path), 'absent', 'escape', '/external'], oracle=dict(artifacts=[str(path)]))
        self.assertEqual([i['status'] for i in report.attachments(self.root, case)],
                         ['difference', 'missing', 'outside', 'external'])
        (path / 'diff.txt').unlink()
        self.assertEqual(next(report.attachments(self.root, case))['status'], 'partial')

    def test_model_and_doctest_exit_alone_are_not_assertions(self):
        for unit in ('rust-doctest:workspace', 'stage:explore#miri'):
            obs = Observation(unit, 'x', 'x', 'x', 'x', result='fail', terminated=True)
            self.assertFalse(report.fact(obs, dict(invocation_id='x'), {})['native_failure'])
        self.put('inventory/stages.json', dict(schema=1, status='listed', members=[
            dict(unit='stage:explore#miri', explicit=True, category='model')]))
        self.put('models/explore/toolchain.json', dict(exit=1, output='secret'))
        self.put('request.json', dict(schema=1, scope='full'))
        self.assertEqual(report.build(self.root)['members']['stage:explore#miri']['state'], 'missing_input')


if __name__ == '__main__':
    unittest.main()
