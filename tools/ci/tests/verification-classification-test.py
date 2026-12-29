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
"""Manual SQL classification retains native facts and cleanup obligations."""
import copy
import json
from pathlib import Path
import sys
import tempfile
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from verification.classification import classify
from verification.dispositions import Dispositions


class Classification(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'raw.jsonl'
        self.records = [
            {'kind':'run','schema':2,'attempt_id':'sql-native-a','verification_run':None,
             'runner':{'path':'/test/runner'},'server':{'path':None,'launched':'external'},
             'sql_evidence_version':2,'engines':['novarocks'],'verify_profile':None,'ad_hoc':False,
             'mode':'verify','verification':{'verify_enabled':True},
             'platform':{'system':'fixture','machine':'fixture','release':'fixture'}},
            {'kind':'selection','suites':[{'suite':'s','inputs_sha256':'A','verify_enabled':True,
              'declaration':{'scope':'suite','env_inputs':[],'initial_state':'isolated'},
              'cases':[{'case':'a'},{'case':'b'}]}]},
            *[{'kind':'case','suite':'s','case':name,'lifecycle_id':'L','status':'pass',
                'oracle':{'required':[{'step':1,'kind':'expected_error'}],
                          'executed':[{'step':1,'kind':'expected_error','outcome':'pass'}]}}
              for name in ['a','b']],
            {'kind':'suite','suite':'s','lifecycle_id':'L','inputs_end_sha256':'A',
             'inputs_stable':True,'executed_cases':['a','b'],'cleanup':{'status':'ok'}},
            {'kind':'server','cleanup':{'status':'ok'}},
            {'kind':'fixture','shutdown':{'status':'ok'},'resources':[]},
            {'kind':'end','completed':True,'exit_code':0}]
        self.dispositions = {'schema':1,'known_failures':[],'quarantine':[]}

    def evaluate(self, scope='default'):
        self.path.write_text(''.join(json.dumps(r)+'\n' for r in self.records))
        raw=self.path.read_bytes()
        result=classify(self.path, Dispositions(self.dispositions, '2026-10-19'), scope)
        self.assertEqual(raw,self.path.read_bytes())
        return result

    def fail_a(self):
        self.records[2].update(status='fail',failure={'class':'error_code','source':'assertion','error_code':'NR-EXACT'})
        self.records[2]['oracle']={'required':[{'step':1,'kind':'result_set'}],'executed':[]}
        self.records[-1]['exit_code']=1

    def quarantine_a(self):
        self.dispositions['quarantine']=[{'unit':'sql-case:s/a','reason':'bounded test quarantine',
          'owner':'test owner','review_by':'2026-11-01','exit_condition':'fix the native failure'}]

    def test_no_disposition_or_pass_comes_from_another_kind_of_run(self):
        self.assertEqual(self.evaluate()['status'],'PASS')
        plain=dict(self.records[0])
        profile={'name':'global-runtime-filter-off','side':'off'}
        for failed in (False,True):
            if failed:
                self.known_a()
                self.records[0]=plain
                self.assertEqual(self.evaluate()['status'],'KNOWN_FAIL')
            for changes in ({'mode':'record'},{'mode':'diff','engines':['novarocks','trino']},
                            {'engines':['trino'],'server':None,'topology':None},
                            {'verify_profile':profile},{'ad_hoc':True},{'sql_evidence_version':1}):
                with self.subTest(failed=failed,changes=changes):
                    self.records[0]=dict(plain,**changes)
                    result=self.evaluate()
                    self.assertEqual(result['status'],'FAIL')
                    self.assertNotIn(result['rows'][0]['status'],('PASS','KNOWN_FAIL','QUARANTINED'))

    def test_service_failure_never_matches_dispositions(self):
        self.known_a()
        self.assertEqual(self.evaluate()['status'], 'KNOWN_FAIL')
        self.assertEqual(self.evaluate('full')['status'], 'FAIL')
        self.records[2]['failure']['source'] = 'service'
        self.quarantine_a()
        for scope in ('default', 'full'):
            verdict = self.evaluate(scope)
            self.assertEqual(verdict['status'], 'FAIL')
            row = next(row for row in verdict['rows'] if row['case']=='a')
            self.assertFalse(row['native_failure'])
            self.assertIsNone(row['disposition'])
            self.assertEqual(row['status'], 'DIAGNOSTIC')

    def test_native_pass_and_unexplained_exit(self):
        self.assertEqual(self.evaluate()['status'],'PASS')
        self.records[-1]['exit_code']=1
        self.assertEqual(self.evaluate()['status'],'FAIL')

    def split_launches(self):
        run, selection, a, b, suite, server, fixture, end = self.records
        plans = []
        self.records = [dict(run, schema=3, selection={"batches":plans})]
        for batch, case in enumerate((a, b), 1):
            member = case['case']
            lifecycle = f'launch-{batch}'
            selected = dict(selection['suites'][0], cases=[{'case':member}])
            plan = dict(index=batch, members=['sql-case:s/' + member])
            plans.append(plan)
            self.records.extend([
                dict(kind='batch_start', batch=batch, planned=plan),
                dict(selection, batch=batch, suites=[selected]),
                dict(case, batch=batch, lifecycle_id=lifecycle),
                dict(suite, batch=batch, lifecycle_id=lifecycle, executed_cases=[member]),
                dict(server, batch=batch), dict(fixture, batch=batch),
                dict(kind='batch_end', batch=batch, index=batch, exit_code=int(case['status']=='fail'))])
        self.records.append(end)

    def test_all_launches_of_one_suite_contribute_their_own_lifecycle(self):
        self.split_launches()
        result = self.evaluate()
        self.assertEqual(result['status'], 'PASS')
        self.assertCountEqual([row['case'] for row in result['rows']], ['a', 'b'])
        self.assertCountEqual([scope['accepted_execution']['lifecycle']
                               for scope in result['composition']['scopes']],
                              ['launch-1', 'launch-2'])

    def test_known_failure_cannot_mask_later_batch_failure_or_cleanup(self):
        self.known_a()
        self.records[3].update(status='fail', failure={'class':'error_code','source':'assertion','error_code':'NR-OTHER'})
        self.split_launches()
        result = self.evaluate()
        self.assertEqual(result['status'], 'FAIL')
        self.assertEqual({row['case']:row['status'] for row in result['rows']},
                         {'a':'KNOWN_FAIL', 'b':'NEW_FAILURE'})
        self.quarantine_a()
        self.dispositions['quarantine'][0]['unit'] = 'sql-case:s/b'
        self.assertEqual(self.evaluate()['status'], 'KNOWN_FAIL')
        self.records[-4]['cleanup'] = {'status':'failed'}
        self.assertEqual(self.evaluate()['status'], 'FAIL')

    def test_duplicate_launch_does_not_supply_coverage(self):
        self.split_launches()
        for record in self.records:
            if record.get('batch') == 2:
                record['batch'] = 1
        result = self.evaluate()
        self.assertEqual(result['status'], 'FAIL')
        self.assertTrue(result['errors'])

    def test_bound_native_sql_remains_locally_classifiable(self):
        self.records[0]['verification_run'] = {
            'run_id':'dev-run','attempt_id':'dev-attempt','invocation_id':'0001-sql'}
        result = self.evaluate()
        self.assertEqual(result['status'],'PASS')
        self.assertEqual(result['composition']['target']['run_id'],'dev-run')

    def test_prelaunch_failure_preserves_selected_but_unexecuted_cases(self):
        self.records = [record for record in self.records
                        if record['kind'] not in ('case', 'suite')]
        self.records[2]['cleanup']['status'] = 'not_launched'
        self.records[-1].update(exit_code=1, totals={'pass':0, 'fail':0, 'not_run':0})
        result = self.evaluate()
        self.assertEqual(result['status'], 'FAIL')
        self.assertEqual({row['unit'] for row in result['rows']},
                         {'sql-case:s/a', 'sql-case:s/b'})
        self.assertTrue(all(row['status'] == 'NOT_RUN' for row in result['rows']))
        self.assertTrue(all(not row['native_failure'] for row in result['rows']))
        self.assertFalse(result['composition']['layer_ok'])
        self.assertTrue(all(row['category'] == 'coverage_gap'
                            for scope in result['composition']['scopes']
                            for row in scope['observations']))
        self.quarantine_a()
        other = copy.deepcopy(self.dispositions['quarantine'][0])
        other['unit'] = 'sql-case:s/b'
        self.dispositions['quarantine'].append(other)
        admitted = self.evaluate()
        self.assertEqual(admitted['status'], 'FAIL')
        self.assertTrue(all(row['raw_status'] == 'NOT_RUN' for row in admitted['rows']))
        self.assertTrue(all(not row['native_failure'] for row in admitted['rows']))

    def test_quarantine_applies_only_to_default(self):
        self.fail_a(); self.quarantine_a()
        self.assertEqual(self.evaluate('full')['status'],'FAIL')
        result=self.evaluate()
        self.assertEqual(result['status'],'PASS')
        self.assertEqual(result['rows'][0]['status'],'QUARANTINED')
        self.assertEqual(result['rows'][0]['raw_status'],'NEW_FAILURE')
        self.assertEqual(result['composition']['scopes'][0]['verdict'],'failed')

    def test_quarantined_execution_retains_cleanup_obligation(self):
        self.fail_a(); self.quarantine_a()
        self.records[-3]['cleanup']['status']='failed'
        self.assertEqual(self.evaluate()['status'],'FAIL')

    def test_other_case_failure_is_not_hidden_by_quarantine(self):
        self.fail_a(); self.quarantine_a()
        self.records[3].update(status='fail',failure={'class':'error_code','source':'assertion','error_code':'NR-OTHER'})
        self.assertEqual(self.evaluate()['status'],'FAIL')

    def test_missing_closure_and_cancelled_exit_are_not_dispositions(self):
        self.fail_a(); self.quarantine_a()
        self.records.pop(4)
        self.assertEqual(self.evaluate()['status'],'FAIL')
        self.records[-1]['exit_code']=143
        self.assertEqual(self.evaluate()['status'],'FAIL')

    def test_exact_known_failure_requires_complete_other_case(self):
        self.fail_a()
        self.dispositions['known_failures']=[{'unit':'sql-case:s/a',
          'failure':{'class':'error_code','code':'NR-EXACT'},'reason':'bounded existing failure',
          'owner':'test owner','expires':'2026-11-01'}]
        self.assertEqual(self.evaluate()['status'],'KNOWN_FAIL')
        self.records[3]['status']='not_run'
        self.assertEqual(self.evaluate()['status'],'FAIL')

    def test_expired_quarantine_rejoins_membership(self):
        self.fail_a(); self.quarantine_a()
        self.dispositions['quarantine'][0]['review_by']='2026-10-18'
        self.assertEqual(self.evaluate()['status'],'FAIL')

    def test_quarantine_does_not_explain_a_nonzero_exit_without_a_case_failure(self):
        self.quarantine_a()
        self.records[-1]['exit_code']=1
        self.assertEqual(self.evaluate()['status'],'FAIL')

    def test_entire_quarantined_scope_keeps_raw_failure_without_an_empty_scope(self):
        self.fail_a(); self.quarantine_a()
        other=copy.deepcopy(self.dispositions['quarantine'][0]);other['unit']='sql-case:s/b'
        self.dispositions['quarantine'].append(other)
        result=self.evaluate()
        self.assertEqual(result['status'],'PASS')
        self.assertEqual(result['composition']['scopes'][0]['verdict'],'failed')
        self.assertEqual(len(result['excluded']),2)

    def test_known_failure_survives_another_quarantined_failure(self):
        self.fail_a()
        self.dispositions['known_failures']=[{'unit':'sql-case:s/a',
          'failure':{'class':'error_code','code':'NR-EXACT'},'reason':'bounded existing failure',
          'owner':'test owner','expires':'2026-11-01'}]
        self.quarantine_a();self.dispositions['quarantine'][0]['unit']='sql-case:s/b'
        self.records[3].update(status='fail',failure={'class':'error_code','source':'assertion','error_code':'NR-OTHER'})
        self.assertEqual(self.evaluate()['status'],'KNOWN_FAIL')

    def test_zero_native_exit_cannot_contradict_a_terminal_case_failure(self):
        self.fail_a(); self.quarantine_a()
        self.records[-1]['exit_code']=0
        self.assertEqual(self.evaluate()['status'],'FAIL')

    def known_a(self):
        self.fail_a()
        self.records[2]['failure']['statement_index']=1
        self.records[2]['oracle']={'required':[{'step':1,'kind':'result_set'}],
                                  'executed':[]}
        self.dispositions['known_failures']=[{'unit':'sql-case:s/a',
          'failure':{'class':'error_code','code':'NR-EXACT'},'reason':'direct target refusal',
          'owner':'test owner','expires':'2026-11-01'}]

    def test_expected_error_pass_diagnostic_codes_do_not_become_failures(self):
        self.records[2]['reason']='expected error: NR-EXACT, UnknownEngineCode; diagnostic PASS'
        result=self.evaluate()
        self.assertEqual(result['status'],'PASS')
        self.assertTrue(all(row['status']=='PASS' for row in result['rows']))

    def test_known_refusal_is_exact_and_deduplicates_diagnostic_code_text(self):
        self.known_a()
        self.records[2]['reason']='target refused; quoted NR-OTHER and PASS are diagnostic only'
        result=self.evaluate()
        self.assertEqual(result['status'],'KNOWN_FAIL')
        self.assertEqual(sum(row['status']=='KNOWN_FAIL' for row in result['rows']),1)
        for code in ('NR-EXACT.extra','UnknownEngineCode'):
            with self.subTest(code=code):
                self.records[2]['failure']['error_code']=code
                self.assertEqual(self.evaluate()['status'],'FAIL')

    def test_native_fault_cannot_hide_a_product_failure_or_be_erased_by_a_retry(self):
        self.fail_a()
        required = {'step': 1, 'kind': 'native_fault'}
        oracle = self.records[2]['oracle']
        oracle['required'].append(required)
        # The product refusal may prevent the selected action from running.
        result = self.evaluate()
        self.assertEqual(result['status'], 'FAIL')
        self.assertTrue(result['rows'][0]['native_failure'])
        self.assertEqual(result['rows'][0]['failure']['error_code'], 'NR-EXACT')
        self.records[2].update(status='pass', failure=None)
        self.records[-1]['exit_code'] = 0
        oracle['executed'] = [dict(oracle['required'][0], outcome='pass'),
                              dict(required, outcome='fail'), dict(required, outcome='pass')]
        result = self.evaluate()
        self.assertEqual(result['status'], 'FAIL')
        self.assertFalse(result['composition']['layer_ok'])

    def test_negative_oracle_failure_cannot_inherit_the_observed_error_code(self):
        self.known_a()
        self.records[2]['oracle']={'required':[{'step':1,'kind':'expected_error'}],
          'executed':[{'step':1,'kind':'expected_error','outcome':'fail'}]}
        result=self.evaluate()
        self.assertEqual(result['status'],'FAIL')
        self.assertEqual(result['rows'][0]['status'],'NEW_FAILURE')
        self.assertEqual(result['composition']['scopes'][0]['verdict'],'failed')
        self.assertFalse(result['composition']['layer_ok'])

    def test_failed_verify_diagnostic_code_cannot_inherit_a_known_refusal(self):
        self.known_a()
        self.records[2]['failure']={'class':'mismatch','source':'assertion','error_code':'NR-EXACT',
                                   'statement_index':1,'actual_digest':'actual-result'}
        self.records[2]['oracle']['executed']=[{'step':1,'kind':'result_set','outcome':'fail'}]
        result=self.evaluate()
        self.assertEqual(result['status'],'FAIL')
        self.assertEqual(result['rows'][0]['status'],'NEW_FAILURE')

    def test_known_refusal_does_not_hide_a_failed_later_oracle(self):
        self.known_a()
        self.records[2]['oracle']['required'].append({'step':2,'kind':'expected_error'})
        self.records[2]['oracle']['executed']=[{'step':2,'kind':'expected_error','outcome':'fail'}]
        result=self.evaluate()
        self.assertEqual(result['status'],'FAIL')
        self.assertEqual(result['rows'][0]['status'],'NEW_FAILURE')
        self.assertEqual(result['rows'][0]['failure']['error_code'],'NR-EXACT')
        self.assertEqual(result['composition']['scopes'][0]['verdict'],'failed')
        self.assertFalse(result['composition']['layer_ok'])

    def test_known_refusal_does_not_hide_suite_hook_failure(self):
        self.known_a()
        self.records[4]['cleanup']={'status':'failed','errors':['suite cleanup failed']}
        result=self.evaluate()
        self.assertEqual(result['status'],'FAIL')
        # No disposition covers a failure whose cleanup is not proven.
        self.assertEqual(result['rows'][0]['status'],'NEW_FAILURE')
        self.records[4]['cleanup']={'status':'ok'}
        self.records[4]['init']={'status':'failed','error':'suite init failed'}
        self.assertEqual(self.evaluate()['status'],'FAIL')

    def test_exact_mismatch_and_quarantined_assertion_keep_g15_dispositions(self):
        self.known_a()
        self.records[2]['failure']={'class':'mismatch','source':'assertion','statement_index':1,'actual_digest':'actual'}
        self.records[2]['oracle']['executed']=[{'step':1,'kind':'result_set','outcome':'fail'}]
        self.dispositions['known_failures'][0]['failure']={'class':'mismatch','statement':1,'actual_digest':'actual'}
        result=self.evaluate()
        self.assertEqual(result['status'],'KNOWN_FAIL')
        self.assertEqual(result['composition']['scopes'][0]['verdict'],'known_failure')
        self.assertTrue(result['composition']['layer_ok'])
        self.dispositions['known_failures']=[]
        self.quarantine_a()
        self.assertEqual(self.evaluate()['status'],'PASS')

    def test_aggregate_case_failure_diagnostics_never_supply_a_known_code(self):
        self.known_a()
        primary=copy.deepcopy(self.records[2]['failure'])
        for additional, status in (
                ([{'class':'error','source':'cleanup','cleanup':True,'error':'database busy'}], 'DIAGNOSTIC'),
                ([{'class':'error_code','source':'assertion','error_code':'NR-OTHER','statement_index':2}],
                 'NEW_FAILURE')):
            with self.subTest(additional=additional):
                self.records[2]['failure']={'class':'error','primary_failure':primary,
                                           'additional_failures':additional}
                result=self.evaluate()
                self.assertEqual(result['status'],'FAIL')
                self.assertEqual(result['rows'][0]['status'],status)
                self.assertEqual(result['rows'][0]['failure']['primary_failure'],primary)


    def test_all_quarantined_cases_cannot_hide_explicit_case_cleanup_failure(self):
        self.fail_a();self.quarantine_a()
        other=copy.deepcopy(self.dispositions['quarantine'][0]);other['unit']='sql-case:s/b'
        self.dispositions['quarantine'].append(other)
        primary={'class':'error_code','source':'assertion','error_code':'NR-EXACT','statement_index':1}
        for failure in (
            {'class':'error','source':'cleanup','cleanup':True},
            {'class':'error','primary_failure':dict(primary,source='cleanup',cleanup=True)},
            {'class':'error','primary_failure':primary,
             'additional_failures':[{'class':'error','source':'cleanup','cleanup':True,
                                     'error':'session close failed'}]}):
            with self.subTest(failure=failure):
                self.records[2]['failure']=failure
                result=self.evaluate()
                self.assertEqual(result['status'],'FAIL')
                self.assertEqual([row['status'] for row in result['rows']],['DIAGNOSTIC','QUARANTINED'])
                self.assertFalse(result['composition']['layer_ok'])
                obligations=result['composition']['scopes'][0]['cleanup_obligations']
                self.assertEqual(len(obligations),1)
                self.assertEqual(obligations[0]['summary'],'violation')

    def test_all_quarantined_generic_control_failure_has_no_invented_cleanup(self):
        self.fail_a();self.quarantine_a()
        other=copy.deepcopy(self.dispositions['quarantine'][0]);other['unit']='sql-case:s/b'
        self.dispositions['quarantine'].append(other)
        self.records[2]['failure']={'class':'error',
            'primary_failure':{'class':'error_code','source':'assertion','error_code':'NR-EXACT'},
            'additional_failures':[{'class':'error','source':'assertion',
                                    'error':'cleanup is only diagnostic text'}]}
        result=self.evaluate()
        self.assertEqual(result['status'],'FAIL')
        self.assertIn('multiple failures cannot be disposed as one assertion',result['errors'])
        self.assertTrue(all(row['status']=='QUARANTINED' for row in result['rows']))
        self.assertEqual(result['composition']['scopes'][0]['cleanup_obligations'],[])

if __name__ == '__main__': unittest.main()
