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
"""Manual producer-format fixtures with explicit, independent expected verdicts."""
import copy
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from verification.compose import compose
from verification import run
from verification.materials import (MaterialError, read_json, read_rust, read_sql,
                                    read_invocation, sql_obligation,
                                    system_cleanup, sql_cleanup, read_monitor_cleanup)
from verification.model import Attempt, Scope, UnitKey
from verification.record import write_record


class Materials(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix='verification-materials-')
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)

    def put(self, name, value):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value) + '\n')
        return path

    def sql(self, **changes):
        run = {'kind': 'run', 'schema': 2, 'sql_evidence_version': 2, 'engines': ['novarocks'],
               'verify_profile': None, 'reference': None, 'ad_hoc': False, 'platform': {'system':'Linux','machine':'x86_64','release':'test'}, 'runner': {'path': '/programs/runner'}, 'server': {'path': '/programs/server'},
               'config': {'sha256': 'config'}, 'topology': {'cluster_mode': 'cross-process', 'cluster_size': 3},
               'mode': 'verify', 'verification': {'verify_enabled': True, 'float_epsilon': None,
                                                'record_from': 'reference'}}
        run.update(changes)
        selected = {'kind': 'selection', 'fixture': {'env_file_sha256': 'fixture'}, 'suites': [{
            'suite': 's', 'inputs_sha256': 'suite-content', 'env': {},
            'verify_enabled': True, 'query_timeout_secs': 30,
            'declaration': {'scope': 'suite', 'initial_state': 'isolated', 'env_inputs': []},
            'cases': [{'case': 'a', 'source_sha256': 'case-a'}, {'case': 'b', 'source_sha256': 'case-b'}]}]}
        a = {'kind': 'case', 'suite': 's', 'case': 'a', 'lifecycle_id': 'L1', 'status': 'pass',
             'oracle': {'required': [{'step': 1, 'kind': 'expected_error'}],
                        'executed': [{'step': 1, 'kind': 'expected_error', 'outcome': 'pass', 'policy': {}}]}}
        b = dict(a, case='b')
        suite = {'kind': 'suite', 'suite': 's', 'lifecycle_id': 'L1', 'executed_cases': ['a', 'b'],
                 'inputs_end_sha256': 'suite-content', 'inputs_stable': True, 'cleanup': {'status': 'ok'}}
        server = {'kind': 'server', 'cleanup': {'status': 'ok'}}
        fixture = {'kind': 'fixture', 'start': 'ok', 'shutdown': {'status': 'ok'}, 'resources': []}
        end = {'kind': 'end', 'completed': True, 'exit_code': 0}
        return [run, selected, a, b, suite, server, fixture, end]

    def sql_file(self, records, name='sql-results.jsonl'):
        path = self.root / name
        path.write_text(''.join(json.dumps(value) + '\n' for value in records))
        return path

    def sql_verdict(self, records, extra=b''):
        path = self.sql_file(records)
        if extra:
            with path.open('ab') as stream:
                stream.write(extra)
        observations, errors = read_sql(path, 'now')
        scope = Scope('sql-suite:s', ('sql-case:s/a', 'sql-case:s/b'), initial_state='isolated')
        value = compose({'run_id': 'now'}, 'dev', [Attempt('now', 'now', observations, current=True, errors=errors)], [scope])
        return value['scopes'][0]['verdict'], value, errors

    def test_retained_service_failure_does_not_invalidate_its_sibling(self):
        rows = self.sql()
        rows[2].update(status='fail', failure={'primary_failure': {'source':'assertion'},
                       'additional_failures':[dict(source='service', cleanup=True)]})
        rows[-1]['exit_code'] = 1
        observations, errors = read_sql(self.sql_file(rows), 'attempt')
        self.assertFalse(errors)
        failed, passed = observations
        self.assertEqual(failed.detail['failure_sources'], ['assertion', 'cleanup', 'service'])
        self.assertEqual((failed.cleanup, failed.applicability), ('violation', 'diagnostic'))
        self.assertEqual((passed.cleanup, passed.applicability), ('ok', 'canonical'))

    def test_functional_sql_requires_matching_batches_and_public_exit(self):
        identity = dict(run_id='now', attempt_id='now', invocation_id='one')
        rows = self.sql(verification_run=identity)
        members = ['sql-case:s/a', 'sql-case:s/b']
        batch = {'index': 1, 'storage': 'minio', 'profile': 'fault-scenario',
                 'fixture': 'private-rest', 'members': members}
        rows[0]['selection'] = {'storage': 'minio', 'batches': [batch]}
        for row in rows[1:-1]:
            row['batch'] = 1
        rows.insert(1, {'kind': 'batch_start', 'planned': batch, 'batch': 1})
        rows.insert(-1, {'kind': 'batch_end', 'index': 1, 'batch': 1, 'exit_code': 0})
        rows[-1]['scratch_cleanup'] = {'status': 'ok'}
        invocation = {**identity, 'kind': 'functional-sql', 'units': members,
                      'batch_requirements': [{'suite': 's', 'cases': ['a', 'b'],
                                              'profile': 'fault-scenario',
                                              'fixture': 'private-rest-on-minio',
                                              'fixture_by_storage': {'minio': 'private-rest',
                                                                     'aliyun-oss': 'shared-rest'}}],
                      'exit': {'code': 0}, 'ended_at': 'now'}
        scope = Scope('functional:sql', tuple(members))

        def inspect():
            observations, errors = read_sql(self.sql_file(rows), 'now', [scope], invocation)
            result = compose({'run_id': 'now'}, 'dev', [Attempt('now', 'now', observations)], [scope])
            return observations, result, errors

        observations, result, errors = inspect()
        self.assertEqual(errors, [])
        self.assertTrue(result['layer_ok'])
        rows[1] = {'kind': 'batch_start', 'batch': 1, 'planned': dict(batch, profile='performance')}
        observations, result, errors = inspect()
        self.assertEqual([obs.result for obs in observations], ['pass', 'pass'])
        self.assertFalse(result['layer_ok'])
        self.assertIn('frozen native batches', errors[0])
        rows[1]['planned'] = batch
        batch['fixture'] = 'shared-rest'
        self.assertIn('frozen native batches', ' '.join(inspect()[2]))
        batch['fixture'] = 'private-rest'
        terminal = rows.pop(-2)
        self.assertIn('frozen native batches', ' '.join(inspect()[2]))
        rows.insert(-1, terminal)
        rows.pop()
        observations, result, _ = inspect()
        self.assertEqual([obs.result for obs in observations], ['pass', 'pass'])
        self.assertEqual([obs.cleanup for obs in observations], ['unknown', 'unknown'])
        self.assertTrue(result['scopes'][0]['cleanup_obligations'])
        self.assertEqual(run.pending_scopes(result), set())
        self.assertFalse(run._producer_cleanup_checks(observations[0], self.root, None, {})[0]['ok'])
        self.assertFalse(result['layer_ok'])

    def test_sql_pure_expected_error_and_explain_oracles_satisfy(self):
        records = self.sql()
        records[3]['oracle'] = {'required': [{'step': 1, 'kind': 'explain_contains'}],
                                'executed': [{'step': 1, 'kind': 'explain_contains', 'outcome': 'pass', 'policy': {}}]}
        verdict, _, errors = self.sql_verdict(records)
        self.assertEqual(verdict, 'satisfied')
        self.assertEqual(errors, [])

    def test_sql_verification_overrides_are_diagnostic(self):
        for override in ({'verify_enabled': False}, {'float_epsilon': .01}, {'order_sensitive_default': True},
                         {'update_expected': True}, {'target_session_sql': [{'sha256': 'x'}]},
                         {'rewrite_explain_contains_as_not_contains': ['x']}, {'dry_run': True}):
            records = self.sql()
            records[0]['verification'].update(override)
            verdict, _, _ = self.sql_verdict(records)
            self.assertEqual(verdict, 'diagnostic_only', override)

    def test_only_a_plain_novarocks_verification_is_canonical(self):
        self.assertEqual(self.sql_verdict(self.sql())[0], 'satisfied')
        profile = dict(name='global-runtime-filter-off')
        # Trino alone launches no NovaRocks, so its record has no target facts.
        trino = dict(engines=['trino'], server=None, topology=None,
                     reference=dict(image_id='sha256:x', address=None, version=None))
        for label, changes in {
                'record': dict(mode='record'), 'diff': dict(mode='diff', engines=['novarocks', 'trino']),
                'trino': trino, 'both engines': dict(engines=['novarocks', 'trino']), 'no engine': dict(engines=[]),
                'baseline side': dict(verify_profile=dict(profile, side='baseline')),
                'off side': dict(verify_profile=dict(profile, side='off')),
                'ad hoc': dict(ad_hoc=True)}.items():
            with self.subTest(label):
                self.assertEqual(self.sql_verdict(self.sql(**changes))[0], 'diagnostic_only')
        # Older or partial records stay readable without proving what they ran.
        for missing in ('engines', 'verify_profile', 'ad_hoc', 'sql_evidence_version'):
            with self.subTest(missing=missing):
                records = self.sql()
                del records[0][missing]
                verdict, value, errors = self.sql_verdict(records)
                self.assertEqual((verdict, errors), ('diagnostic_only', []))
                self.assertEqual([obs['result'] for obs in value['scopes'][0]['observations']], ['pass', 'pass'])
        self.assertEqual(self.sql_verdict(self.sql(sql_evidence_version=1))[0], 'diagnostic_only')

    def test_one_failed_check_is_one_failure_whatever_it_compared(self):
        records = self.sql(mode='diff', engines=['novarocks', 'trino'])
        records[2].update(status='fail', failure={'class': 'mismatch', 'source': 'assertion', 'statement_index': 1},
                          diagnostics=[{'step': 1, 'kind': 'step_comparison', 'details': {'statements': [
                              {'target_to_expectation': 'different', 'reference_to_expectation': 'different'}]}}],
                          oracle={'required': [{'step': 1, 'kind': 'result_set'}],
                                  'executed': [{'step': 1, 'kind': 'result_set', 'outcome': 'fail', 'policy': {}}]})
        records[-1]['exit_code'] = 1
        observations, errors = read_sql(self.sql_file(records), 'now')
        self.assertEqual([obs.result for obs in observations], ['fail', 'pass'])
        self.assertEqual(observations[0].detail['failure_sources'], ['assertion'])
        self.assertEqual({obs.applicability for obs in observations}, {'diagnostic'})

    def test_sql_requires_every_pass_oracle_and_rejects_unknown_kind(self):
        records = self.sql()
        records[2]['oracle']['executed'] = []
        self.assertEqual(self.sql_verdict(records)[0], 'diagnostic_only')

    def test_native_fault_requires_one_verdict_for_each_original_sql_step(self):
        records = self.sql()
        required = {'step': 12, 'kind': 'native_fault'}
        passed = dict(required, outcome='pass', policy={})
        failed = dict(passed, outcome='fail')
        records[2]['oracle'] = {'required': [required], 'executed': [passed]}
        self.assertEqual(self.sql_verdict(records)[0], 'satisfied')
        for expected, actual in [([required], []), ([], [passed]),
                                 ([required, required], [passed]), ([required], [passed, passed]),
                                 ([required], [failed]), ([required], [failed, passed]),
                                 ([required], [dict(passed, step=13)])]:
            with self.subTest(expected=expected, actual=actual):
                records[2]['oracle'] = {'required': expected, 'executed': actual}
                self.assertEqual(self.sql_verdict(records)[0], 'diagnostic_only')

    def test_sql_requires_both_statement_statistics_oracles(self):
        records = self.sql()
        required = [{'step': 1, 'kind': kind}
                    for kind in ('statement_stats', 'statement_stage_exists', 'statement_detail')]
        executed = [dict(oracle, outcome='pass', policy={}) for oracle in required]
        records[2]['oracle'] = {'required': required, 'executed': executed}
        self.assertEqual(self.sql_verdict(records)[0], 'satisfied')
        executed[1]['outcome'] = 'fail'
        self.assertEqual(self.sql_verdict(records)[0], 'diagnostic_only')

    def test_missing_platform_remains_diagnostic(self):
        records = self.sql()
        for missing in (None,{}, {'system':'Linux'}, {'system':'Linux','machine':''}):
            records[0]['platform']=missing
            verdict,_,_=self.sql_verdict(records)
            self.assertEqual(verdict,'diagnostic_only')
            observations,_=read_sql(self.sql_file(records),'historical')
            self.assertTrue(all(value.applicability=='diagnostic' for value in observations))
        del records[0]['platform']
        self.assertEqual(self.sql_verdict(records)[0],'diagnostic_only')

    def test_missing_system_and_stage_platform_is_never_invented(self):
        path=self.system(legacy=True)
        for kind,units in [('system-scenario',['system-scenario:test']),('stage',['stage:check'])]:
            value=json.loads(path.read_text());value.update(kind=kind,units=units)
            value.pop('platform', None)
            value['invocation_id'] = 'missing-platform-' + kind
            path=self.put('invocations/' + value['invocation_id'] + '.json',value)
            observations,_=read_invocation(path,'now')
            self.assertEqual(observations[0].applicability,'diagnostic')

    def test_sql_actual_suite_switch_and_oracle_are_required(self):
        records = self.sql()
        suite = records[1]['suites'][0]
        for switch in (False, None):
            suite['verify_enabled'] = switch
            self.assertEqual(self.sql_verdict(records)[0], 'diagnostic_only')
        records[2]['oracle']['required'][0]['kind'] = 'unknown-assertion'
        self.assertEqual(self.sql_verdict(records)[0], 'diagnostic_only')

    def test_case_pass_without_suite_or_server_cleanup_cannot_be_reused(self):
        records = self.sql()
        verdict, value, _ = self.sql_verdict([value for value in records if value['kind'] != 'suite'])
        self.assertEqual(verdict, 'not_run')
        self.assertFalse(value['layer_ok'])
        verdict, value, _ = self.sql_verdict([value for value in records if value['kind'] != 'server'])
        self.assertEqual(verdict, 'diagnostic_only')
        self.assertFalse(value['layer_ok'])

    def test_sql_interruption_preserves_terminal_case_and_missing_tail(self):
        records = self.sql()[:3]
        path = self.sql_file(records)
        observations, errors = read_sql(path, 'now')
        self.assertEqual([value.result for value in observations], ['pass', 'not_run'])
        self.assertEqual(errors, [])
        self.assertTrue(all(value.cleanup == 'unknown' for value in observations))

    def test_sql_skipped_aborted_maps_to_not_run(self):
        records = self.sql()
        records[3].update(status='not_run', reason='aborted')
        self.assertEqual(self.sql_verdict(records)[0], 'diagnostic_only')

    def test_unresolved_selection_prevents_positive_coverage_and_keeps_failures(self):
        for field in ('unresolved_only', 'unresolved_skip'):
            records = self.sql()
            records[1][field] = ['requested-but-missing']
            verdict, value, errors = self.sql_verdict(records)
            self.assertEqual(verdict, 'diagnostic_only')
            self.assertFalse(value['layer_ok'])
            self.assertTrue(any(field in error for error in errors))
            records[2].update(status='fail', failure={'class': 'error_code', 'source': 'assertion', 'error_code': 'NR-NEW'})
            verdict, value, errors = self.sql_verdict(records)
            self.assertEqual(verdict, 'failed')
            self.assertEqual(value['scopes'][0]['observations'][0]['failure']['error_code'], 'NR-NEW')

    def test_suite_init_failure_does_not_establish_case_execution(self):
        records = self.sql()
        records[2].update(status='fail', reason='suite_init_failed', failure={'class': 'error_code', 'error_code': 'NR-INIT'})
        records[3].update(status='fail', reason='suite_init_failed')
        path = self.sql_file(records)
        observations, _ = read_sql(path, 'now')
        self.assertEqual([o.result for o in observations], ['fail', 'fail'])
        self.assertFalse(any(o.terminated for o in observations))
        self.assertEqual(observations[0].result, 'fail')
        self.assertFalse(observations[0].terminated)
        self.assertFalse(observations[0].record_complete)

    def test_unknown_sql_schema_rejects_positive_but_keeps_readable_negative(self):
        records = self.sql(schema=99)
        records[2]['status'] = 'fail'
        verdict, value, errors = self.sql_verdict(records)
        self.assertEqual(verdict, 'diagnostic_only')
        self.assertTrue(errors)
        self.assertEqual(value['scopes'][0]['observations'][0]['result'], 'fail')

    def test_truncated_record_is_not_silently_a_complete_source(self):
        verdict, _, errors = self.sql_verdict(self.sql(), b'{"kind":')
        self.assertEqual(verdict, 'diagnostic_only')
        self.assertTrue(errors)

    def test_sql_own_cleanup_failure_and_external_resource_unknown_are_distinct(self):
        records = self.sql()
        records[6]['resources'] = [{'state': 'unsettled'}]
        self.assertEqual(sql_cleanup(records), 'unknown')
        records[6]['resources'] = [{'state': 'cleanup_failed'}]
        self.assertEqual(sql_cleanup(records), 'violation')
        records[6] = {'kind': 'fixture', 'start': 'failed', 'shutdown': {'status': 'not_called'}, 'resources': []}
        self.assertEqual(sql_cleanup(records), 'ok')

    def test_sql_case_cleanup_flag_survives_aggregate_failure_and_missing_closure(self):
        for failure in (
            {'class':'error','cleanup':True},
            {'class':'error','primary_failure':{'class':'error','cleanup':True}},
            {'class':'error','additional_failures':[{'class':'error','cleanup':True}]},
            {'class':'error','primary_failure':{'class':'error','additional_failures':[
                {'class':'error','primary_failure':{'class':'error','cleanup':True}}]}}):
            with self.subTest(failure=failure):
                records=self.sql()
                records[2].update(status='fail',failure=failure)
                path=self.sql_file(records)
                before=path.read_bytes()
                observations,errors=read_sql(path,'now')
                self.assertEqual(errors,[])
                self.assertEqual([o.cleanup for o in observations],['violation','ok'])
                self.assertEqual(observations[0].failure,failure)
                self.assertEqual(path.read_bytes(),before)
                incomplete=[r for r in records if r['kind'] not in ('suite','end')]
                observations,_=read_sql(self.sql_file(incomplete),'now')
                self.assertEqual([o.cleanup for o in observations],['violation','unknown'])
                self.assertFalse(observations[0].record_complete)

    def test_sql_generic_errors_and_diagnostic_cleanup_text_are_not_cleanup_facts(self):
        for failure in (
            {'class':'error','error':'cleanup failed'},
            {'class':'error','cleanup':False},
            {'class':'error','cleanup':'true'},
            {'class':'error','cleanup':1},
            {'class':'error','diagnostic':{'cleanup':True}},
            {'class':'error','primary_failure':{'class':'error','error':'cleanup failed'},
             'additional_failures':[{'class':'error','cleanup':False}]}
        ):
            with self.subTest(failure=failure):
                records=self.sql()
                records[2].update(status='fail',failure=failure)
                observations,_=read_sql(self.sql_file(records),'now')
                self.assertEqual([o.cleanup for o in observations],['ok','ok'])
                incomplete=[r for r in records if r['kind'] not in ('suite','end')]
                observations,_=read_sql(self.sql_file(incomplete),'now')
                self.assertEqual([o.cleanup for o in observations],['unknown','unknown'])
                records[4]['cleanup']['status']='failed'
                observations,_=read_sql(self.sql_file(records),'now')
                self.assertTrue(all(o.cleanup=='violation' for o in observations))

    def rust(self, terminated=True, doctest=False, tool='[store]\ndir = "/attempt/A"\n'):
        self.put('inputs/prepared.json', {'schema': 2, 'profile': 'default', 'config_sha256': 'config'})
        self.put('inputs/test-artifacts.json', {'schema': 2, 'binaries': {'pkg::integration': {'path': '/test/binary'}}})
        self.put('inputs/selected-tests.json', {'rust-suites': {'pkg::integration': {'testcases': {
            'test_a': {'filter-match': {'status': 'matches'}}}}}})
        (self.root / 'inputs/tool-config.toml').write_text(tool)
        self.put('rust-run/cleanup-summary.json', {'schema': 1, 'complete': True, 'ok': True, 'records': [], 'errors': []})
        junit = self.root / 'nextest/default/junit.xml'
        junit.parent.mkdir(parents=True)
        junit.write_text('<testsuites><testsuite name="pkg::integration"><testcase classname="pkg::integration" name="test_a"/></testsuite></testsuites>')
        index = {'schema': 2, 'run_id': 'now', 'attempt_id': 'now', 'batch_id': self.root.name, 'complete': False, 'stages': {'nextest': {'returncode': 0, 'errors': []}} if terminated else {},
                 'materials': {'inputs': {'path': 'inputs'}, 'selection': {'path': 'inputs/selected-tests.json'},
                               'test_bindings': {'path': 'inputs/test-artifacts.json'},
                               'tool_config': {'path': 'inputs/tool-config.toml'},
                               'junit': {'path': 'nextest/default/junit.xml', 'complete': True},
                               'rust_cleanup': {'path': 'rust-run/cleanup-summary.json'}}}
        if doctest:
            index['stages']['doctest'] = {'returncode': 0, 'errors': []}
            self.put('doctest-run/cleanup-summary.json', {'schema': 1, 'complete': True, 'ok': True, 'records': []})
            index['materials']['doctest_cleanup'] = {'path': 'doctest-run/cleanup-summary.json'}
        self.put('execution-index.json', index)

    def rust_verdicts(self):
        observations, errors = read_rust(self.root, 'now')
        scopes = [Scope(value.scope, (value.unit,), initial_state='immutable')
                  for value in observations]
        value = compose({'run_id': 'now'}, 'dev', [Attempt('now', 'now', observations, current=True, errors=errors)], scopes)
        return {scope['key']: scope['verdict'] for scope in value['scopes']}, value

    def test_rust_checkpoint_preserves_closed_nextest_after_hard_kill_in_doctest(self):
        self.rust()
        verdicts, _ = self.rust_verdicts()
        self.assertEqual(verdicts['rust-test:pkg::integration::test_a'], 'satisfied')
        self.assertEqual(verdicts['rust-doctest:workspace'], 'not_run')

    def test_rust_unclosed_domain_does_not_trust_existing_junit(self):
        self.rust(terminated=False)
        verdicts, _ = self.rust_verdicts()
        self.assertEqual(verdicts['rust-test:pkg::integration::test_a'], 'not_run')

    def test_rust_tool_extension_blocks_reuse(self):
        self.rust(tool='[store]\ndir = "/attempt"\nretries = 4\n')
        verdicts, _ = self.rust_verdicts()
        self.assertEqual(verdicts['rust-test:pkg::integration::test_a'], 'diagnostic_only')

    def test_rust_output_directory_does_not_influence_result(self):
        self.rust()
        first, _ = read_rust(self.root, 'now')
        (self.root / 'inputs/tool-config.toml').write_text('[store]\ndir = "/different/output"\n')
        second, _ = read_rust(self.root, 'now')
        self.assertEqual(first[0].result, second[0].result)
        self.assertTrue(first[0].record_complete and second[0].record_complete)

    def test_rust_batch_and_referenced_material_must_belong_to_owner(self):
        self.rust()
        with self.assertRaisesRegex(MaterialError, 'another run, attempt or batch'):
            read_rust(self.root, 'wrong')
        path = self.root / 'execution-index.json'
        index = json.loads(path.read_text())
        index['materials']['selection'] = {'path': '../another/selected-tests.json'}
        self.put('execution-index.json', index)
        observations, errors = read_rust(self.root, 'now')
        self.assertEqual(observations, [])
        self.assertIn('outside its owning attempt or batch', errors[0])

    def test_rust_doctest_confirmation_is_domain_local(self):
        self.rust(doctest=True)
        verdicts, _ = self.rust_verdicts()
        self.assertEqual(verdicts['rust-doctest:workspace'], 'satisfied')

    def system_evidence(self, name, directory='', outcome='passed'):
        template = str(self.root.resolve() / 'template')
        envelope = {
            'schema_version': 4, 'history_sha256': 'e' * 64,
            'semantics': {
                'launch_profile': 'fault-scenario', 'cluster_size': 1,
                'roles': [
                    {'role': role, 'backend_index': index,
                     'effective_config': {'schema_version': 2, 'outcome': 'prepared',
                                          'roles': [{'role': role, 'properties': []}]}}
                    for role, index in [('coordinator', None), ('worker', 0)]
                ],
            },
        }
        configuration = self.put(str(Path(directory) / 'scenario-effective-launch-config.json'), envelope)
        digest = hashlib.sha256(configuration.read_bytes()).hexdigest()
        evidence = self.put(str(Path(directory) / 'scenario-evidence.json'), {
            'schema_version': 6, 'history_sha256': 'e' * 64, 'scenario': name, 'outcome': outcome, 'exit_code': 0,
            'role_template_dir': template, 'role_template_sha256': '1' * 64,
            'launch_profile': 'fault-scenario', 'cluster_size': 1,
            'effective_launch_config_sha256': digest,
            'effective_launch_config_semantics_sha256': digest,
            'effective_launch_config': envelope,
        })
        return evidence, configuration, template

    def system(self, code=0, outcome='passed', teardown=None, *, legacy=False, sources=None,
               run_id='now', attempt_id='now'):
        evidence, configuration, template = self.system_evidence('test', outcome=outcome)
        teardown = teardown or {'schema': 1, 'fixture': {'teardown': {'status': 'ok'}, 'resources': []},
                                 'cluster': {'launch': 'ok', 'shutdown': 'ok', 'partial_cleanup': None}}
        shutdown = self.put('scenario-teardown.json', dict(scenario='test', **teardown))
        invocation = {'schema': 2, 'run_id': 'now', 'attempt_id': 'now',
                      'invocation_id': '0001-test', 'seq': 1, 'kind': 'system-scenario', 'name': 'test',
                      'units': ['system-scenario:test'], 'ended_at': 'now', 'exit': {'code': code},
                      'platform': {'system':'Linux','machine':'x86_64'},
                      'cwd': str(self.root.resolve()),
                      'role_template': {'path': template, 'sha256': '1' * 64},
                      'materials': {'evidence': str(evidence), 'teardown': str(shutdown),
                                    'effective_launch_config': str(configuration)},
                      'cleanup': {'source': 'producer', 'summary': 'ok'}}
        if not legacy:
            run = dict(run_id=run_id, attempt_id=attempt_id, invocation_id='0001-test')
            owner = self.root / 'process-owner'
            native = ['/runner', '--binary', '/server', '--role-template-dir', template,
                      '--cluster-size', '1', '--timeout-secs', '900',
                      '--artifact-root', str(self.root), '--only', 'test']
            process_exit = self.put('process-owner/executor.json', {
                'argv': native, 'returncode': code, 'wait_status': -code if code < 0 else code << 8,
                'finished_at': 'now', 'started': True, 'errors': [], 'cancelled': []})
            cleanup = self.put('process-owner/cleanup-summary.json', {
                'schema': 1, 'ok': True, 'complete': True, 'registration_closed': True,
                'records': [], 'errors': [], 'late_registrations': []})
            if sources is None:
                sources = ['assertion'] if code else []
            status = 'failed' if code else 'passed'
            row = dict(id='system-scenario:test', name='test', state='finished', dispatch=status,
                       artifact_root='test', evidence=evidence.name, teardown=shutdown.name,
                       inputs={}, fixture_registrations=[], deadline_reached=False,
                       failures=[dict(source=source, phase='body') for source in sources])
            batches = [dict(launch_profile='fault-scenario', members=invocation['units'])]
            journal = self.put('system-invocation.json', dict(
                schema=1, verification_run=run, members=[row], batches=batches, status=status,
                failure_phase='scenario' if code else None, process_owner_root=str(owner),
                process_exit=str(process_exit), process_cleanup=str(cleanup)))
            bindings = self.put('system/test.bindings.json', {row['id']: {}})
            invocation.update(**run, wrapper_exit=code, batch_requirements=batches, native_argv=native,
                argv=['python3', '/tools/ci/test-run.py', 'functional-side', '--output', str(owner), '--', *native],
                declaration=dict(env_inputs=[]), env={})
            invocation['materials'].update(system_invocation=str(journal), input_bindings=str(bindings),
                process_exit=str(process_exit), process_cleanup=str(cleanup))
        return self.put('invocations/0001-test.json', invocation)

    def test_manual_system_requires_original_wait_owner_and_closed_registry(self):
        for ref, change in [
            ('executor.json', dict(wait_status=None)), ('executor.json', dict(wait_status=0)),
            ('executor.json', dict(argv=['other'])), ('executor.json', dict(finished_at=None)),
            ('executor.json', dict(cancelled=[15])), ('executor.json', dict(errors=['control'])),
            ('cleanup-summary.json', dict(registration_closed=False)),
            ('cleanup-summary.json', dict(late_registrations=['late'])),
            ('cleanup-summary.json', dict(records=[dict(path='monitor/a/record.jsonl', complete=True,
                violations=['startup'], final=dict(startup_error='cannot spawn', cleanup_complete=True))])),
            ('cleanup-summary.json', dict(ok=False, records=[dict(path='monitor/a/record.jsonl', complete=True,
                violations=['payload owner was lost'], final=dict(owner_lost=True, cleanup_complete=True,
                                                                  errors=[]))])),
        ]:
            with self.subTest(ref=ref, change=change):
                path = self.system(code=1, outcome='failed')
                target = self.root / 'process-owner' / ref
                self.put(target, dict(json.loads(target.read_text()), **change))
                observations, errors = read_invocation(path, 'now')
                self.assertTrue(errors)
                self.assertFalse(observations[0].record_complete)
                self.assertEqual(observations[0].detail['failure_sources'], ['assertion'])
                if change.get('ok') is False:
                    self.assertEqual(observations[0].detail['process_cleanup'], 'owner_lost_reaped')

    def test_preflight_reference_and_registered_process_must_survive(self):
        path = self.system()
        self.put('system/test.bindings.json', {'system-scenario:test': {'version': 'other'}})
        observations, errors = read_invocation(path, 'now')
        self.assertTrue(any('inputs differ from preflight' in error for error in errors))
        self.assertFalse(observations[0].record_complete)
        path = self.system()
        summary = self.root / 'process-owner/cleanup-summary.json'
        record = dict(path='monitor/launch/record.jsonl', complete=True, violations=[],
                      final=dict(cleanup_complete=True, errors=[], status_raw=0, owner_lost=False,
                                 startup_error=None, schema=1, event='Final'))
        self.put(summary, dict(json.loads(summary.read_text()), records=[record]))
        observations, errors = read_invocation(path, 'now')
        self.assertTrue(errors)
        self.assertEqual(observations[0].cleanup, 'unknown')
        monitor = summary.parent / record['path']
        monitor.parent.mkdir(parents=True)
        monitor.write_text(''.join(json.dumps(event) + '\n' for event in (
            dict(schema=1, event='Pending'), record['final'])))
        observations, errors = read_invocation(path, 'now')
        self.assertEqual(errors, [])
        self.assertEqual(observations[0].detail['monitor_refs'], [str(monitor.resolve())])

    def test_manual_system_relocates_inside_the_supplied_history(self):
        import shutil
        from verification.materials import read_functional_system
        path = self.system()
        moved = self.root / 'moved'
        shutil.copytree(self.root, moved)
        (self.root / 'process-owner/executor.json').unlink()
        new = moved / path.relative_to(self.root)
        observations, errors = read_functional_system(new, json.loads(new.read_text()), original_root=self.root)
        self.assertEqual(errors, [])
        self.assertEqual(observations[0].result, 'pass')
        (moved / 'process-owner/executor.json').unlink()
        self.assertTrue(read_functional_system(new, json.loads(new.read_text()), original_root=self.root)[1])

    def test_system_passed_evidence_and_actual_error_exit_is_failure(self):
        observations, errors = read_invocation(self.system(code=1, legacy=True), 'now')
        self.assertEqual(errors, [])
        self.assertEqual(observations[0].result, 'fail')
        self.assertEqual(observations[0].cleanup, 'ok')
        self.assertEqual(observations[0].detail['evidence']['outcome'], 'passed')

    def functional_system(self, second_state='not-started', started_scope='managed-runtime',
                          process_closed=False, code=-9):
        run = dict(run_id='now', attempt_id='now', invocation_id='0001-system')
        root = self.root / 'system'
        template = str(self.root.resolve() / 'template')
        native_argv = ['/programs/runner', '--binary', '/programs/server', '--role-template-dir', template]
        process_exit = self.put('owner/executor.json', {
            'argv': native_argv, 'returncode': code, 'wait_status': 9 if code < 0 else code << 8,
            'finished_at': 'now'})
        process_cleanup = self.root / 'owner/cleanup-summary.json'
        if process_closed:
            self.put('owner/cleanup-summary.json', {
                'schema': 1, 'ok': True, 'complete': True, 'registration_closed': True,
                'records': [], 'errors': [], 'late_registrations': []})
        rows = []
        for name, state in [('fixture/one', 'finished'), ('fixture/two', second_state)]:
            folder = name.replace('/', '-')
            evidence, teardown = folder + '/scenario-evidence.json', folder + '/scenario-teardown.json'
            if state == 'finished':
                self.system_evidence(name, 'system/' + folder)
                self.put('system/' + teardown, {
                    'schema': 1, 'cluster': {'shutdown': 'ok'},
                    'fixture': {'resources': [], 'teardown': {'status': 'ok'}}})
            rows.append({'id': 'system-scenario:' + name, 'name': name, 'state': state,
                         'resource_scope': started_scope, 'fixture_registrations': [],
                         'registrations': folder + '/resource-registrations',
                         'evidence': evidence, 'teardown': teardown,
                         'dispatch': 'passed' if state == 'finished' else None})
        batches = [{'launch_profile': 'fault-scenario', 'members': [row['id'] for row in rows]}]
        journal = self.put('system/system-invocation.json', {
            'schema': 1, 'verification_run': run, 'status': 'passed' if code == 0 else 'running',
            'members': rows, 'batches': batches,
            'process_exit': str(process_exit), 'process_cleanup': str(process_cleanup)})
        path = self.put('invocations/0001-system.json', {
            'schema': 2, **run, 'kind': 'functional-system', 'units': [row['id'] for row in rows],
            'batch_requirements': batches, 'cwd': str(self.root.resolve()),
            'role_template': {'path': template, 'sha256': '1' * 64},
            'exit': {'code': code}, 'ended_at': 'now', 'native_argv': native_argv,
            'platform': {'system': 'Linux', 'machine': 'x86_64'},
            'materials': {'system_invocation': str(journal), 'process_exit': str(process_exit),
                          'process_cleanup': str(process_cleanup)}})
        self.assertEqual(journal.parent, root)
        return path, Scope('functional:system', tuple(row['id'] for row in rows))

    def test_system_boundary_exit_keeps_terminal_member_and_clean_unstarted_tail(self):
        path, scope = self.functional_system(process_closed=True)
        observations, errors = read_invocation(path, 'now', [scope])
        self.assertEqual(errors, [])
        self.assertEqual([obs.result for obs in observations], ['pass', 'not_run'])
        self.assertEqual([obs.cleanup for obs in observations], ['ok', 'ok'])
        self.assertFalse(any(obs.detail['side_passed'] for obs in observations))

    def test_system_hard_interruption_requires_the_original_owner_scope_to_close(self):
        path, scope = self.functional_system(second_state='started')
        observations, _ = read_invocation(path, 'now', [scope])
        self.assertEqual([obs.cleanup for obs in observations], ['unknown', 'unknown'])
        self.assertEqual([obs.detail['member_cleanup'] for obs in observations], ['ok', 'unknown'])
        path, scope = self.functional_system(second_state='started', process_closed=True)
        observations, _ = read_invocation(path, 'now', [scope])
        self.assertEqual([obs.cleanup for obs in observations], ['ok', 'ok'])
        self.put('system/fixture-two/resource-registrations/late-fixture.json', {'state': 'registered'})
        observations, _ = read_invocation(path, 'now', [scope])
        self.assertEqual([obs.cleanup for obs in observations], ['ok', 'unknown'])
        path, scope = self.functional_system(second_state='started', process_closed=True,
                                            started_scope='scenario-owned')
        observations, _ = read_invocation(path, 'now', [scope])
        self.assertEqual([obs.cleanup for obs in observations], ['ok', 'unknown'])

    def test_system_one_completed_dispatch_uses_member_outcomes_and_the_owner_exit(self):
        path, scope = self.functional_system(second_state='finished', process_closed=True, code=0)
        observations, errors = read_invocation(path, 'now', [scope])
        self.assertEqual(errors, [])
        self.assertTrue(all(obs.detail['side_passed'] for obs in observations))
        result = compose({'run_id': 'now'}, 'dev', [Attempt('now', 'now', observations)], [scope])
        self.assertTrue(result['layer_ok'])

    def test_functional_system_rejects_a_different_role_template(self):
        path, scope = self.functional_system(second_state='finished', process_closed=True, code=0)
        evidence_path = self.root / 'system/fixture-two/scenario-evidence.json'
        evidence = json.loads(evidence_path.read_text())
        self.put('system/fixture-two/scenario-evidence.json', dict(evidence, role_template_sha256='2' * 64))
        observations, errors = read_invocation(path, 'now', [scope])
        self.assertEqual([observation.result for observation in observations], ['pass', 'unknown'])
        self.assertTrue(any('does not match the invoked role template' in error for error in errors))
        result = compose({'run_id': 'now'}, 'dev', [Attempt('now', 'now', observations)], [scope])
        self.assertFalse(result['layer_ok'])

    def test_native_lowercase_system_outcome_is_required_for_positive_coverage(self):
        observations, errors = read_invocation(self.system(), 'now')
        self.assertEqual(errors, [])
        self.assertEqual(observations[0].result, 'pass')
        observations, _ = read_invocation(self.system(outcome='Passed'), 'now')
        self.assertEqual(observations[0].result, 'unknown')
        observations, _ = read_invocation(self.system(code=1, outcome='failed'), 'now')
        self.assertEqual(observations[0].result, 'fail')

    def test_system_early_launch_failure_is_not_cleanup_violation(self):
        teardown = {'schema': 1, 'fixture': {'launch_config': 'failed', 'teardown': {'status': 'ok'}, 'resources': []},
                    'cluster': {'launch': 'not_attempted', 'shutdown': 'not_applicable', 'partial_cleanup': None}}
        self.assertEqual(system_cleanup(teardown), 'ok')
        teardown['fixture']['resources'] = [{'state': 'unsettled'}]
        self.assertEqual(system_cleanup(teardown), 'unknown')
        teardown['fixture']['resources'] = [{'state': 'cleanup_failed'}]
        self.assertEqual(system_cleanup(teardown), 'violation')
        teardown['fixture']['resources'] = []
        teardown['cluster'] = {'launch': 'failed', 'shutdown': 'not_applicable', 'partial_cleanup': 'monitor'}
        self.assertEqual(system_cleanup(teardown), 'unknown')

    def test_pretty_cleanup_summary_confirms_only_partial_monitor_obligation(self):
        summary = {'schema': 1, 'ok': True, 'complete': True, 'registration_closed': True,
                   'records': [], 'errors': [], 'late_registrations': []}
        path = self.root / 'cleanup-summary.json'
        path.write_text(json.dumps(summary, indent=2) + '\n')
        self.assertEqual(read_monitor_cleanup(path), 'ok')
        teardown = {'schema': 1, 'fixture': {'teardown': {'status': 'ok'}, 'resources': []},
                    'cluster': {'launch': 'failed', 'shutdown': 'not_applicable', 'partial_cleanup': 'monitor'}}
        self.assertEqual(system_cleanup(teardown, [read_monitor_cleanup(path)]), 'ok')
        teardown['fixture']['resources'] = [{'state': 'unsettled'}]
        self.assertEqual(system_cleanup(teardown, ['ok']), 'unknown')
        teardown['fixture']['resources'] = [{'state': 'cleanup_failed'}]
        self.assertEqual(system_cleanup(teardown, ['ok']), 'violation')

    def test_monitor_events_require_terminal_schema_and_real_cleanup_result(self):
        path = self.root / 'record.jsonl'
        pending = {'schema': 1, 'event': 'Pending'}
        final = {'schema': 1, 'event': 'Final', 'status_raw': 0, 'startup_error': None,
                 'owner_lost': False, 'errors': [], 'cleanup_complete': True}
        path.write_text(json.dumps(pending) + '\n' + json.dumps(final) + '\n')
        self.assertEqual(read_monitor_cleanup(path), 'ok')
        final['errors'] = ['actual cleanup action failed']
        path.write_text(json.dumps(pending) + '\n' + json.dumps(final) + '\n')
        self.assertEqual(read_monitor_cleanup(path), 'violation')
        path.write_text(json.dumps(final) + '\n')
        self.assertEqual(read_monitor_cleanup(path), 'unknown')

    def test_unknown_system_schema_rejects_positive(self):
        path = self.system()
        self.put('scenario-evidence.json', {'schema_version': 99, 'outcome': 'Passed'})
        observations, errors = read_invocation(path, 'now')
        self.assertTrue(errors)
        self.assertEqual(observations[0].result, 'unknown')
        self.assertFalse(observations[0].record_complete)

    def test_system_evidence_must_belong_to_the_exact_native_scenario(self):
        path = self.system()
        evidence = json.loads((self.root / 'scenario-evidence.json').read_text())
        self.put('scenario-evidence.json', dict(evidence, scenario='another'))
        observations, errors = read_invocation(path, 'now')
        self.assertIn('different native unit', errors[0])
        self.assertEqual(observations[0].result, 'unknown')

    def test_old_system_schema_is_historical_only(self):
        path = self.system()
        evidence = json.loads((self.root / 'scenario-evidence.json').read_text())
        self.put('scenario-evidence.json', dict(evidence, schema_version=5))
        observations, errors = read_invocation(path, 'now')
        self.assertIn('unsupported schema', errors[0])
        self.assertEqual(observations[0].result, 'unknown')

    def test_system_material_proves_exact_template_and_both_envelope_hashes(self):
        for field, changed, expected in (
            ('role_template_dir', '/outside-template', 'does not match the invoked role template'),
            ('role_template_sha256', '2' * 64, 'does not match the invoked role template'),
            ('effective_launch_config_sha256', '2' * 64, 'digest differs'),
            ('effective_launch_config_semantics_sha256', '2' * 64, 'digest differs'),
            ('effective_launch_config', {}, 'differs from embedded scenario evidence'),
        ):
            with self.subTest(field=field):
                path = self.system()
                evidence = json.loads((self.root / 'scenario-evidence.json').read_text())
                self.put('scenario-evidence.json', dict(evidence, **{field: changed}))
                observations, errors = read_invocation(path, 'now')
                self.assertIn(expected, errors[0])
                self.assertEqual(observations[0].result, 'unknown')
                self.assertFalse(observations[0].record_complete)

    def test_system_envelope_must_include_the_native_role_reports(self):
        path = self.system()
        evidence = json.loads((self.root / 'scenario-evidence.json').read_text())
        semantics = evidence['effective_launch_config']['semantics']
        semantics['roles'][1]['effective_config']['roles'][0]['role'] = 'coordinator'
        config = self.put('scenario-effective-launch-config.json', evidence['effective_launch_config'])
        digest = hashlib.sha256(config.read_bytes()).hexdigest()
        self.put('scenario-evidence.json', dict(evidence,
            effective_launch_config_sha256=digest, effective_launch_config_semantics_sha256=digest))
        observations, errors = read_invocation(path, 'now')
        self.assertIn('invalid product effective configuration report for worker', errors[0])
        self.assertEqual(observations[0].result, 'unknown')

    def test_raw_materials_unchanged_and_derived_output_exclusive(self):
        path = self.system()
        paths = list(self.root.rglob('*'))
        before = {str(path): hashlib.sha256(path.read_bytes()).hexdigest() for path in paths if path.is_file()}
        observations, _ = read_invocation(path, 'now')
        scope = Scope('system-scenario:test', ('system-scenario:test',), initial_state='isolated')
        value = compose({'run_id': 'now'}, 'dev', [Attempt('now', 'now', observations, current=True)], [scope])
        output = self.root / 'composition/result.json'
        write_record(output, value)
        with self.assertRaises(FileExistsError):
            write_record(output, value)
        after = {name: hashlib.sha256(Path(name).read_bytes()).hexdigest() for name in before}
        self.assertEqual(before, after)


if __name__ == '__main__':
    unittest.main()
