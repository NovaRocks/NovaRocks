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
"""Impact-selection expectations use manual native declarations and a tiny Git repo."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from verification.select import (changed_paths, domain_intersects, ignored_scope_declarations,
                                 select)
from verification.functional import exact_members, owned_inputs, resolve, validate_declaration


class Selection(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix='verification-select-')
        self.addCleanup(self.temporary.cleanup)
        self.repo = Path(self.temporary.name)
        self.metadata = {'version':1, 'workspace_members':['sql-id','ice-id','server-id'], 'packages':[
            self.package('sql-id','sql-owner','novarocks/sql/planner'),
            self.package('ice-id','ice-owner','novarocks/connector/iceberg'),
            self.package('server-id','server','novarocks-server')]}
        self.stages = {'schema':1,'stages':[
            {'name':'generic','tier':'admission','domain':['**']},
            {'name':'sql-stage','tier':'admission','domain':['novarocks/sql/planner/src/optimizer/**']},
            {'name':'ice-stage','tier':'full','domain':['novarocks/connector/iceberg/**']}]}
        self.rules = {'schema':1,'rules':[
            {'paths':['Cargo.toml','Cargo.lock','.cargo/**'],'action':'broad','reason':'global build input'},
            {'paths':['docs/**'],'action':'documentation','reason':'document review'},
            {'paths':['tools/**'],'action':'declared','reason':'delegate to native declarations'}]}

    def package(self, identity, name, directory, ignored=None, inputs=None):
        return {'id':identity,'name':name,'manifest_path':str(self.repo/directory/'Cargo.toml'),
                'metadata':{'novarocks':{'test':{'runtime-inputs':inputs or [],'env-inputs':[],
                    'ignored':ignored or [{'filter':'test(=heavy_test)','class':'heavy','reason':'external fixture',
                                          'requires':['fixture:external']}]}}}}

    def choose(self, paths):
        return select(paths,self.metadata,self.stages,self.rules,self.repo)

    def names(self, chosen, kind):
        return {value['name'] for value in chosen[kind]}

    def test_direct_mapping_and_native_rdeps_filter(self):
        chosen=self.choose(['novarocks/sql/planner/src/optimizer/rule.rs'])
        self.assertEqual(chosen['packages'],['sql-owner'])
        self.assertEqual(chosen['rust_filterset'],'rdeps(=sql-owner)')
        self.assertTrue(chosen['doctest'])
        self.assertEqual(chosen['gaps'],[])
        self.assertFalse(chosen['broad'])

    def test_workspace_aggregate_is_deferred_before_observations_even_for_broad_selection(self):
        item={'name':'workspace nextest and doctests','tier':'admission','domain':['**']}
        self.stages['stages'].append(item)
        for paths in (['novarocks/sql/planner/src/optimizer/rule.rs'],['Cargo.toml']):
            with self.subTest(paths=paths):
                chosen=self.choose(paths)
                self.assertNotIn(item['name'],self.names(chosen,'stages'))
                deferred=chosen['deferred_stages']
                self.assertEqual(len(deferred),1)
                self.assertEqual(deferred[0]['deferred']['backstop'],'admission')
                self.assertTrue(deferred[0]['deferred']['reason'])
                self.assertTrue(chosen['doctest'])
                self.assertTrue(chosen['rust_filterset'])
                self.assertEqual(self.stages['stages'][-1],item)

    def test_known_sql_corpus_does_not_widen_workspace(self):
        for path in ('tests/sql/correctness/optimizer/sql/new_case.sql',
                     'tests/sql/fixtures/iceberg-delete-applicability/generate.scala'):
            with self.subTest(path=path):
                chosen = self.choose([path])
                self.assertIsNone(chosen['rust_filterset'])
                self.assertEqual(chosen['gaps'], [])
                self.assertNotIn('sql_suites', chosen)
                self.assertNotIn('system_scenarios', chosen)

    def test_unknown_owned_path_widens_only_known_package_domain(self):
        chosen=self.choose(['novarocks/sql/planner/src/new_unmapped/file.rs'])
        self.assertFalse(chosen['broad'])
        self.assertEqual(chosen['packages'],['sql-owner'])
        self.assertEqual(self.names(chosen,'stages'),{'generic','sql-stage'})
        self.assertEqual(chosen['gaps'][0]['owner'],'sql-owner')
        self.assertEqual(chosen['gaps'][0]['expansion'],'package-domain')
        self.assertEqual({entry['package'] for entry in chosen['heavy_ignored']},{'sql-owner'})
        self.assertTrue(any(reason['reason']=='unmapped path widens to the Cargo package domain' for reason in chosen['reasons']))

    def test_global_build_configuration_expands_broadly(self):
        chosen=self.choose(['Cargo.toml'])
        self.assertTrue(chosen['broad'])
        self.assertEqual(chosen['packages'],['ice-owner','server','sql-owner'])
        self.assertEqual(len(chosen['heavy_ignored']),3)
        self.assertEqual(chosen['gaps'],[])

    def test_unowned_path_reports_gap_before_broad_expansion(self):
        chosen=self.choose(['unmapped/root-input.data'])
        self.assertTrue(chosen['broad'])
        self.assertEqual(chosen['gaps'][0]['expansion'],'broad')
        self.assertIsNone(chosen['gaps'][0]['owner'])

    def test_declared_rule_without_actual_mapping_cannot_hide_gap(self):
        chosen=self.choose(['tools/unmapped-tool.py'])
        self.assertTrue(chosen['broad'])
        self.assertEqual(chosen['gaps'][0]['path'],'tools/unmapped-tool.py')

    def test_document_review_rule_does_not_select_unrelated_heavy(self):
        chosen=self.choose(['docs/new-note.md'])
        self.assertFalse(chosen['broad'])
        self.assertEqual(chosen['packages'],[])
        self.assertEqual(chosen['heavy_ignored'],[])
        self.assertEqual(chosen['gaps'],[])

    def test_deployable_role_examples_use_document_review_without_masking_other_inputs(self):
        repository = Path(__file__).resolve().parents[3]
        rules = json.loads((repository / 'tools/ci/verification/impact-rules.json').read_text())
        self.rules = rules
        chosen = self.choose(['novarocks-coordinator.example/config.properties', 'novarocks-worker.example/node.properties'])
        self.assertFalse(chosen['broad'])
        self.assertEqual(chosen['gaps'], [])
        self.assertEqual(chosen['packages'], [])
        unknown = self.choose(['unregistered-deployment.toml.example'])
        self.assertTrue(unknown['broad'])
        self.assertEqual(unknown['gaps'][0]['path'], 'unregistered-deployment.toml.example')
        global_build = self.choose(['Cargo.toml'])
        self.assertTrue(global_build['broad'])
        self.assertEqual(global_build['gaps'], [])

    def test_declared_runtime_input_selects_its_rust_consumer(self):
        self.metadata['packages'][0]['metadata']['novarocks']['test']['runtime-inputs']=['tests/sql/correctness/**/*.sql']
        chosen=self.choose(['tests/sql/correctness/optimizer/sql/new_case.sql'])
        self.assertEqual(chosen['packages'],['sql-owner'])
        self.assertEqual(chosen['rust_filterset'],'rdeps(=sql-owner)')
        self.assertTrue(any(reason['reason'].startswith('declared runtime input') for reason in chosen['reasons']))

    def test_root_agent_guides_use_document_review_without_masking_unknown_inputs(self):
        repository = Path(__file__).resolve().parents[3]
        self.rules = json.loads((repository / 'tools/ci/verification/impact-rules.json').read_text())
        for path in ('AGENTS.md', 'CLAUDE.md'):
            with self.subTest(path=path):
                chosen = self.choose([path])
                self.assertFalse(chosen['broad'])
                self.assertEqual(chosen['gaps'], [])
                self.assertEqual(chosen['packages'], [])
        unknown = self.choose(['unregistered-root-guidance.md'])
        self.assertTrue(unknown['broad'])
        self.assertEqual(unknown['gaps'][0]['path'], 'unregistered-root-guidance.md')

    def test_documented_agent_guide_still_selects_a_declared_executable_consumer(self):
        repository = Path(__file__).resolve().parents[3]
        self.rules = json.loads((repository / 'tools/ci/verification/impact-rules.json').read_text())
        self.metadata['packages'][0]['metadata']['novarocks']['test']['runtime-inputs'] = ['AGENTS.md']
        self.stages['stages'].append({'name':'guide-consumer','tier':'admission','domain':['AGENTS.md']})
        chosen = self.choose(['AGENTS.md'])
        self.assertFalse(chosen['broad'])
        self.assertEqual(chosen['gaps'], [])
        self.assertEqual(chosen['packages'], ['sql-owner'])
        self.assertEqual(chosen['rust_filterset'], 'rdeps(=sql-owner)')
        self.assertIn('guide-consumer', self.names(chosen, 'stages'))

    def test_agent_navigation_does_not_narrow_shared_wire_contract_selection(self):
        repository = Path(__file__).resolve().parents[3]
        self.rules = json.loads((repository / 'tools/ci/verification/impact-rules.json').read_text())
        for path in ('novarocks/connector/api/src/connector/write_stack/relation.rs',
                     'novarocks/execution/plan-codec/src/physical_summary_v2.rs'):
            with self.subTest(path=path):
                wire = self.choose([path])
                combined = self.choose(['AGENTS.md', 'CLAUDE.md', path])
                self.assertTrue(combined['broad'])
                self.assertEqual(combined['gaps'], [])
                for key in ('packages', 'rust_filterset', 'stages'):
                    self.assertEqual(combined[key], wire[key])

    def test_heavy_scope_declarations_preserve_native_identity_authority(self):
        self.metadata['packages'][0]['metadata']['novarocks']['test']['ignored'] += [
            {'filter':'test(=child_helper)','class':'helper','reason':'owned by outer test'},
            {'filter':'test(=recorder)','class':'manual','reason':'manual recorder'}]
        records=ignored_scope_declarations(self.metadata)
        heavy=[record for record in records if record['validation_unit']]
        self.assertEqual(len(heavy),3)
        self.assertTrue(all(record['kind']=='rust-test' and record['tier']=='heavy' and record['mode']=='default' for record in heavy))
        self.assertTrue(all('package(=' in record['filterset'] for record in records))
        self.assertTrue(all('unit' not in record for record in records))
        chosen=self.choose(['novarocks/sql/planner/src/optimizer/rule.rs'])
        self.assertEqual(len(chosen['heavy_ignored']),1)
        self.assertEqual(chosen['heavy_ignored_summary_basis'],'direct-owner')
        self.assertTrue(chosen['heavy_ignored_requires_native_resolution'])

    def test_nested_cargo_owner_is_most_specific(self):
        self.metadata['workspace_members'].append('connector-parent-id')
        self.metadata['packages'].append(self.package('connector-parent-id','connector-parent','novarocks/connector'))
        chosen=self.choose(['novarocks/connector/iceberg/src/new.rs'])
        self.assertEqual(chosen['packages'],['ice-owner'])
        self.assertFalse(chosen['broad'])

    def test_domain_intersection_understands_globbed_package_names(self):
        self.assertTrue(domain_intersects('novarocks/sql/planner',['novarocks/sql/planner/src/optimizer/**']))
        self.assertTrue(domain_intersects('novarocks/execution/plan-codec',['novarocks/*-codec/src/**']))
        self.assertFalse(domain_intersects('novarocks/execution/kernel',['novarocks/*-codec/src/**']))
        self.assertFalse(domain_intersects('novarocks/sql/planner',['novarocks/connector/iceberg/**']))

    def test_input_order_and_duplicates_do_not_change_selection(self):
        a='novarocks/sql/planner/src/optimizer/rule.rs'
        b='novarocks/connector/iceberg/src/reader.rs'
        self.assertEqual(self.choose([a,b]),self.choose([b,a,a]))

    def test_changed_paths_keeps_both_rename_owners_and_untracked_content(self):
        def git(*args):
            return subprocess.check_output(['git']+list(args),cwd=self.repo,text=True).strip()
        git('init','-q')
        git('config','user.name','Selection Fixture')
        git('config','user.email','selection@example.invalid')
        source=self.repo/'old-package/file.rs';source.parent.mkdir();source.write_text('unchanged content\n')
        git('add','-A');git('commit','-qm','Add input fixture')
        base=git('rev-parse','HEAD')
        destination=self.repo/'new-package/file.rs';destination.parent.mkdir();source.rename(destination)
        git('add','-A')
        (self.repo/'new-untracked.data').write_text('input\n')
        paths=changed_paths(self.repo,base)
        self.assertEqual(paths,['new-package/file.rs','new-untracked.data','old-package/file.rs'])



class FunctionalSelection(unittest.TestCase):
    manifest = 'tests/sql/correctness/a/suite.toml'
    golden = 'tests/sql/correctness/a/result/u.result'
    member = 'sql-case:a/u'

    def listings(self, cases=('u',)):
        return ({'suites': [{'name': 'a', 'cases': [{
            'case': case,
            'id': f'sql-case:a/{case}',
            'owned_inputs': [
                {'path': f'tests/sql/correctness/a/result/{case}.result', 'kind': 'member'},
                {'path': self.manifest, 'kind': 'container'},
            ],
        } for case in cases]}]}, {'scenarios': []})

    def test_deleted_native_golden_is_still_a_member_input(self):
        owners = owned_inputs(*self.listings())
        result = exact_members([self.golden], owners, [])
        self.assertEqual(list(result['sql']), [self.member])
        self.assertEqual(result['sql'][self.member][0]['path'], self.golden)
        self.assertEqual(result['system'], {})

    def test_container_use_stays_fixed_with_one_or_multiple_surviving_members(self):
        for cases in (('u',), ('u', 'v')):
            with self.subTest(cases=cases):
                owners = owned_inputs(*self.listings(cases))
                with self.assertRaisesRegex(ValueError, 'requires an explanation'):
                    exact_members([self.manifest], owners, [])
                for members, expected in (
                    ('all', {f'sql-case:a/{case}' for case in cases}),
                    ([self.member], {self.member}),
                    ([], set()),
                ):
                    explained = [{'path': self.manifest, 'members': members,
                                  'reason': 'Exercise the actual changed configuration'}]
                    result = exact_members([self.manifest], owners, explained)
                    self.assertEqual(set(result['sql']), expected)

    def test_wrong_container_path_or_member_is_refused(self):
        owners = owned_inputs(*self.listings())
        for paths, path, members, error in (
            ([], self.manifest, [], 'absent from the diff'),
            ([self.golden], self.golden, [], 'not a target native container'),
            ([self.manifest], self.manifest, ['sql-case:another/u'], 'do not belong'),
        ):
            with self.subTest(error=error), self.assertRaisesRegex(ValueError, error):
                exact_members(paths, owners, [{'path': path, 'members': members, 'reason': 'Changed'}])

    def test_feature_expands_across_sides_and_keeps_exact_members(self):
        declaration = validate_declaration({
            'version': 1, 'features': [{'id': 'limit', 'kind': 'behavior', 'reason': 'Test LIMIT behavior'}],
            'inputs': [],
        })
        sql, system = self.listings()
        system['scenarios'].append({'name': 'limit/gather', 'id': 'system-scenario:limit/gather',
                                    'owned_inputs': []})

        def filtered(side, arguments):
            if side == 'sql':
                self.assertEqual(arguments, ['--feature', 'limit', '--member', self.member])
                return {'selection': {'members': [{'id': self.member, 'reasons': [], 'explicit': True}],
                                      'paused': [], 'empty': [{'feature': 'limit', 'reason': 'no members'}]}}
            self.assertEqual(arguments, ['--feature', 'limit'])
            return {'selection': {'members': [{'id': 'system-scenario:limit/gather', 'explicit': False,
                                               'reasons': [{'feature': 'limit', 'role': 'primary'}]}],
                                  'paused': [], 'empty': []},
                    'batch_requirements': [{'launch_profile': 'fault-scenario',
                                            'members': ['system-scenario:limit/gather']}]}

        sides, recognized = resolve([self.golden], declaration, sql, system, filtered)
        self.assertIn(self.golden, recognized)
        self.assertTrue(sides['sql']['members'][0]['active'])
        self.assertEqual(sides['sql']['members'][0]['input_reasons'][0]['kind'], 'member')
        self.assertTrue(sides['system']['members'][0]['active'])
        with self.assertRaisesRegex(ValueError, 'no active native members'):
            resolve([self.golden], declaration, sql, system,
                    lambda side, argv: filtered('sql', ['--feature', 'limit', '--member', self.member])
                    if side == 'sql' else {'selection': {'members': [], 'paused': [], 'empty': []}})

    def test_declaration_requires_a_reason_when_features_are_empty(self):
        with self.assertRaisesRegex(ValueError, 'workspace_evidence'):
            validate_declaration({'version': 1, 'features': [], 'inputs': []})
        result = validate_declaration({'version': 1, 'features': [], 'inputs': [],
                                       'workspace_evidence': 'Run the selector unit tests'})
        self.assertEqual(result['features'], [])

if __name__=='__main__':
    unittest.main()
