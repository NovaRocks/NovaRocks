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
"""Boundaries of development orchestration; native outputs remain the oracle."""
import copy
from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from verification import cli, run, run_store
from verification.model import Attempt, Observation, Scope, UnitKey


def put(path,value):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    path.write_text(json.dumps(value,indent=2)+'\n')
    return path


def rust_batch(root, *, attempt=None, run_id="run", inputs=None, binary="p", name="regular"):
    attempt = attempt or root.parent
    inputs = inputs or root / "inputs"
    if not (inputs / "test-artifacts.json").exists():
        put(inputs / "prepared.json", {"schema": 2, "profile": "default"})
        put(inputs / "test-artifacts.json", {"schema": 2, "binaries": {
            binary: {"path": sys.executable}}})
    put(root / "selected-tests.json", {"rust-suites": {binary: {"testcases": {
        name: {"filter-match": {"status": "matches"}}}}}})
    (root / "tool-config.toml").write_text('[store]\ndir = "/private/materials"\n')
    put(root/'rust-run/cleanup-summary.json',{'schema':1,'registration_closed':True,
        'complete':True,'ok':True,'records':[],'errors':[]})
    junit = root / 'nextest/default/junit.xml'
    junit.parent.mkdir(parents=True)
    junit.write_text('<testsuites><testsuite name="'+binary+'"><testcase name="'+name
                    +'" classname="'+binary+'"/></testsuite></testsuites>')
    put(root / 'execution-index.json', {'schema': 2, 'run_id': run_id, 'attempt_id': attempt.name,
        'batch_id': root.name, 'complete': False, 'stages': {'nextest': {
            'started': True, 'returncode': 0, 'errors': []}},
        'materials': {'inputs': str(inputs), 'selection': 'selected-tests.json',
            'test_bindings': str(inputs / "test-artifacts.json"), 'tool_config': 'tool-config.toml',
            'junit': {'path':'nextest/default/junit.xml','complete':True},
            'rust_cleanup': 'rust-run/cleanup-summary.json'}})


def invocation(attempt, name, kind, **details):
    return put(attempt / "invocations" / (name + ".json"), {
        "schema": 2, "run_id": details.pop("run_id", attempt.name), "attempt_id": attempt.name,
        "invocation_id": name, "kind": kind, "seq": 1,
        "platform": {"system": "Linux", "machine": "x86_64"}, **details,
    })


class Run(unittest.TestCase):
    def test_java_and_docker_are_deferred_while_binary_path_is_checked(self):
        probe=mock.Mock(side_effect=AssertionError('must execute the selected owner without a preflight'))
        requirements=['toolchain:java','fixture:docker','binary:novarocks']
        checks=run.requirement_checks(requirements,{},self.native,probe)
        self.assertTrue(all(check['ok'] for check in checks))
        self.assertTrue(all('delegated' in check['basis'] for check in checks[:2]))
        self.native['receipt']['novarocks']['path']=str(self.base/'unavailable-program')
        checks=run.requirement_checks(requirements,{},self.native,probe)
        self.assertFalse(checks[-1]['ok'])
        probe.assert_not_called()

    def test_cli_direct_module_and_shell_entrypoints_start_from_another_directory(self):
        ci=Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory(prefix='verification-cli-') as directory:
            commands=[([sys.executable,str(ci/'verification/cli.py'),'--help'],directory),
                      ([sys.executable,'-m','verification.cli','--help'],str(ci)),
                      (['bash',str(ci/'dev-verify.sh'),'--help'],directory)]
            for argv,cwd in commands:
                with self.subTest(argv=argv):
                    result=subprocess.run(argv,cwd=cwd,text=True,capture_output=True,timeout=15)
                    self.assertEqual(result.returncode,0,result.stderr)
                    self.assertIn('check-declarations',result.stdout)
                    self.assertEqual(result.stderr,'')

    def setUp(self):
        self.temporary=tempfile.TemporaryDirectory(prefix='verification-run-')
        self.addCleanup(self.temporary.cleanup)
        self.base=Path(self.temporary.name).resolve()
        self.repo=self.base/'repo';self.repo.mkdir()
        for argv in (['git','init','-q'],['git','-c','user.name=Fixture','-c','user.email=fixture@example.invalid','commit','--allow-empty','-qm','fixture']):
            subprocess.run(argv,cwd=self.repo,check=True)
        self.inputs=self.base/'prepared/inputs';self.inputs.mkdir(parents=True)
        self.metadata={'version':1,'workspace_members':['p'], 'packages':[{
            'id':'p','name':'pkg','manifest_path':str(self.repo/'Cargo.toml'),
            'metadata':{'novarocks':{'test':{'runtime-inputs':[],'env-inputs':[],'ignored':[]}}}}]}
        self.native={'repo':str(self.repo),'metadata':self.metadata,'sql':{'schema':1,'suites':[]},'system':{'schema':1,'scenarios':[]},
            'stages':{'schema':1,'stages':[]},'inputs':str(self.inputs),'receipt':{'novarocks':{'path':sys.executable}}}
        put(self.inputs/'test-artifacts.json',{'schema':2,'binaries':{'p':{'path':sys.executable,'package-id':'p','binary-name':'pkg'}}})
        put(self.inputs/'cargo-metadata.json',self.metadata)
        put(self.inputs/'prepared.json',{'schema':2,'profile':'default','nextest_version':'fixture',
            'cwd':str(self.repo),'list_argv':['native-nextest','nextest','list','--message-format','json']})
        (self.inputs/'nextest.toml').write_text('[profile.default]\n')
        self.chosen={'rust_filterset':None,'doctest':False,'sql_cases':[],'system_scenarios':[],'stages':[], 'functional_verification':{}}
        template = self.repo / run.DEFAULT_SYSTEM_ROLE_TEMPLATE_DIR
        (template / 'fe').mkdir(parents=True)
        (template / 'be').mkdir()
        self.native['settings'] = {'nextest_profile': 'default', 'sql_config': 'fixture.toml',
            'sql_arguments': ['--mode', 'verify', '--cluster-mode', 'cross-process', '--cluster-size', '3'],
            'system_role_template_dir': str(template),
            'system_role_template_sha256': run.identity_snapshot.role_template_digest(template),
            'system_arguments': ['--cluster-size', '3', '--timeout-secs', '900'],
            'fixture_budget_secs': 120,
            'fixture_parent_environment': {key: None for key in run.FIXTURE_PARENT_INPUTS}}
        self.native['stage_specs'] = {}
        self.target = {'run_id': 'run', 'inputs': str(self.inputs), 'adopted_preparation': False,
                       'source_start': run.identity_snapshot.source_snapshot(self.repo)}

    def execute(self, root, native, chosen, scopes, pending=None):
        prior = run.compose_root(root, scopes, self.target) if pending is not None else None
        return run.execute(self.repo, root, native, chosen, scopes, self.target, pending, prior)

    def select_attempt(self, attempt, run_id="run"):
        return put(attempt / "selection.json", {"schema": 2, "run_id": run_id,
                                               "attempt_id": attempt.name})

    def scope(self,kind,native,tier='regular',selected=True):
        unit=UnitKey(kind,native)
        return Scope(str(unit), (unit,), initial_state='isolated', selected=selected, tier=tier)

    def test_exclusive_attempts_and_native_preparation_has_no_positional_filter(self):
        self.assertNotEqual(run.exclusive(self.base),run.exclusive(self.base))
        with mock.patch.object(run.subprocess,'run',return_value=subprocess.CompletedProcess([],0)) as command:
            run.prepare(self.repo,self.base)
        argv=command.call_args[0][0]
        self.assertNotIn('list',argv)

    def test_native_enumeration_uses_the_prepared_prefix_and_explicit_filter(self):
        with mock.patch.object(run.subprocess,'check_output',return_value='{"rust-suites":{}}') as command:
            run.native_list(self.inputs,'rdeps(=pkg)','all')
        argv=command.call_args[0][0]
        self.assertNotIn('narrow-name',argv);self.assertNotIn('--partition',argv);self.assertNotIn('old',argv)
        self.assertEqual(argv[-4:],['-E','rdeps(=pkg)','--run-ignored','all'])
        self.assertEqual(command.call_args[1]['cwd'],str(self.repo))

    def test_native_ignored_rules_add_heavy_and_remove_helpers(self):
        declaration=self.metadata['packages'][0]['metadata']['novarocks']['test']
        declaration['ignored']=[{'filter':'test(=heavy)','class':'heavy','requires':['binary:novarocks'],'reason':'server'},
                                {'filter':'test(=helper)','class':'helper','reason':'nested helper'},
                                {'filter':'test(=manual)','class':'manual','reason':'recorder'}]
        put(self.inputs/'cargo-metadata.json',self.metadata)
        listing={'rust-suites':{'p':{'testcases':{name:{'ignored':name!='regular','filter-match':{'status':'matches'}} for name in ('regular','heavy','helper','manual')}}}}
        def native(inputs,expression=None,ignored=None):
            value=copy.deepcopy(listing)
            if expression and expression!='rdeps(=pkg)':
                name=next(name for name in ('heavy','helper','manual') if 'test(='+name+')' in expression)
                for key,case in value['rust-suites']['p']['testcases'].items():case['filter-match']['status']='matches' if key==name else 'mismatch'
            return value
        chosen=dict(self.chosen,rust_filterset='rdeps(=pkg)',doctest=True)
        with mock.patch.object(run,'native_list',side_effect=native):scopes=run.scopes(self.repo,self.native,chosen)
        by_key={scope.key:scope for scope in scopes}
        self.assertIn('rust-test:p::regular',by_key);self.assertIn('rust-test:p::heavy',by_key)
        self.assertNotIn('rust-test:p::helper',by_key);self.assertNotIn('rust-test:p::manual',by_key)
        self.assertEqual(by_key['rust-test:p::heavy'].tier,'heavy')
        self.assertTrue(by_key['rust-test:p::heavy'].selected)
        self.assertEqual(chosen['resolved_heavy_ignored'][0]['unit'],'rust-test:p::heavy')

    def test_resume_only_executes_unmet_regular_scopes_and_retains_inventory(self):
        regular=self.scope('rust-test','p::regular');satisfied=self.scope('rust-test','p::done')
        unselected=self.scope('stage','unaffected',selected=False)
        with mock.patch.object(run,'_rust_batch',return_value=0) as batch:
            value,path,attempt=self.execute(self.base/'verification',self.native,self.chosen,[regular,satisfied,unselected],{regular.key})
        expression=batch.call_args[0][3]
        self.assertIn('test(=regular)',expression);self.assertNotIn('test(=done)',expression)
        selection=json.loads((attempt/'selection.json').read_text())
        self.assertEqual(selection['executed_scope_keys'],[regular.key])
        self.assertEqual(selection['unselected_obligations'][0]['backstop'],'admission verification')
        self.assertTrue((attempt/'source-start.json').is_file());self.assertTrue((attempt/'source-end.json').is_file())
        self.assertFalse(value['layer_ok'],'a mocked command exit without native evidence is never positive coverage')

    def test_heavy_uses_ignored_only_and_missing_prerequisite_remains_not_run(self):
        heavy=self.scope('rust-test','p::heavy',tier='heavy')
        self.native['ignored_units']={heavy.key:{'class':'heavy','requires':['binary:novarocks']}}
        with mock.patch.object(run,'_rust_batch',return_value=0) as batch:
            value,_,attempt=self.execute(self.base/'available',self.native,self.chosen,[heavy])
        self.assertTrue(batch.call_args[1]['ignored']);self.assertIn('test(=heavy)',batch.call_args[0][3])
        self.assertTrue(list(attempt.glob('prerequisites/*.json')));self.assertFalse(value['layer_ok'])
        self.native['ignored_units'][heavy.key]['requires']=['unsupported:external']
        with mock.patch.object(run,'_rust_batch',return_value=0) as batch:
            value,_,attempt=self.execute(self.base/'missing',self.native,self.chosen,[heavy])
        batch.assert_not_called();self.assertFalse(value['layer_ok'])
        self.assertTrue(json.loads((attempt/'execution.json').read_text())['errors'])

    def test_java_owner_cleanup_retains_original_native_material_failures(self):
        owner_ok={'command_returned':True,'cleanup':{'summary':'ok'}}
        cases=[
            ('missing-owner','violation',None,'violation'),
            ('unfinished-owner','violation',{'command_returned':False,'cleanup':{'summary':'unknown'}},'violation'),
            ('native-unknown','unknown',owner_ok,'unknown'),
            ('native-violation','violation',owner_ok,'violation'),
            ('owner-violation','ok',{'command_returned':True,'cleanup':{'summary':'violation'}},'violation'),
            ('both-ok','ok',owner_ok,'ok'),
        ]
        for label,native_cleanup,owner,expected in cases:
            with self.subTest(case=label):
                root=self.base/label
                batch=root/'rust-heavy-java-rest'
                rust_batch(batch, run_id=root.name)
                scope=self.scope('rust-test','p::regular')
                if native_cleanup == 'violation':
                    put(batch/'rust-run/cleanup-summary.json',
                        {'schema':1,'complete':True,'ok':False,'records':[],
                         'errors':['original native cleanup failure']})
                elif native_cleanup == 'unknown':
                    put(batch/'rust-run/cleanup-summary.json',
                        {'schema':1,'complete':False,'ok':False,'records':[],'errors':[]})
                native,errors=run.read_rust(batch,root.name,[scope])
                self.assertEqual(errors,[])
                native=[item for item in native if item.unit == scope.units[0]]
                self.assertEqual(len(native),1)
                self.assertEqual(native[0].cleanup,native_cleanup)
                if owner is not None:
                    put(root/'java-rest-inputs/owner-result.json',owner)
                observed=[item for item in run.owned_attempt(root,[scope]).observations
                          if item.unit == scope.units[0]]
                self.assertEqual(len(observed),1)
                self.assertEqual(observed[0].cleanup,expected)
                self.assertEqual(observed[0].detail['native_cleanup'],native_cleanup)
                owner_status=observed[0].detail['java_rest_owner_cleanup']
                self.assertEqual(owner_status['summary'],owner['cleanup']['summary'] if owner else 'unknown')
                self.assertEqual(owner_status['command_returned'],owner['command_returned'] if owner else None)
                self.assertEqual(Path(observed[0].detail['java_rest_owner_result']),
                                 (root/'java-rest-inputs/owner-result.json').resolve())

    def test_workspace_stage_runs_full_native_command_and_imports_its_batch(self):
        stage=self.scope('stage','workspace nextest and doctests')
        regular=self.scope('rust-test','p::regular')
        item={'name':'workspace nextest and doctests','tier':'admission'}
        chosen=dict(self.chosen,stages=[item])
        self.native['stage_specs'][item['name']] = {'native_command': ['native-batch']}
        def invoked(root,repo,kind,name,units,argv,spec,materials,environment):
            self.assertIn('--run-stage',argv)
            self.assertEqual(argv[argv.index('--run-stage')+1],item['name'])
            self.assertIn('execution_index',materials)
            rust_batch(Path(materials['execution_index']).parent, attempt=Path(root), inputs=self.inputs)
            invocation(root, '0001-stage', 'stage', run_id='run', units=[], materials=materials,
                       exit={'code':0}, ended_at='now', cleanup={'source':'none','summary':'ok','refs':[]})
            return 0
        with mock.patch.object(run,'invoke',side_effect=invoked),mock.patch.object(run,'stage_spec',return_value={'env_inputs':[]}),mock.patch.object(run,'_rust_batch') as narrowed:
            _,_,attempt=self.execute(self.base/'workspace',self.native,chosen,[stage,regular])
        narrowed.assert_not_called()
        native=run.owned_attempt(attempt,[regular],run_id='run')
        self.assertTrue(any(obs.unit==regular.units[0] and obs.result=='pass' for obs in native.observations))

    def test_formal_scopes_use_member_eligibility_in_a_mixed_suite(self):
        declarations = {'suites': [{'name': 'mixed', 'cases': [
            {'id': 'sql-case:mixed/default', 'explicit_only': False},
            {'id': 'sql-case:mixed/heavy', 'explicit_only': True},
        ]}]}
        scopes = run.sql_scopes(declarations, {'mixed'})
        self.assertEqual(
            [(scope.tier, tuple(str(unit) for unit in scope.units)) for scope in scopes],
            [('regular', ('sql-case:mixed/default',)), ('heavy', ('sql-case:mixed/heavy',))],
        )
        self.assertEqual(len({scope.key for scope in scopes}), 2)

    def test_sql_mixed_profiles_use_one_native_invocation_and_one_budget(self):
        self.native['receipt']['novarocks-sql-test'] = {'path': sys.executable}
        members = ('sql-case:fixture-suite/recover', 'sql-case:dataset/q2')
        scopes = [Scope('functional:sql', members)]
        chosen = dict(self.chosen, sql_cases=[
            {'id': members[0], 'conditions': {'env_inputs': [{'name': 'ROLE', 'kind': 'value'}]}},
            {'id': members[1], 'conditions': {'env_inputs': [{'name': 'CATALOG', 'kind': 'file-content'}]}},
        ], functional_verification={'sql': {
            'arguments': ['--feature', 'query.recovery', '--member', members[1]],
            'batch_requirements': [{'profile': 'fault-scenario'}, {'profile': 'performance'}]}})
        real_command = subprocess.run

        def preflight(argv, *args, **kwargs):
            if '--check-run-inputs' in argv:
                return subprocess.CompletedProcess(argv, 0, '', '')
            return real_command(argv, *args, **kwargs)

        with mock.patch.object(run, 'invoke', return_value=0) as invoked, \
             mock.patch.object(run.subprocess, 'run', side_effect=preflight):
            value, _, _ = self.execute(self.base / 'mixed', self.native, chosen, scopes)
        invoked.assert_called_once()
        name, units, argv, spec = invoked.call_args.args[3:7]
        self.assertEqual(name, 'sql')
        self.assertEqual(tuple(str(unit) for unit in units), members)
        self.assertIn('--feature', argv)
        self.assertEqual(argv[argv.index('--member') + 1], members[1])
        self.assertEqual(argv[argv.index('--fixture-budget-secs') + 1], '120')
        self.assertEqual(argv[argv.index('--cluster-mode') + 1], 'cross-process')
        self.assertNotIn('--cluster-launch-profile', argv)
        self.assertNotIn('--suite', argv)
        self.assertNotIn('-j', argv)
        self.assertEqual({item['name'] for item in spec['env_inputs']}, {'ROLE', 'CATALOG'})
        self.assertEqual(spec['batch_requirements'], chosen['functional_verification']['sql']['batch_requirements'])
        self.assertFalse(value['layer_ok'], 'mocked command exit is not native positive evidence')

    def test_both_sides_preflight_before_any_side_or_workspace_stage_runs(self):
        self.native['receipt'].update({program: {'path': sys.executable} for program in run.RUNNERS.values()})
        chosen = dict(self.chosen, functional_verification={
            side: {'arguments': ['--feature', 'limit'], 'batch_requirements': []}
            for side in ('sql', 'system')})
        scopes = [Scope('functional:sql', ('sql-case:s/c',)),
                  Scope('functional:system', ('system-scenario:fixture/one',)),
                  self.scope('stage', 'guard')]
        called = []
        real_command = subprocess.run

        def preflight(argv, *args, **kwargs):
            if '--check-run-inputs' in argv:
                called.append('system' if '--binary' in argv else 'sql')
                if '--binary' in argv:
                    return subprocess.CompletedProcess(argv, 2, '', 'fixture configuration is missing')
                return subprocess.CompletedProcess(argv, 0, '', '')
            return real_command(argv, *args, **kwargs)

        with mock.patch.object(run, 'invoke') as perform, \
             mock.patch.object(run.subprocess, 'run', side_effect=preflight):
            value, _, attempt = self.execute(self.base / 'bad-config', self.native, chosen, scopes)
        perform.assert_not_called()
        self.assertEqual(called, ['sql', 'system'])
        self.assertFalse(value['layer_ok'])
        self.assertEqual(value['execution_errors'][0]['name'], 'system')
        self.assertIn('configuration', value['execution_errors'][0]['error'])
        self.assertTrue((attempt / 'functional-preflight.json').exists())

    def test_doctest_only_gap_does_not_secretly_rerun_satisfied_tests(self):
        doc=self.scope('rust-doctest','workspace')
        with mock.patch.object(run,'_rust_batch') as batch:
            result,_,attempt=self.execute(self.base/'docs',self.native,self.chosen,[doc])
        batch.assert_not_called();self.assertFalse(result['layer_ok'])
        gap=json.loads((attempt/'doctest-only-gap.json').read_text())
        self.assertEqual(gap['status'],'not_run')
        self.assertIsNone(json.loads((attempt/'selection.json').read_text())['resume_exception'])

    def test_regular_filter_compresses_full_native_binary_and_checks_membership(self):
        listing={'rust-suites':{'p':{'testcases':{name:{'ignored':False,'filter-match':{'status':'matches'}}
                    for name in ('regular','done')}}}}
        listing['rust-suites']['p']['testcases']['helper']={'ignored':True,'filter-match':{'status':'mismatch'}}
        bindings=json.loads((self.inputs/'test-artifacts.json').read_text())['binaries']
        metadata={'p':self.metadata['packages'][0]}
        all_scopes=[self.scope('rust-test','p::'+name) for name in ('regular','done')]
        expression = run._regular_expression(all_scopes, bindings, metadata, listing)
        self.assertEqual(expression, '(package(=pkg) & binary(=pkg))')
        expression = run._regular_expression(all_scopes[:1], bindings, metadata, listing)
        self.assertIn('test(=regular)',expression);self.assertNotIn('test(=done)',expression)

    def test_native_lib_module_prefix_is_not_guessed_as_an_integration_binary(self):
        bindings={'p':{'package-id':'p','binary-name':'lib'},'p::exec':{'package-id':'p','binary-name':'exec'}}
        listing={'rust-suites':{'p':{'testcases':{'exec::module::check':{'ignored':False}}},
                               'p::exec':{'testcases':{'different_check':{'ignored':False}}}}}
        value=self.scope('rust-test','p::exec::module::check')
        expression=run._rust_expression(value,bindings,{'p':self.metadata['packages'][0]},listing)
        self.assertIn('binary(=lib)',expression)
        self.assertIn('test(=exec::module::check)',expression)
        with self.assertRaisesRegex(ValueError,'no unique'):
            run._rust_expression(value,bindings,{'p':self.metadata['packages'][0]})
        listing['rust-suites']['p::exec']['testcases']['module::check']={'ignored':False}
        with self.assertRaisesRegex(ValueError,'no unique'):
            run._rust_expression(value,bindings,{'p':self.metadata['packages'][0]},listing)

    def test_repeated_or_heavy_unit_requires_unique_native_selector(self):
        bindings={key:{'package-id':'p','binary-name':'same'} for key in ('p::one','p::two')}
        listing={'rust-suites':{key:{'testcases':{'check':{'ignored':False}}} for key in bindings}}
        value=self.scope('rust-test','p::one::check')
        self.assertEqual(run._rust_binding(value,bindings,listing),('p::one','check'))
        with self.assertRaisesRegex(ValueError,'selector is not unique'):
            run._rust_expression(value,bindings,{'p':self.metadata['packages'][0]},listing)

    def test_large_complete_regular_binary_filter_has_bounded_argv(self):
        names=['parser::session::case_%05d'%n for n in range(13228)]
        listing={'rust-suites':{'p':{'testcases':{name:{'ignored':False,'filter-match':{'status':'matches'}} for name in names}}}}
        values=[self.scope('rust-test','p::'+name) for name in names]
        bindings=json.loads((self.inputs/'test-artifacts.json').read_text())['binaries']
        expression = run._regular_expression(values, bindings, {'p': self.metadata['packages'][0]}, listing)
        self.assertLess(len(expression.encode()), 128)

    def test_large_partial_regular_binaries_use_bounded_exact_complements(self):
        bindings = {}
        metadata = {}
        listing = {'rust-suites': {}}
        values = []
        wanted = set()
        clauses = []
        for binary, size, omitted in (('p0', 2277, 1), ('p1', 1874, 1),
                                      ('p2', 2718, 2), ('p3', 3293, 6)):
            names = ['parser::session::case_%05d' % n for n in range(size)]
            excluded = set(names[:omitted])
            bindings[binary] = {'package-id': binary, 'binary-name': binary}
            metadata[binary] = {'name': binary}
            listing['rust-suites'][binary] = {'testcases': {
                name: {'ignored': False, 'filter-match': {'status': 'matches'}} for name in names}}
            listing['rust-suites'][binary]['testcases']['helper'] = {
                'ignored': True, 'filter-match': {'status': 'mismatch'}}
            for name in names[omitted:]:
                value = self.scope('rust-test', binary+'::'+name)
                values.append(value)
                wanted.add(value.key)
            clauses.append('(package(={0}) & binary(={0}) & not ({1}))'.format(
                binary, ' | '.join('test(={})'.format(name) for name in sorted(excluded))))
        expression = run._regular_expression(values, bindings, metadata, listing)
        self.assertEqual(expression, ' | '.join(clauses))
        self.assertLess(len(expression.encode()), 4096)

    def test_regular_binary_compression_keeps_prefix_ambiguity_guard(self):
        bindings = {'p': {'package-id': 'p', 'binary-name': 'lib'},
                    'p::exec': {'package-id': 'p', 'binary-name': 'exec'}}
        listing = {'rust-suites': {
            'p': {'testcases': {'exec::module::check': {'ignored': False}}},
            'p::exec': {'testcases': {'different_check': {'ignored': False}}}}}
        value = self.scope('rust-test', 'p::exec::module::check')
        metadata = {'p': self.metadata['packages'][0]}
        expression = run._regular_expression([value], bindings, metadata, listing)
        self.assertEqual(expression, '(package(=pkg) & binary(=lib))')
        listing['rust-suites']['p::exec']['testcases']['module::check'] = {'ignored': False}
        with self.assertRaisesRegex(ValueError, 'no unique'):
            run._regular_expression([value], bindings, metadata, listing)

    def test_native_inventory_keeps_deferred_aggregate_scope_before_results(self):
        item={'name':'workspace nextest and doctests','tier':'admission','domain':['**']}
        self.native['stages']['stages']=[item]
        chosen=dict(self.chosen,stages=[item])
        listing={'rust-suites':{'p':{'testcases':{'regular':{'ignored':False,'filter-match':{'status':'matches'}}}}}}
        with mock.patch.object(run,'native_list',return_value=listing),mock.patch.object(run,'stage_spec',return_value={}),mock.patch.object(run,'stage_argv',return_value=['native-stage']):
            values=run.scopes(self.repo,self.native,chosen)
        stage=next(scope for scope in values if scope.key=='stage:'+item['name'])
        self.assertFalse(stage.selected)
        self.assertEqual(stage.deferred['backstop'],'admission')
        with mock.patch.object(run,'invoke') as invoked,mock.patch.object(run,'_rust_batch') as batch:
            self.execute(self.base/'deferred',self.native,chosen,values)
        invoked.assert_not_called()
        batch.assert_not_called()

    def test_aggregate_projection_keeps_admission_full_and_negative_observations(self):
        from verification.scope import required_scopes
        unit=UnitKey('stage','workspace nextest and doctests')
        deferred=Scope(str(unit), (unit,), initial_state='immutable', selected=False,
                       deferred=dict(run.RUST_AGGREGATE_DEFERRED))
        self.assertEqual(required_scopes('dev',[deferred]),[])
        self.assertEqual(required_scopes('admission',[deferred]),[deferred])
        self.assertEqual(required_scopes('full',[deferred]),[deferred])
        for result,cleanup in [('fail','ok'),('unknown','unknown')]:
            with self.subTest(result=result,cleanup=cleanup):
                root = self.base / ('audit-' + result)
                attempt = run.exclusive(root / 'attempts')
                self.select_attempt(attempt)
                obs=Observation(unit, deferred.key, attempt.name, 'stage', 'run', result,
                                True, True, cleanup, ref='original-stage-record')
                raw = Attempt(attempt.name, 'run', [obs])
                with mock.patch.object(run, 'owned_attempt', return_value=raw):
                    value,_=run.compose_root(root,[deferred],self.target)
                self.assertFalse(value['layer_ok'])
                self.assertEqual(value['scopes'],[])
                self.assertEqual(value['deferred_scopes'][0]['observations'][0]['ref'],'original-stage-record')
                self.assertEqual(value['unselected_obligations'][0]['backstop'],'admission')
                if cleanup=='unknown':self.assertTrue(value['deferred_scopes'][0]['cleanup_obligations'])
                else:self.assertEqual(value['deferred_scopes'][0]['verdict'],'failed')

    def doc_resume_fixture(self, label):
        root=self.base/label
        old=run.exclusive(root / 'attempts')
        self.select_attempt(old)
        rust_batch(old/'rust', inputs=self.inputs)
        (old/'rust/doctest-run').mkdir()
        regular=self.scope('rust-test','p::regular')
        doc=self.scope('rust-doctest','workspace')
        return root,old,regular,doc

    def test_doctest_only_exception_is_recorded_before_one_native_batch_and_uses_reader(self):
        root,old,regular,doc=self.doc_resume_fixture('doc-exception')
        before={str(p):p.read_bytes() for p in old.rglob('*') if p.is_file()}
        def batch(repo, attempt, output, expression, environment, native, scopes, **options):
            saved=json.loads((attempt/'selection.json').read_text())
            exception=saved['resume_exception']
            self.assertEqual(exception['repeated_satisfied_scopes'],[regular.key])
            self.assertEqual(exception['pending_scopes'],[doc.key])
            self.assertEqual(exception['actual_filterset'],expression)
            self.assertEqual(exception['batch_output'],str(output))
            self.assertTrue(Path(exception['prior_composition']).is_file())
            self.assertIn('test(=regular)',expression)
            rust_batch(output, inputs=self.inputs)
            index=json.loads((output/'execution-index.json').read_text())
            index['stages']['doctest']={'started':True,'returncode':0,'errors':[]}
            index['materials']['doctest_cleanup']='doctest-run/cleanup-summary.json'
            put(output/'execution-index.json',index)
            put(output/'doctest-run/cleanup-summary.json',{'schema':1,'registration_closed':True,'complete':True,'ok':True,'records':[],'errors':[]})
            return 0
        with mock.patch.object(run,'_rust_batch',side_effect=batch) as executor:
            value,_,attempt=self.execute(root,self.native,self.chosen,[regular,doc],{doc.key})
        self.assertEqual(executor.call_count,1)
        doc_result=next(item for item in value['scopes'] if item['key']==doc.key)
        self.assertEqual(doc_result['verdict'],'satisfied')
        self.assertTrue(doc_result['cleanup_obligations'],'an old unknown cleanup is not discharged by new PASS')
        self.assertFalse(value['layer_ok'])
        self.assertTrue(value['resume_exceptions'])
        for path,raw in before.items():self.assertEqual(Path(path).read_bytes(),raw)

    def test_doctest_exception_new_failure_is_inconsistent_and_not_retried(self):
        root,old,regular,doc=self.doc_resume_fixture('doc-failure')
        def batch(repo, attempt, output, expression, environment, native, scopes, **options):
            rust_batch(output, inputs=self.inputs)
            junit=output/'nextest/default/junit.xml'
            junit.write_text('<testsuites><testsuite name="p"><testcase name="regular" classname="p"><failure message="new failure"/></testcase></testsuite></testsuites>')
            index=json.loads((output/'execution-index.json').read_text());index['stages']['nextest']['returncode']=100
            put(output/'execution-index.json',index)
            return 100
        with mock.patch.object(run,'_rust_batch',side_effect=batch) as executor:
            value,_,_=self.execute(root,self.native,self.chosen,[regular,doc],{doc.key})
        self.assertEqual(executor.call_count,1)
        row=next(item for item in value['scopes'] if item['key']==regular.key)
        self.assertEqual(row['verdict'],'inconsistent')
        self.assertEqual({obs['result'] for obs in row['observations']},{'pass','fail'})
        self.assertFalse(value['layer_ok'])

    def test_doc_exception_refuses_narrow_pending_when_other_target_is_unmet(self):
        root,old,regular,doc=self.doc_resume_fixture('doc-other')
        other=self.scope('sql-case','suite/missing')
        with mock.patch.object(run,'_rust_batch') as executor:
            value,_,attempt=self.execute(root,self.native,self.chosen,[regular,doc,other],{doc.key})
        executor.assert_not_called()
        self.assertIsNone(json.loads((attempt/'selection.json').read_text())['resume_exception'])
        self.assertFalse(value['layer_ok'])

    def test_doc_exception_requires_matching_satisfied_regular_scope(self):
        for mutation in ('heavy','unselected','cleanup','counterexample','binding'):
            root,old,regular,doc=self.doc_resume_fixture('refuse-'+mutation)
            if mutation=='heavy':regular.tier='heavy'
            elif mutation=='unselected':regular.selected=False
            elif mutation=='cleanup':
                (old/'rust/rust-run/cleanup-summary.json').unlink()
            elif mutation=='binding':
                self.native['regular_inventory']={'rust-suites':{}}
            else:
                junit=old/'rust/nextest/default/junit.xml'
                junit.write_text('<testsuites><testsuite name="p"><testcase name="regular" classname="p"><failure/></testcase></testsuite></testsuites>')
            with self.subTest(mutation=mutation),mock.patch.object(run,'_rust_batch') as executor:
                _,_,attempt=self.execute(root,self.native,self.chosen,[regular,doc],{doc.key})
                executor.assert_not_called()
                self.assertIsNone(json.loads((attempt/'selection.json').read_text())['resume_exception'])

    def test_heavy_native_binding_refusal_is_recorded_and_composed(self):
        heavy=self.scope('rust-test','missing::heavy',tier='heavy')
        self.native['ignored_units']={heavy.key:{'class':'heavy','requires':['binary:novarocks']}}
        with mock.patch.object(run,'_rust_batch') as batch:
            value,_,attempt=self.execute(self.base/'heavy-refusal',self.native,self.chosen,[heavy])
        batch.assert_not_called()
        self.assertFalse(value['layer_ok'])
        errors=json.loads((attempt/'execution.json').read_text())['errors']
        self.assertEqual(errors[0]['kind'],'rust-heavy')
        self.assertIn('no unique binary/test binding',errors[0]['error'])
        self.assertTrue((attempt/'result.json').is_file())

    def test_spawn_failure_has_no_fabricated_native_exit(self):
        attempt=run.exclusive(self.base/'spawn');self.select_attempt(attempt, run_id=attempt.name)
        code=run.invoke(attempt,self.repo,'stage','missing',[UnitKey('stage','missing')],['/missing/native-executor'],{'inputs':[]},{},{})
        self.assertEqual(code,127)
        final=next(path for path in (attempt/'invocations').glob('*.json') if not path.name.endswith('.started.json'))
        value=json.loads(final.read_text());self.assertIsNone(value['exit']['code']);self.assertFalse(value['execution']['started'])
        observation=run.owned_attempt(attempt).observations[0]
        self.assertEqual(observation.result,'not_run');self.assertFalse(observation.terminated)

    def system_attempt(self,extra_missing=False):
        attempt=run.exclusive(self.base/'cleanup');self.select_attempt(attempt, run_id=attempt.name)
        registration=put(attempt/'resource.json',{'schema':1,'owner':'isolated-iceberg-rest','id':'unique','label':'compose-fixture','state':'registered'})
        refs=[str(registration)]
        if extra_missing:refs.append(str(attempt/'missing.json'))
        resources=[{'owner':'isolated-iceberg-rest','id':'unique','label':'compose-fixture','registration':ref,'state':'unsettled'} for ref in refs]
        teardown=put(attempt/'scenario-teardown.json',{'schema':1,'fixture':{'launch_config':'failed','teardown':{'status':'ok'},'resources':resources},
            'cluster':{'launch':'not_attempted','shutdown':'not_applicable','partial_cleanup':None}})
        invocation(attempt, '0001-scene', 'system-scenario', units=['system-scenario:scene'],
            exit={'code':1}, ended_at='now', materials={'teardown':str(teardown)},
            cleanup={'source':'producer','summary':'unknown','refs':[str(teardown)]+refs})
        return attempt

    def sql_cleanup_attempt(self,failure=None,suite_cleanup='ok',unrelated=False,replay=False):
        attempt=run.exclusive(self.base/'sql-cleanup');self.select_attempt(attempt, run_id=attempt.name)
        records=[
            {'kind':'run','schema':2,'mode':'verify','verification':{'verify_enabled':True},
             'verification_run':{'run_id':attempt.name,'attempt_id':attempt.name,'invocation_id':'0001-s'},
             'platform':{'system':'fixture','machine':'fixture','release':'fixture'}},
            {'kind':'selection','suites':[{'suite':'s','inputs_sha256':'inputs','verify_enabled':True,
             'declaration':{'scope':'suite','initial_state':'isolated','env_inputs':[]},'cases':[{'case':'a'}]}]},
            {'kind':'case','suite':'s','case':'a','lifecycle_id':'actual','status':'fail','failure':failure,
             'oracle':{'required':[{'step':1,'kind':'result_set'}],'executed':[]}},
            {'kind':'suite','suite':'s','lifecycle_id':'actual','inputs_end_sha256':'inputs',
             'inputs_stable':True,'executed_cases':['a'],'cleanup':{'status':suite_cleanup}},
            {'kind':'server','cleanup':{'status':'ok'}},
            {'kind':'fixture','shutdown':{'status':'ok'},'resources':[]},
            {'kind':'end','completed':True,'exit_code':1}]
        if unrelated:
            records[4:4]=[
                {'kind':'case','suite':'other','case':'a','lifecycle_id':'actual','failure':{'cleanup':True}},
                {'kind':'case','suite':'s','case':'b','lifecycle_id':'actual','failure':{'cleanup':True}},
                {'kind':'suite','suite':'s','lifecycle_id':'other','cleanup':{'status':'failed'}}]
        if replay:
            records[4:4]=[
                {'kind':'case','suite':'s','case':'a','lifecycle_id':'replay','status':'pass',
                 'oracle':{'required':[{'step':1,'kind':'result_set'}],
                           'executed':[{'step':1,'kind':'result_set','outcome':'pass'}]}},
                {'kind':'suite','suite':'s','lifecycle_id':'replay','inputs_end_sha256':'inputs',
                 'inputs_stable':True,'executed_cases':['a'],'cleanup':{'status':'ok'}}]
        path=attempt/'sql/results.jsonl';path.parent.mkdir()
        path.write_text(''.join(json.dumps(row)+'\n' for row in records))
        invocation(attempt, '0001-s', 'sql-suite', units=['sql-case:s/a'],
                   materials={'sql_results':str(path)}, ended_at='now', exit={'code':1})
        return attempt,path

    def test_sql_cleanup_confirmation_cannot_clear_case_or_suite_failure_with_other_owners_ok(self):
        primary={'class':'error_code','error_code':'NR-KNOWN','statement_index':1}
        for failure,closure,domain in (
            ({'class':'error','cleanup':True},'ok','case'),
            ({'class':'error','primary_failure':dict(primary,cleanup=True)},'ok','case'),
            ({'class':'error','primary_failure':primary,
              'additional_failures':[{'class':'error','cleanup':True}]},'ok','case'),
            (primary,'failed','suite')):
            with self.subTest(failure=failure,closure=closure):
                attempt,path=self.sql_cleanup_attempt(failure,closure,unrelated=True,replay=True)
                before=path.read_bytes();calls=[]
                def absent(argv,**kwargs):
                    calls.append(argv);return subprocess.CompletedProcess(argv,0,'','')
                value,_=run.cleanup_confirmation(attempt,run_command=absent)
                self.assertEqual(len(value['confirmations']),1)
                confirmation=value['confirmations'][0]
                self.assertFalse(confirmation['complete'])
                self.assertEqual(confirmation['summary'],'unknown')
                self.assertTrue(any(c.get('domain')==domain and not c['ok']
                                    and 'independent' in c.get('reason','') for c in confirmation['checks']))
                self.assertEqual(path.read_bytes(),before)
                self.assertEqual(calls,[])

    def test_sql_generic_error_has_no_invented_cleanup_or_unrelated_lifecycle_failure(self):
        failure={'class':'error','primary_failure':{'class':'error_code','error_code':'NR-KNOWN'},
                 'additional_failures':[{'class':'error','error':'cleanup in diagnostic text only'}]}
        attempt,path=self.sql_cleanup_attempt(failure,unrelated=True)
        before=path.read_bytes();observations=run.owned_attempt(attempt).observations
        self.assertEqual(len(observations),1)
        self.assertEqual(observations[0].cleanup,'ok')
        value,_=run.cleanup_confirmation(attempt)
        self.assertEqual(value['confirmations'],[])
        checks=run._producer_cleanup_checks(observations[0],attempt,
              lambda argv,**kwargs:subprocess.CompletedProcess(argv,0,'',''),{})
        self.assertTrue(checks)
        self.assertTrue(all(c['ok'] for c in checks))
        self.assertEqual(path.read_bytes(),before)

    def test_cleanup_confirmation_queries_only_exact_resources_and_loads_repeated_attempts(self):
        attempt=self.system_attempt()
        calls=[]
        def present(argv,**kwargs):calls.append(argv);return subprocess.CompletedProcess(argv,0,'still-present\n','')
        first,_=run.cleanup_confirmation(attempt,run_command=present)
        self.assertFalse(first['confirmations'][0]['complete'])
        def absent(argv,**kwargs):calls.append(argv);return subprocess.CompletedProcess(argv,0,'','')
        second,path=run.cleanup_confirmation(attempt,run_command=absent)
        self.assertTrue(second['confirmations'][0]['complete']);self.assertNotEqual(path.name,'cleanup-confirmation.json')
        self.assertEqual(len(run.confirmations(attempt)),2)
        self.assertEqual(len(calls),6)
        self.assertTrue(all('label=com.docker.compose.project=compose-fixture' in argv for argv in calls))
        self.assertFalse(any(any(word in argv for word in ('rm','down','stop','kill')) for argv in calls))

    def test_missing_required_cleanup_ref_cannot_be_hidden_by_other_successes(self):
        attempt=self.system_attempt(extra_missing=True)
        value,_=run.cleanup_confirmation(attempt,run_command=lambda argv,**kwargs:subprocess.CompletedProcess(argv,0,'',''))
        self.assertFalse(value['confirmations'][0]['complete'])
        self.assertTrue(any(not check['ok'] for check in value['confirmations'][0]['checks']))
        with self.assertRaises(ValueError):run.cleanup_confirmation(self.base/'does-not-exist')

    def test_local_rehearsal_labels_quarantine_separately_from_raw_membership(self):
        root = self.base / 'rehearsal'
        attempt = run.exclusive(root / 'attempts')
        self.select_attempt(attempt)
        rust_batch(attempt / 'rust', inputs=self.inputs)
        scope = self.scope('rust-test','p::regular')
        disposition = run.Dispositions({'schema':1,'known_failures':[], 'quarantine':[{
            'unit':str(scope.units[0]),'reason':'unstable','owner':'tests','exit_condition':'fix',
            'review_by':'2099-01-01'}]})
        with mock.patch.object(run.Dispositions,'read',return_value=disposition):
            value,_=run.compose_root(root,[scope],self.target,layer='admission',current=attempt.name)
        rehearsal=value['local_rehearsal']
        self.assertIn('before admission quarantine exclusions',rehearsal['membership'])
        self.assertIn(scope.key,rehearsal['admission_membership_exclusions'])
        self.assertEqual(rehearsal['scopes'][0]['gated_units'],[scope.key])
        self.assertFalse(value['attempts'][0]['formal'])
        self.assertFalse(rehearsal['qualifies_for_admission'])
        self.assertTrue(rehearsal['scopes'][0]['observations'])

    def test_system_execution_and_resume_keep_all_original_members_and_server(self):
        server = self.base / 'same-server'
        server.write_text('original Server')
        server.chmod(0o700)
        self.native['receipt']['novarocks']['path'] = str(server)
        self.native['receipt']['novarocks-system-tests'] = {'path': sys.executable}
        receipt = put(self.inputs / 'artifacts.json', {'schema': 1, 'programs': self.native['receipt']})
        before = receipt.read_bytes()
        members = ('system-scenario:fixture/one', 'system-scenario:fixture/two')
        scope = Scope('functional:system', members)
        self.native['settings']['fixture_parent_environment']['NOVA_FIXTURE_RUN_CONTEXT'] = 'original deadline'
        chosen = dict(self.chosen, functional_verification={'system': {
            'arguments': ['--member', members[0], '--member', members[1]],
            'batch_requirements': []}})
        calls = []

        def invoke(root, repo, kind, name, units, argv, spec, materials, environment):
            self.assertEqual(kind, 'functional-system')
            self.assertEqual(argv[argv.index('--binary') + 1], str(server))
            self.assertEqual(argv.count('--binary'), 1)
            self.assertEqual(environment['NOVAROCKS_BIN'], str(server))
            self.assertEqual(environment['NOVA_CI_ARTIFACT_RECEIPT'], str(receipt))
            self.assertEqual(environment['NOVA_FIXTURE_RUN_CONTEXT'], 'original deadline')
            self.assertNotIn('NOVA_FIXTURE_RUN_STORAGE', environment)
            self.assertEqual(argv.count('--member'), 2)
            self.assertIn('system_invocation', materials)
            calls.append(tuple(str(unit) for unit in units))
            return 23

        with (mock.patch.object(run, 'invoke', side_effect=invoke),
              mock.patch.object(run, 'functional_preflight', return_value={}),
              mock.patch.dict(os.environ, {'NOVA_FIXTURE_RUN_CONTEXT': 'different deadline',
                                          'NOVA_FIXTURE_RUN_STORAGE': 'different storage',
                                          'NOVA_CI_ARTIFACT_RECEIPT': 'different receipt'})):
            _, _, first = self.execute(self.base / 'system', self.native, chosen, [scope])
            _, _, resumed = self.execute(self.base / 'system', self.native, chosen, [scope], {scope.key})
        self.assertEqual(calls, [members, members])
        self.assertEqual(receipt.read_bytes(), before)
        self.assertEqual(self.native['receipt'], json.loads(before)['programs'])
        for attempt in (first, resumed):
            errors = json.loads((attempt / 'execution.json').read_text())['errors']
            self.assertEqual(errors, [{'kind': 'functional-system', 'name': 'system', 'exit': 23}])
        selected = json.loads((resumed / 'selection.json').read_text())['executed_scope_keys']
        self.assertEqual(selected, [scope.key])


class RunEntry(unittest.TestCase):
    """Tests the shared CLI entry against a complete, owner-shaped preparation."""
    setUp = Run.setUp
    scope = Run.scope
    declaration = {'version': 1, 'features': [], 'inputs': [],
                   'workspace_evidence': 'Exercise the selected Workspace evidence'}

    def cli(self, action, *options):
        if action in {'run', 'plan'} and '--declaration' not in options:
            path = put(self.base / 'declaration.json', self.declaration)
            options = (*options, '--declaration', path)
        output = io.StringIO()
        with redirect_stdout(output):
            code = cli.main([action, '--root', str(self.base / 'verification'), *map(str, options)])
        return code, json.loads(output.getvalue())

    def prime(self):
        (self.repo / 'source').write_text('initial')
        subprocess.run(['git', 'add', 'source'], cwd=self.repo, check=True)
        subprocess.run(['git', '-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid',
                        'commit', '-qm', 'source fixture'], cwd=self.repo, check=True)
        subprocess.run(['git', 'branch', 'moving', 'HEAD'], cwd=self.repo, check=True)
        patches = (
            mock.patch.object(cli, '__file__', str(self.repo / 'tools/ci/verification/cli.py')),
            mock.patch.dict(os.environ, {'XDG_STATE_HOME': str(self.base / 'state')}),
        )
        for patch in patches:
            patch.start()
            self.addCleanup(patch.stop)
        self.target['source_start'] = run.identity_snapshot.source_snapshot(self.repo)

    def start_preparation(self):
        registration = run_store.begin_preparation(self.repo, self.inputs)
        run_store.finish_preparation(self.inputs, registration, 0)

    def freeze(self, scopes):
        return {'schema': run.FROZEN_SELECTION_SCHEMA, 'native': self.native,
                'scopes': [run.scope_dict(scope) for scope in scopes],
                'selection': dict(self.chosen, declaration=self.declaration, base={
                    'argument': 'moving', 'commit': self.target['source_start']['source']['commit'],
                    'merge_base': self.target['source_start']['source']['commit']})}

    def records(self, root, _repo, kind, name, units, argv, spec, materials, environment):
        invocation(root, '0001-' + name, kind, run_id=environment['NOVA_VERIFY_RUN_ID'],
                   units=[str(unit) for unit in units], exit={'code': 0}, ended_at='now',
                   cleanup={'summary': 'ok'}, materials=materials)
        return 0

    def test_only_saved_difference_runs_after_interruption_and_moving_base(self):
        self.prime()
        self.start_preparation()
        regular = self.scope('rust-test', 'p::regular')
        stage = self.scope('stage', 'guard')
        frozen = self.freeze([regular, stage])
        frozen['selection']['stages'] = [{'name': 'guard'}]
        self.native['stage_specs']['guard'] = {'native_command': ['guard']}

        def interrupted(_repo, attempt, output, expression, env, native, scopes, **opts):
            rust_batch(output, run_id=env['NOVA_VERIFY_RUN_ID'], inputs=self.inputs)
            raise KeyboardInterrupt()

        with mock.patch.object(cli, 'freeze', return_value=frozen), \
             mock.patch.object(run, '_rust_batch', side_effect=interrupted):
            with self.assertRaises(KeyboardInterrupt):
                self.cli('run', '--prepared', self.inputs)
        root = self.base / 'verification'
        directory, target = run_store.open_run(self.repo, root)
        attempt = next((directory / 'attempts').iterdir())
        (attempt / 'source-end.json').unlink()
        (attempt / 'execution.json').unlink()
        subprocess.run(['git', 'branch', '-f', 'moving', 'HEAD^'], cwd=self.repo, check=True)

        with mock.patch.object(run, 'inventory', side_effect=AssertionError('no new inventory')), \
             mock.patch.object(run, 'prepare', side_effect=AssertionError('no new preparation')), \
             mock.patch.object(run, '_rust_batch', side_effect=AssertionError('completed batch repeated')), \
             mock.patch.object(run, 'invoke', side_effect=self.records) as invoked:
            code, resumed = self.cli('resume')
            self.assertEqual(code, 0)
            self.assertEqual(invoked.call_args.args[3], 'guard')
            self.assertEqual(self.cli('resume', '--base', 'moving')[1]['attempt'], None)
            with self.assertRaisesRegex(ValueError, 'explicit sql_config differs'):
                self.cli('resume', '--sql-config', self.base / 'other.toml')
        saved = json.loads((directory / 'selection.json').read_text())
        self.assertEqual(saved['selection']['base']['commit'], target['source_start']['source']['commit'])
        self.assertEqual(resumed['run_id'], directory.name)

    def test_runs_adopting_one_preparation_are_isolated(self):
        self.prime()
        self.start_preparation()
        regular = self.scope('rust-test', 'p::regular')
        def executed(_repo, attempt, output, expression, env, native, scopes, **opts):
            rust_batch(output, run_id=env['NOVA_VERIFY_RUN_ID'], inputs=self.inputs)
            return 0
        with mock.patch.object(cli, 'freeze', return_value=self.freeze([regular])):
            with mock.patch.object(run, '_rust_batch', side_effect=executed):
                code, first = self.cli('run', '--prepared', self.inputs)
                self.assertEqual(code, 0)
            with mock.patch.object(run, '_rust_batch', return_value=0):
                code, second = self.cli('run', '--prepared', self.inputs)
                self.assertEqual(code, 1)
        self.assertNotEqual(first['run_id'], second['run_id'])
        self.assertEqual(self.cli('compose', '--run-id', first['run_id'])[0], 0)
        first_run = self.base / 'verification/runs' / first['run_id']
        (first_run / 'selection.json').write_text('old run contents are unreadable')
        self.assertEqual(self.cli('compose')[0], 1)
        with self.assertRaisesRegex(ValueError, 'no longer current'):
            self.cli('resume', '--run-id', first['run_id'])
        newer = self.base / 'custom/inputs'
        newer.mkdir(parents=True)
        run_store.begin_preparation(self.repo, newer)
        with self.assertRaisesRegex(ValueError, 'preparation is no longer current'):
            self.cli('resume')

    def test_compose_and_resume_preserve_v5_and_v6_frozen_system_reports(self):
        self.prime()
        self.start_preparation()
        paused = 'system-scenario:some/paused'
        report = {
            'arguments': ['--member', paused],
            'members': [{'id': paused, 'active': False, 'explicit': True, 'reasons': [],
                         'input_reasons': [{'path': 'fixture.rs', 'kind': 'member',
                                            'reason': 'changed native member input'}]}],
            'paused': [{'id': paused, 'reason': 'paused provider'}],
            'empty': [], 'batch_requirements': [],
        }
        for schema in (5, 6):
            with self.subTest(schema=schema):
                frozen = self.freeze([])
                frozen['schema'] = schema
                side = dict(report)
                if schema == 6:
                    side.update(execution_arguments=[], execution_members=[])
                frozen['selection']['functional_verification'] = {'system': side}
                with mock.patch.object(cli, 'freeze', return_value=frozen):
                    code, original = self.cli('run', '--prepared', self.inputs)
                self.assertEqual(code, 0)
                path = self.base / 'verification/runs' / original['run_id'] / 'selection.json'
                before = path.read_bytes()
                with (mock.patch.object(run, 'inventory', side_effect=AssertionError('no new inventory')),
                      mock.patch.object(cli, 'freeze', side_effect=AssertionError('no new selection')),
                      mock.patch.object(run, 'invoke', side_effect=AssertionError('no active side'))):
                    for action in ('compose', 'resume'):
                        code, result = self.cli(action)
                        self.assertEqual(code, 0)
                        self.assertEqual(result['status'], 'NO_OBLIGATIONS')
                        self.assertEqual(path.read_bytes(), before)

    def test_invalid_declaration_is_refused_before_preparation(self):
        self.prime()
        invalid = put(self.base / 'invalid.json', {'version': 1, 'features': [], 'inputs': []})
        with mock.patch.object(run, 'prepare') as prepare:
            code, outcome = self.cli('run', '--declaration', invalid)
        prepare.assert_not_called()
        self.assertEqual(code, 1)
        self.assertEqual(outcome['setup_error']['phase'], 'declaration')
        self.assertIn('workspace_evidence', outcome['setup_error']['error'])

    def test_no_obligations_is_success_with_distinct_status_and_no_attempt(self):
        self.prime()
        self.start_preparation()
        with (mock.patch.object(cli, 'freeze', return_value=self.freeze([])),
              mock.patch.object(run, 'invoke') as invoked):
            code, outcome = self.cli('run', '--prepared', self.inputs)
        invoked.assert_not_called()
        self.assertEqual(code, 0)
        self.assertEqual(outcome['status'], 'NO_OBLIGATIONS')
        self.assertIsNone(outcome['attempt'])
        self.assertEqual(self.cli('resume')[1]['status'], 'NO_OBLIGATIONS')

    def test_recorded_source_change_remains_invalid_after_restore(self):
        self.prime()
        self.start_preparation()
        regular = self.scope('rust-test', 'p::regular')
        with mock.patch.object(cli, 'freeze', return_value=self.freeze([regular])), \
             mock.patch.object(run, '_rust_batch', return_value=0):
            self.cli('run', '--prepared', self.inputs)
        source = self.repo / 'source'
        source.write_text('changed after interruption')
        code, resumed = self.cli('resume')
        self.assertEqual(code, 1)
        self.assertIsNone(resumed['attempt'])
        self.assertTrue(resumed['source_errors'])
        source.write_text('initial')
        self.assertEqual(self.cli('compose')[0], 1)
        with mock.patch.object(run, '_rust_batch', side_effect=AssertionError('invalid run executed')):
            self.assertEqual(self.cli('resume')[0], 1)

    def test_source_change_during_first_preparation_is_observed(self):
        self.prime()
        regular = self.scope('rust-test', 'p::regular')
        def prepare(repo, root, *, inputs, source_path, profile):
            inputs.mkdir()
            source = json.loads(source_path.read_text())
            (self.repo / 'source').write_text('changed while Cargo was active')
            registration = run_store.begin_preparation(repo, inputs, source)
            run_store.finish_preparation(inputs, registration, 0)
            for path in self.inputs.iterdir():
                (inputs / path.name).write_bytes(path.read_bytes())
            self.native['inputs'] = str(inputs)
        with mock.patch.object(run, 'prepare', side_effect=prepare), \
             mock.patch.object(cli, 'freeze', side_effect=lambda *args: self.freeze([regular])), \
             mock.patch.object(run, '_rust_batch', return_value=0):
            code, outcome = self.cli('run')
        self.assertEqual(code, 1)
        self.assertTrue(outcome['source_errors'])

    def test_independent_modes_remain_delivery_obligations_across_noop_resumes(self):
        self.prime()
        self.start_preparation()
        regular = self.scope('rust-test', 'p::regular')
        modes = [Scope(str(unit), (unit,), executor='independent') for unit in
                 [UnitKey('stage', 'memory-model:' + mode, mode) for mode in ('loom', 'miri')]]
        def executed(_repo, attempt, output, expression, env, native, scopes, **opts):
            rust_batch(output, run_id=env['NOVA_VERIFY_RUN_ID'], inputs=self.inputs)
            return 0
        with mock.patch.object(cli, 'freeze', return_value=self.freeze([regular, *modes])), \
             mock.patch.object(run, '_rust_batch', side_effect=executed) as batch:
            code, outcome = self.cli('run', '--prepared', self.inputs)
            self.assertEqual(code, 1)
            self.assertEqual(outcome['delivery']['status'], 'incomplete')
            for _ in range(2):
                code, outcome = self.cli('resume')
                self.assertEqual(code, 1)
                self.assertIsNone(outcome['attempt'])
                self.assertEqual(set(outcome['independent_obligations']), {scope.key for scope in modes})
        self.assertEqual(batch.call_count, 1)

        def independent(scope, code):
            directory = run.exclusive(self.base / 'independent')
            native = invocation(directory, '0001-mode', 'stage', units=[scope.key], exit={'code': code},
                                cleanup={'summary': 'ok'})
            return put(directory / 'result.json', {
                'schema': 1, 'run_id': directory.name, 'scope': scope.key,
                'source_start': self.target['source_start'], 'source_end': self.target['source_start'],
                'native_invocation': str(native), 'status': 'pass' if not code else 'fail',
                'exit': {'code': code}, 'cleanup': 'ok',
            })
        loom, miri, failed = independent(modes[0], 0), independent(modes[1], 0), independent(modes[0], 1)
        for expected, paths in [('pass', [loom, miri]), ('fail', [failed, miri]), ('incomplete', [loom])]:
            arguments = [value for path in paths for value in ('--independent-result', path)]
            code, outcome = self.cli('compose', *arguments)
            self.assertEqual(code, 0 if expected == 'pass' else 1)
            self.assertEqual(outcome['delivery']['status'], expected)
            result = json.loads(Path(outcome['composition']).read_text())
            self.assertEqual([item['key'] for item in result['scopes']], [regular.key])
            self.assertTrue(result['scopes'][0]['accepted_execution'])


if __name__=='__main__':unittest.main()
