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
"""Invocation boundaries and cleanup results are orthogonal to test exits."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'lib'))
import invocation_record as record
import sql_dispatch
import identity_snapshot
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from verification import models


class Records(unittest.TestCase):
    def setUp(self):
        self.temporary=tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root=Path(self.temporary.name)

    def test_models_keep_distinct_native_invocations_for_the_current_attempt(self):
        repo = Path(__file__).resolve().parents[3]
        root = self.root.resolve()
        env = dict(os.environ, NOVA_VERIFY_RUN_ID=root.name, NOVA_VERIFY_ATTEMPT_ID=root.name)
        env.pop('NOVA_VERIFY_PREPARED', None)
        for name in ('rustc', 'rustup'):
            compiler = root / name
            compiler.write_text('#!/bin/sh\necho test-toolchain\n')
            compiler.chmod(0o755)
        env["PATH"] = str(root) + os.pathsep + env["PATH"]
        stages = [item for item in models.run.stage_declarations(repo)["stages"] if item.get("mode")]
        self.assertCountEqual([stage["mode"] for stage in stages], ["loom", "loom", "loom", "miri"])
        with mock.patch.object(models.run, 'stage_argv', return_value=[sys.executable, '-c', 'pass']), \
             mock.patch.object(models.run, 'stage_spec', return_value={}):
            for stage in stages:
                models.dedicated(repo, root, stage, env)
        results = [json.loads((root/'models'/stage['name']/'result.json').read_text()) for stage in stages]
        self.assertEqual(len({row["ref"] for row in results}), len(stages))
        for row, stage in zip(results, stages):
            native = json.loads(Path(row["ref"]).read_text())
            self.assertEqual((native["run_id"], native["attempt_id"]), (root.name, root.name))
            self.assertEqual(native["units"], ["stage:" + stage["name"] + "#" + stage["mode"]])
            self.assertTrue(Path(native["log"]).is_file())
            self.assertTrue(Path(native["materials"]["toolchain"]).is_file())
            for run_id, attempt in (("wrong", root.name), (root.name, "wrong")):
                with self.assertRaises(ValueError):
                    models.read_invocation(row["ref"], attempt, run_id=run_id)

    def test_model_toolchain_failure_stops_before_dispatch(self):
        with mock.patch.object(models.run, 'stage_spec') as launch:
            with self.assertRaisesRegex(ValueError, "toolchain unavailable"):
                models.dedicated(self.root, self.root, dict(name="missing", mode="miri"), {"PATH": ""})
            launch.assert_not_called()
        with mock.patch.dict(os.environ, LOOM_CHECKPOINT_INTERVAL="1", LOOM_MAX_PERMUTATIONS="1"), \
             mock.patch.object(models, "embedded") as launch:
            with self.assertRaisesRegex(ValueError, "external Loom overrides"):
                models.execute(self.root, self.root, True)
            launch.assert_not_called()

    def test_embedded_uses_one_exact_ignored_selection(self):
        root = self.root.resolve()
        inputs = root / 'rust/inputs'
        inputs.mkdir(parents=True)
        (inputs/'prepared.json').write_text(json.dumps(dict(schema=2, profile='dev')))
        members = {"rust-test:p::one":"test(=one)", "rust-test:q::two":"test(=two)"}
        (root/'actual.json').write_text(json.dumps(dict(schema=2, run_id=root.name, attempt_id=root.name,
            units=sorted(members), exit={"code":1}, materials={"execution_index":str(root/"rust-loom/execution-index.json")})))
        with mock.patch.object(models.run, "recorded_invocation", return_value=(1, root/'actual.json')) as launch, \
             mock.patch.object(models, "check", return_value={"safe_to_continue":True}):
            self.assertEqual(models.embedded(root, root, {"preparation_id":"p"}, members, {}), 1)
        args = launch.call_args.args
        self.assertEqual(args[4], sorted(members))
        argv = args[5]
        self.assertEqual(argv[argv.index("--prepared")+1], inputs)
        self.assertEqual(argv[-4:], ["--run-ignored", "only", "-E", "test(=one) | test(=two)"])
        self.assertIn("--no-doctest", argv)
        self.assertEqual(json.loads(argv[argv.index("--expected-selection")+1].read_text()), sorted(members))

    def test_started_final_original_exit_and_atomic_persistence(self):
        path=record.start(self.root,self.root,'stage','fixture',['stage:fixture'],['false'],
                          run_id='run-one',attempt_id='attempt-two')
        self.assertTrue(path.is_file())
        final=path.with_name(path.name.replace('.started.json','.json'))
        self.assertFalse(final.exists())
        started=json.loads(path.read_text())
        self.assertEqual(started['schema'],2)
        self.assertEqual(started['run_id'],'run-one')
        self.assertEqual(started['attempt_id'],'attempt-two')
        self.assertEqual(record.child_environment(path),{'NOVA_VERIFY_RUN_ID':'run-one',
            'NOVA_VERIFY_ATTEMPT_ID':'attempt-two','NOVA_VERIFY_INVOCATION_ID':started['invocation_id']})
        with mock.patch.object(identity_snapshot.os,'fsync',wraps=identity_snapshot.os.fsync) as sync:
            record.finish(path,143,'log')
            self.assertGreaterEqual(sync.call_count,2)
        value=json.loads(final.read_text())
        self.assertEqual(value['exit'],{'code':143,'signal_inferred':'SIGTERM'})
        self.assertEqual(value['invocation_id'],started['invocation_id'])
        self.assertEqual(json.loads(path.read_text()),started)
        self.assertEqual(value['cleanup']['summary'],'ok')
        self.assertFalse(list(self.root.rglob('*.tmp-*')))
        second=record.start(self.root,self.root,'stage','fixture',[],['false'])
        self.assertNotEqual(path,second)
        value=json.loads(record.finish(second,-15).read_text())
        self.assertEqual(value['exit'],{'code':-15,'signal_inferred':'SIGTERM'})

    def test_system_supervision_and_native_conditions_precede_spawn(self):
        unit = 'system-scenario:fixture'
        command = ['/runner', '--only', 'fixture']
        wrapper = ['python3', 'test-run.py', 'functional-side', '--output', 'owner', '--', *command]
        materials = dict(process_exit='owner/executor.json', process_cleanup='owner/cleanup-summary.json')
        spec = dict(native_command=command, declaration=dict(env_inputs=[]), env_inputs_by_owner={unit: []},
                    batch_requirements=[dict(launch_profile='performance', members=[unit])])
        path = record.start(self.root, self.root, 'system-scenario', 'fixture', [unit],
                            wrapper, spec, materials=materials)
        started = json.loads(path.read_text())
        self.assertEqual(started['argv'], wrapper)
        self.assertEqual(started['native_argv'], command)
        self.assertEqual(started['declaration'], spec['declaration'])
        self.assertEqual(started['batch_requirements'], spec['batch_requirements'])
        self.assertEqual(started['materials'], materials)
        final = json.loads(record.finish(path, 0, materials=materials, wrapper_code=2).read_text())
        self.assertEqual(final['exit']['code'], 0)
        self.assertEqual(final['wrapper_exit'], 2)

    def test_spawn_failure_has_no_native_exit(self):
        path=record.start(self.root,self.root,'system-scenario','fixture',[],['missing'])
        error={'type':'FileNotFoundError','message':'missing executor'}
        result=json.loads(record.finish(path,None,spawn_error=error).read_text())
        self.assertEqual(result['exit'],{'code':None,'signal_inferred':None})
        self.assertEqual(result['execution'],{'started':False,'error':error})
        self.assertEqual(result['cleanup'],{'source':'none','refs':[],'summary':'ok'})

    def write(self,name,value):
        path=self.root/name
        path.write_text(json.dumps(value)+"\n")
        return str(path)

    def sql(self,values):
        path=self.root/'results.jsonl'
        path.write_text(''.join(json.dumps(v)+'\n' for v in values))
        return record.cleanup_facts('sql-suite',{'sql_results':str(path)})

    def test_sql_cleanup_states_and_failed_launch(self):
        fixture={'kind':'fixture','start':'failed','shutdown':{'status':'not_called'},'resources':[{'state':'released','registration':'registration.json'}]}
        self.assertEqual(self.sql([fixture])['summary'],'ok')
        fixture['resources'][0]['state']='cleanup_failed'
        self.assertEqual(self.sql([fixture])['summary'],'violation')
        fixture['resources'][0]['state']='unsettled'
        self.assertEqual(self.sql([fixture])['summary'],'unknown')
        self.assertEqual(self.sql([])['summary'],'unknown')
        fixture['resources']=[]
        self.assertEqual(self.sql([{'kind':'selection'},fixture])['summary'],'unknown')
        for status in ['not_launched','external','ok']:
            self.assertEqual(self.sql([{'kind':'selection'},fixture,{'kind':'server','cleanup':{'status':status}}])['summary'],'ok')

    def test_external_sql_cleanup_requires_exact_pid_wait_and_owned_scratch_receipt(self):
        fixture = self.root / 'external'
        fixture.mkdir()
        records = self.root / 'results.jsonl'
        records.write_text(''.join(json.dumps(value)+'\n' for value in [
            {'kind':'selection'}, {'kind':'fixture','shutdown':{'status':'ok'}},
            {'kind':'server','cleanup':{'status':'external'}},
        ]))
        materials = {'sql_results':str(records), 'external_fixture':str(fixture)}
        def summary():
            return record.cleanup_facts('sql-suite', materials)['summary']

        prepared = self.write('external/prepared.json', {'version': 5, 'run_context': {'identity': {'run_id':'run-a'}}})
        self.write('external/proof.json', {'prepared':prepared,'pid':37,'port':9475})
        stopped = fixture/'server-exit.log'
        self.assertEqual(summary(),'unknown')
        stopped.write_text('pid=38\nport=9475\nwait_exit=0\n')
        self.assertEqual(summary(),'unknown')
        stopped.write_text('pid=37\nport=9475\nwait_exit=7\n')
        self.assertEqual(summary(),'violation')
        stopped.write_text('pid=37\nport=9475\nwait_exit=0\n')
        self.assertEqual(summary(),'unknown')
        cleanup = {'complete':True,'errors':[],'catalog_barrier':{'run-b':{'complete':True}}}
        self.write('external/cleanup.log',cleanup)
        self.assertEqual(summary(),'unknown')
        cleanup['catalog_barrier']['run-a']={'complete':True}
        self.write('external/cleanup.log',cleanup)
        self.assertEqual(summary(),'ok')
        cleanup['complete']=False
        self.write('external/cleanup.log',cleanup)
        self.assertEqual(summary(),'violation')

        self.write('external/prepared.json', {'version': 6, 'run_id': 'nr_sql_exact'})
        self.assertEqual(summary(), 'ok')
        stopped.write_text('pid=37\nport=9475\nwait_exit=7\n')
        self.assertEqual(summary(), 'violation')

    def test_external_sql_environment_records_the_inherited_context_and_unsets_storage(self):
        argv=['env','-u','NOVA_FIXTURE_RUN_STORAGE','NOVA_FIXTURE_RUN_CONTEXT=actual','runner']
        self.assertEqual(record.effective_environment(argv,{'NOVA_FIXTURE_RUN_STORAGE':'outer'}),
                         {'NOVA_FIXTURE_RUN_CONTEXT':'actual'})

    def test_whole_sql_dispatch_is_checked_against_native_scope(self):
        (self.root/'sql').mkdir()
        def unit(suite, name, explicit):
            return ('sql-case:' + suite + '/' + name,
                    dict(active=True, explicit=explicit, inputs=[], mv=False))
        scope = dict(a=dict([unit('a','x',True),unit('a','y',False)]),
                     b=dict([unit('b','z',True)]))
        with self.assertRaises(OSError):
            sql_dispatch.discover(self.root, 'full', ['a', 'b'])
        (self.root/'declarations.json').write_text(json.dumps(dict(ok=True, sql_scope=scope)))
        for names in [['a'], ['a','a','b'], ['c','b']]:
            with self.assertRaises(ValueError):
                sql_dispatch.discover(self.root, 'full', names)
        sql_dispatch.discover(self.root, 'full', ['a','b'])
        with self.assertRaises(ValueError):
            sql_dispatch.dispatched(self.root)
        for wrong in [['sql-case:a/y'], ['sql-case:a/x']*2, ['sql-case:a/y','sql-case:b/z']]:
            with mock.patch.object(sql_dispatch, 'sql_selection', return_value=(wrong, {})), self.assertRaises(ValueError):
                sql_dispatch.bind(self.root, 'a', 'true', ['runner'])
        duplicate = dict(id='sql-case:a/x', disabled_reason=None, conditions={})
        doc = dict(suites=[dict(cases=[duplicate,duplicate])])
        with mock.patch.object(record.subprocess, 'run', return_value=mock.Mock(stdout=json.dumps(doc))), self.assertRaisesRegex(ValueError, 'duplicate'):
            record.sql_selection(self.root, 'a', ['runner'], dict(executor='runner'))

    def test_sql_selection_uses_native_cases_and_actual_environment(self):
        runner=self.root/'runner'
        declaration = {
            'schema': 1,
            'suites': [{'name': 'fixture', 'cases': [{
                'case': 'a', 'id': 'sql-case:fixture/a', 'disabled_reason': None,
                'conditions': {'env_inputs': [{'name': 'FLAG', 'kind': 'value'}]},
            }]}],
            'batch_requirements': [{'suite': 'fixture', 'cases': ['a'],
                                    'profile': 'fault-scenario', 'fixture': 'shared-rest'}],
        }
        selection = ['--skip', 'b', '--suite', 'fixture', '--selection-group', 'targeted']
        runner.write_text('#!/usr/bin/env python3\nimport os, sys\n'
                          f'assert sys.argv[1:] == {selection + ["--list-declarations"]!r}\n'
                          'assert os.environ["FLAG"] == "actual"\n'
                          f'print({json.dumps(declaration)!r})\n')
        runner.chmod(0o755)
        argv=['env','FLAG=actual',str(runner),*selection]
        units,spec=record.sql_selection(self.root,'fixture',argv,record.command_inputs(argv))
        self.assertEqual(units,['sql-case:fixture/a'])
        path=record.start(self.root,self.root,'sql-suite','fixture',units,argv,spec,{'FLAG':'outer'})
        final=record.finish(path,0)
        value=json.loads(final.read_text())
        self.assertEqual(value['argv'], argv)
        self.assertEqual(value['units'], ['sql-case:fixture/a'])
        self.assertEqual(value['batch_requirements'], declaration['batch_requirements'])
        self.assertEqual(value['env']['FLAG'],identity_snapshot.env_inputs(spec['env_inputs'],{'FLAG':'actual'})['FLAG'])

    def test_system_cleanup_uses_owner_facts_and_monitor(self):
        self.assertEqual(record.cleanup_facts('system-scenario',{})['summary'],'unknown')
        value={'fixture':{'launch_config':'failed','teardown':{'status':'ok'},'resources':[{'state':'cleanup_failed'}]},'cluster':{'launch':'not_attempted','shutdown':'not_applicable','partial_cleanup':None}}
        path=self.write('teardown.json',value)
        self.assertEqual(record.cleanup_facts('system-scenario',{'teardown':path})['summary'],'violation')
        value['fixture']['resources'][0]['state']='unsettled'
        self.write('teardown.json',value)
        self.assertEqual(record.cleanup_facts('system-scenario',{'teardown':path})['summary'],'unknown')
        value['fixture']['resources'][0]['state']='released'
        value['cluster'].update(launch='failed',partial_cleanup='monitor')
        self.write('teardown.json',value)
        self.assertEqual(record.cleanup_facts('system-scenario',{'teardown':path})['summary'],'unknown')
        monitor=self.root/'monitor.jsonl'
        pending={'schema':1,'event':'Pending'}
        final={'schema':1,'event':'Final','status_raw':0,'startup_error':None,'owner_lost':False,'errors':[],'cleanup_complete':True}
        def write_monitor():
            monitor.write_text(json.dumps(pending)+'\n'+json.dumps(final)+'\n')
        write_monitor()
        self.assertEqual(record.cleanup_facts('system-scenario',{'teardown':path,'monitors':[str(monitor)]})['summary'],'ok')
        final['errors']=['actual cleanup failed'];write_monitor()
        self.assertEqual(record.monitor_cleanup(monitor),'violation')
        final['errors']=[];final['schema']=2;write_monitor()
        self.assertEqual(record.monitor_cleanup(monitor),'unknown')
        final['schema']=1;final['cleanup_complete']=False;write_monitor()
        self.assertEqual(record.monitor_cleanup(monitor),'violation')

    def test_pretty_native_monitor_summary_requires_confirmed_cleanup(self):
        path=self.root/'cleanup-summary.json'
        value={'schema':1,'registration_closed':True,'complete':True,'ok':True,'records':[],'errors':[],'late_registrations':[]}
        identity_snapshot.atomic_json(path,value)
        self.assertEqual(record.monitor_cleanup(path),'ok')
        value['schema']=99
        identity_snapshot.atomic_json(path,value)
        self.assertEqual(record.monitor_cleanup(path),'unknown')
        value['schema']=1;value['records']=[{'violations':['actual cleanup failed']}]
        identity_snapshot.atomic_json(path,value)
        self.assertEqual(record.monitor_cleanup(path),'violation')

    def test_system_template_is_an_exact_path_input_and_content_identity(self):
        template = self.root / 'template'
        (template / 'fe').mkdir(parents=True)
        (template / 'be').mkdir()
        (template / 'fe/config.properties').write_text('coordinator=true\n')
        path_arg = '--role-template-dir=template'
        argv = ['runner', path_arg]
        self.assertEqual(record.command_inputs(argv)[path_arg.split('=')[0]], 'template')

        def captured():
            start = record.start(self.root / 'run', self.root, 'system-scenario', 'case', [], argv)
            return json.loads(start.read_text())['role_template']
        original = captured()
        self.assertEqual(original['path'], str(template.resolve()))
        self.assertEqual(original['sha256'], 'd1c31bf0e1fe83e4d60b08866a9f1acd39e70940e0f6199616c489f81ffcfab3')
        (template / 'fe/config.properties').write_text('coordinator=false\n')
        self.assertNotEqual(captured()['sha256'], original['sha256'])

    def test_native_platform_and_arguments_are_recorded(self):
        import platform
        expected={'system':platform.system(),'machine':platform.machine(),'release':platform.release()}
        for kind in ('stage','system-scenario'):
            argv=['runner','--only','scenario','--artifact-root','one','--cluster-size','3']
            path=record.start(self.root,self.root,kind,'platform',[],argv)
            first=json.loads(path.read_text())
            self.assertEqual(first['argv'],argv)
            self.assertEqual(first['platform'],expected)
            with mock.patch.object(record,'execution_platform',return_value=dict(expected,machine='other-machine')):
                final=record.finish(path,0)
            self.assertEqual(json.loads(final.read_text())['platform'],expected)

    @unittest.skipUnless(os.name == 'posix' and os.geteuid() != 0, 'requires enforced execute-only permissions')
    def test_program_paths_do_not_require_read_permissions(self):
        runner=self.root/'runner'
        server=self.root/'server'
        for program in (runner,server):
            shutil.copyfile(shutil.which('true'),program)
            program.chmod(0o111)
            with self.assertRaises(PermissionError):
                program.read_bytes()
        config=self.root/'config'
        config.write_text('a nonprogram input')
        declarations=[{'name':'NOVAROCKS_BIN','kind':'file-content'},
                      {'name':'CONFIG','kind':'file-content'}]
        environment=dict(os.environ,NOVAROCKS_BIN=str(server),CONFIG=str(config))
        argv=[str(runner)]
        for kind in ('stage','sql-suite','system-scenario'):
            started=record.start(self.root,self.root,kind,'permission-check',[],argv,
                                 {'env_inputs':declarations},environment)
            code=subprocess.run(argv,env=dict(environment,**record.child_environment(started))).returncode
            self.assertEqual(code,0)
            final=json.loads(record.finish(started,code).read_text())
            self.assertEqual(final['programs'],{'executor':str(runner),'primary':str(server)})
            self.assertEqual(final['env'],identity_snapshot.env_inputs(declarations[1:],environment))
            self.assertNotIn('inputs_start',final)
            self.assertNotIn('inputs_end',final)


if __name__=='__main__':unittest.main()
