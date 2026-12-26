# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied. See the License for the
# specific language governing permissions and limitations
# under the License.

"""Verify original SQL evidence, guest event delivery and immutable round archives."""
import io
import json
from pathlib import Path
import platform
import tarfile
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import patch

from aliyun_ci.instance import dev_build, dev_privileged, dev_round, dev_workload as workload


class GuestTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.req = dict(task='test', instance_id='i-test', attempt=1, round=2, sha='a' * 40,
                        round_dir=str(self.root))
        self.end = dev_round.packet(self.req, 'end', exit_code=0, sql='passed', cleanup='passed',
                                    writers_exited=True)

    def test_build_key_tracks_native_settings_but_not_source_or_delivery(self):
        paths = dev_build.layout(self.root)
        settings = dict(channel='1.100.1', profile={'incremental': True}, command=dev_build.COMMAND)
        tools = dict(rust_version='1.100.1', rustc='rustc-verbose', cargo='cargo-verbose',
                     host='host', target='host', native={'linker': 'ld'})
        binding = dev_build.compatibility(paths, tools, settings, 'aliyun')
        managed = dict(kind='managed', sha='a', packages=['pkg@1'], compatibility=binding)
        manual = dict(kind='manual', sha='b', packages=['pkg@2'],
                      compatibility=dev_build.compatibility(paths, tools, settings, 'aliyun'))
        self.assertEqual(manual['compatibility']['key'], managed['compatibility']['key'])
        self.assertNotEqual(binding['key'], dev_build.compatibility(
            paths, dict(tools, native={'linker':'lld'}), settings, 'aliyun')['key'])
        self.assertNotEqual(binding['key'], dev_build.compatibility(
            dict(paths, target='alternate'), tools, settings, 'aliyun')['key'])
        self.assertNotEqual(binding['key'], dev_build.compatibility(
            paths, tools, dict(settings, profile={'incremental':False}), 'aliyun')['key'])
        with self.assertRaises(ValueError):
            dev_build.compatibility(paths, tools, dict(settings, channel='other'), 'aliyun')

    def test_compiler_generation_retains_old_sessions_separately(self):
        paths = dev_build.layout(self.root, self.root / 'checkout')
        Path(paths['checkout']).mkdir()
        tools = dict(rustc='a', cargo='cargo', host='host', target='host')
        dev_build.isolate_generation(paths, tools)
        session = Path(paths['target']) / 'debug/incremental/unit/session'
        session.parent.mkdir(parents=True)
        session.write_text('previous')
        dev_build.isolate_generation(paths, tools)
        self.assertTrue(session.is_file())
        dev_build.isolate_generation(paths, dict(tools, rustc='b'))
        self.assertFalse(session.exists())
        old, = (Path(paths['target']) / 'saved-incremental').glob('*/unit/session')
        self.assertEqual(old.read_text(), 'previous')
        stale = dict(compatibility=dict(fields=dict(layout=paths, build={'channel':'b'})), jobs=2)
        dev_build.write(Path(paths['target']) / '.novarocks-build.json', dict(record_sha256='other'))
        with self.assertRaisesRegex(ValueError, 'superseded'):
            dev_build.verify_source(stale)

    def test_first_build_is_distinct_from_native_filter_and_test_failure(self):
        req = dict(self.req, user='ubuntu', home=str(self.root), tree='b'*40, test='rust',
                   build_owner=dict(uuid='original'), checkout=str(self.root.parent.parent / 'checkout'),
                   preparation_root=str(self.root), rust_filter='test(one)')
        volume = self.root / 'volume.json'
        dev_build.write(volume, dict(uuid='original', format_state='formatted', disk_id='d-volume'))
        job = workload.Workload(req, self.root, lambda *args, **kw: None)
        env = dev_build.environment(dev_build.layout(self.root), 6, '1.100.1')
        calls = []
        def run(args, **kwargs):
            calls.append((args, kwargs.get('build_env', job.env).copy()))
            return SimpleNamespace(returncode=7 if 'exec-argv' in args else 0)
        job.env.update(CARGO_BUILD_JOBS='6', TEST_FIXTURE_SECRET='private-test-marker')
        job.command = run
        job.prepare_fixture = job.prepare_source = lambda: None
        job.binary = lambda name, receipt: self.root / name
        with (patch.object(dev_build, 'DISK', volume),
              patch.object(dev_build, 'prepare', return_value=(env, {}, 'compiler', [])),
              patch.object(dev_build, 'finish') as capture):
            self.assertEqual(job.execute(), 7)
        first, select, execute = calls
        self.assertNotIn('TEST_FIXTURE_SECRET', first[1])
        self.assertIn('prepare', first[0])
        self.assertEqual(first[0][-1], capture.call_args.args[0])
        self.assertEqual(first[0][-1], select[0][select[0].index('--prepared') + 1])
        self.assertEqual(select[0][-2:], ['-E', 'test(one)'])
        self.assertEqual(execute[1]['TEST_FIXTURE_SECRET'], 'private-test-marker')
        self.assertEqual(execute[1]['NOVAROCKS_BIN'], str(self.root / 'novarocks'))
        self.assertEqual(capture.call_args.args[2]['disk_id'], 'd-volume')

    def test_retained_checkout_rejects_redirects_and_unknown_layouts(self):
        run = self.root / 'task' / '1' / 'rounds' / '1'
        run.mkdir(parents=True)
        path = self.root / 'build' / 'checkout'
        request = dict(checkout_layout='fixed', checkout=str(path))
        self.assertEqual(path, dev_privileged.verify_checkout(request, run))
        for bad in (dict(checkout=str(self.root / 'checkout')), dict(checkout_layout='unknown')):
            with self.assertRaises(ValueError):
                dev_privileged.verify_checkout({**request, **bad}, run)
        (self.root / 'build').symlink_to(run)
        with self.assertRaisesRegex(ValueError, 'conflicts'):
            dev_privileged.verify_checkout(request, run)

    def test_worker_launch_grants_native_roles_the_local_rust_service_fd_limit(self):
        request = dict(self.req, deadline=(datetime.now(timezone.utc) + timedelta(minutes=5)).isoformat())
        account = SimpleNamespace(pw_uid=1000, pw_gid=1000, pw_name='ubuntu', pw_dir='/home/ubuntu')
        with patch.object(dev_privileged, 'authority', return_value=(request, self.root, account)), \
                patch.object(dev_privileged.subprocess, 'run') as launch:
            dev_privileged.execute('start', self.root)
        self.assertIn('--property=LimitNOFILE=65536', launch.call_args.args[0])

    def test_fixture_checks_the_regional_native_and_compatible_bindings_for_each_role(self):
        run = self.root / 'rounds' / '2'
        run.mkdir(parents=True)
        store = dict(kind='aliyun-oss', region='cn-beijing', bucket='test-bucket',
                     role_name='test-role', root_prefix='tasks/test/1/')
        request = dict(self.req, object_store=store, preparation_root=str(self.root), checkout=str(self.root / 'checkout'),
                       preparation_sha=self.req['sha'], image_mode='cold', qualify=False)
        job = workload.Workload(request, run, lambda *args, **kwargs: None)
        publication = job.checkout / 'docker/iceberg-rest/runtime/local'
        publication.mkdir(parents=True)
        config = publication / 'sql-test.toml'
        sdk_host = 'oss-cn-beijing-internal.aliyuncs.com'
        s3_host = 's3.' + sdk_host
        native, compatible = 'https://' + sdk_host, 'https://' + s3_host
        runner = {'fixture_object_store_kind': 'aliyun-oss', 'oss_endpoint': compatible,
                  'oss_native_endpoint': native, 'oss_region': store['region'],
                  'oss_path_style': 'false'}
        config.write_text('[env]\n' + ''.join(f'{key} = {json.dumps(value)}\n' for key, value in runner.items()))
        compose_env = publication / 'compose.env'
        compose_env.write_text("REST_IMAGE='test-rest'\n")
        (publication / 'spark-defaults.conf').write_text(
            f'spark.sql.catalog.ice_rest.s3.endpoint {compatible}\n'
            f'spark.sql.catalog.ice_rest.client.region {store["region"]}\n'
            f'spark.hadoop.fs.s3a.endpoint {compatible}\n'
            f'spark.hadoop.fs.s3a.endpoint.region {store["region"]}\n')
        env = dict(NOVA_ENV_OBJECT_STORE_CONFIG=str(run / 'object-store.json'),
                   NOVA_ENV_OBJECT_STORE_KIND='aliyun-oss', NOVA_OSS_ROLE_NAME='test-role',
                   NOVAROCKS_SQL_TEST_CONFIG=str(config), NOVA_ENV_COMPOSE_PROJECT='nr-fixture-shared',
                   NOVA_OSS_S3_ENDPOINT=compatible, NOVA_OSS_REGION=store['region'],
                   NOVA_OSS_OPS_PYTHON='/test/python', CARGO_BUILD_JOBS='6',
                   NOVAROCKS_SPARK_S3_ENDPOINT=compatible, NOVA_ENV_COMPOSE_ENV=str(compose_env))
        properties = (f's3.endpoint={native}\ns3.region={store["region"]}\n'
                      's3.path-style-access=false\nfs.s3.enabled=true\niceberg.catalog.type=rest\n')
        for role, env_key in workload.ROLE_ETC.items():
            root = publication / 'roles' / role
            env[env_key] = str(root)
            role_catalog = root / 'catalog/ice_rest.properties'
            role_extension = root / 'novarocks/catalog-extensions/ice_rest.properties'
            for path in (role_catalog, role_extension):
                path.parent.mkdir(parents=True, exist_ok=True)
            role_catalog.write_text(properties + 's3.aws-secret-key=private-test-marker\n')
            role_extension.write_text('s3.storage-protocol=oss\n')
            role_catalog.with_name('ice_rest_mv.properties').write_bytes(role_catalog.read_bytes())
            role_extension.with_name('ice_rest_mv.properties').write_bytes(role_extension.read_bytes())
        with patch.object(job, 'command') as command, \
                patch.object(workload.grp, 'getgrnam', return_value=SimpleNamespace(gr_gid=1000)):
            for endpoint in ('https://' + sdk_host, 'https://s3.oss-cn-shanghai-internal.aliyuncs.com',
                             'http://' + s3_host, 'https://' + s3_host):
                with self.subTest(endpoint=endpoint):
                    env['AWS_S3_ENDPOINT'] = endpoint
                    swap = {'path':'/swapfile','file_bytes':16*1024**3,'swappiness':60,'active':True}
                    command.side_effect = [SimpleNamespace(stdout=json.dumps({'host': {'swap': swap}}).encode()),
                                           SimpleNamespace(stdout=b'\0'.join(f'{k}={v}'.encode() for k,v in env.items()))]
                    if endpoint == 'https://' + s3_host:
                        job.prepare_fixture()
                        receipt = workload.read_json(run / 'fixture.json')
                        self.assertEqual((receipt['endpoint'], receipt['native_endpoint']), (s3_host, sdk_host))
                        self.assertEqual(receipt['candidate_sha'], self.req['sha'])
                        self.assertEqual(receipt['preparation_sha'], self.req['sha'])
                        self.assertEqual(set(receipt['role_storage']), set(workload.ROLE_ETC))
                        for storage in receipt['role_storage'].values():
                            self.assertEqual(set(storage), {'ice_rest', 'ice_rest_mv'})
                            self.assertEqual(storage['ice_rest'][workload.STORAGE_PROTOCOL], 'oss')
                            self.assertEqual(storage['ice_rest']['s3.endpoint'], native)
                        self.assertNotIn('private-test-marker', (run / 'fixture.json').read_text())
                        self.assertTrue({sdk_host, s3_host} <= set(job.env['NO_PROXY'].split(',')))
                    else:
                        with self.assertRaisesRegex(ValueError, 'fixture S3 endpoint'):
                            job.prepare_fixture()

            foreign_config = publication.parent / 'sql-test.toml'
            foreign_config.write_bytes(config.read_bytes())
            env['NOVAROCKS_SQL_TEST_CONFIG'] = str(foreign_config)
            command.side_effect = [SimpleNamespace(stdout=json.dumps({'host': {'swap': swap}}).encode()),
                                   SimpleNamespace(stdout=b'\0'.join(f'{k}={v}'.encode() for k, v in env.items()))]
            with self.assertRaisesRegex(ValueError, 'outside the generated fixture directory'):
                job.prepare_fixture()

        root = publication / 'roles/worker2'
        for relative, original, altered, message in (
                ('catalog/ice_rest.properties', properties, properties.replace(native, compatible), 'worker2 ice_rest'),
                ('novarocks/catalog-extensions/ice_rest.properties', 's3.storage-protocol=oss\n',
                 's3.storage-protocol=s3\n', 'worker2 ice_rest'),
                ('catalog/ice_rest.properties', properties, properties.replace('type=rest', 'type=hive_metastore'),
                 'worker2 ice_rest')):
            path = root / relative
            with self.subTest(relative=relative):
                path.write_text(altered)
                with self.assertRaisesRegex(ValueError, message):
                    workload.fixture_transport_facts(publication, env, store, runner)
                path.write_text(original)

    def test_golden_and_actual_role_and_cleanup_witnesses(self):
        procs = [{'role': role, 'pid': n+11, 'process_start_token': 's'+str(n)}
                 for n, role in enumerate(('coordinator', 'worker-0', 'worker-1', 'worker-2'))]
        run = {'kind':'run','mode':'verify','source':{'commit':self.req['sha'],'dirty':False},
               'topology':{'cluster_mode':'cross-process','cluster_size':3}}
        case = {'kind':'case','case':workload.CASE,'suite':workload.SUITE,'status':'pass',
                'oracle':{'executed':[{'step':n,'kind':'result_set','outcome':'pass'} for n in (3,5)]}}
        suite = {'kind':'suite','suite':workload.SUITE,'inputs_stable':True,'executed_cases':[workload.CASE],
                 'cleanup':{'status':'ok'}}
        server = {'kind':'server','role_launches':procs,'cleanup':{'status':'ok','writer_exit_observed':True,
                                                                   'residual_pids':[]}}
        fixture = {'kind':'fixture','shutdown':{'status':'ok','errors':[]}}
        end = {'kind':'end','completed':True,'totals':{'pass':1,'fail':0,'not_run':0},'exit_code':0}

        def evaluate():
            path=self.root/'results.jsonl'
            path.write_text(''.join(json.dumps(x)+'\n' for x in (run,case,suite,server,fixture,end)))
            return workload.sql_verdict(path,self.req['sha'],{workload.CASE})

        self.assertEqual(evaluate(),{'sql':'passed','cleanup':'passed','writers_exited':True,'runner_exit':0})
        server['cleanup']['residual_pids']=[15]
        self.assertEqual(evaluate()['cleanup'],'failed')
        self.assertEqual(evaluate()['sql'],'passed')
        case['oracle']['executed'].pop()
        self.assertEqual(evaluate()['sql'],'failed')
        case['oracle']['executed'].append({'step':5,'kind':'result_set','outcome':'pass'})
        procs.pop()
        self.assertEqual(evaluate()['sql'],'failed')

    def test_incremental_reads_wait_for_newline(self):
        path=self.root/'steps'
        self.assertEqual(dev_round.read_lines(path,0),([],0))
        path.write_bytes(b'{"n":1}\n{"n":')
        got,offset=dev_round.read_lines(path,0)
        self.assertEqual(got,[{'n':1}])
        with path.open('ab') as out: out.write(b'2}\n')
        self.assertEqual(dev_round.read_lines(path,offset),([{'n':2}],path.stat().st_size))

    def test_collection_is_repeatable_and_excludes_private_material(self):
        (self.root/'end.json').write_text(json.dumps(self.end))
        (self.root/'events.jsonl').write_text('event\n')
        (self.root/'source.bundle').write_bytes(b'candidate')
        (self.root/'secret').write_text('not evidence')
        (self.root/'fixture.json').symlink_to(self.root/'secret')
        with patch.object(dev_round,'unit_state',return_value={'ActiveState':'active','SubState':'running'}):
            self.assertEqual(dev_round.status(self.root,self.req)['state'],'running')
            with self.assertRaises(ValueError):
                dev_round.collect(self.root,self.req)
        def archive():
            with patch.object(dev_round.sys,'stdout') as out:
                out.buffer=io.BytesIO()
                dev_round.collect(self.root,self.req)
                return out.buffer.getvalue()
        with patch.object(dev_round,'unit_state',return_value={'ActiveState':'active','SubState':'exited'}):
            a=archive()
            self.assertEqual(a,archive())
            with tarfile.open(fileobj=io.BytesIO(a)) as tar:
                self.assertEqual(set(tar.getnames()),{'end.json','events.jsonl'})
                self.assertEqual(json.load(tar.extractfile('end.json')),self.end)

    @unittest.skipUnless(platform.system()=='Linux','Linux inotify is required')
    def test_observer_is_ready_before_a_new_partial_sql_event(self):
        from multiprocessing import Process, Pipe
        parent, child = Pipe(False)
        def observe():
            with patch.object(dev_round,'send',side_effect=child.send):
                dev_round.observe(self.root,self.req)
        proc=Process(target=observe); proc.start()
        self.addCleanup(lambda: (proc.terminate(),proc.join()) if proc.is_alive() else None)
        self.assertTrue(parent.poll(5))
        self.assertEqual(parent.recv()['kind'],'ready')
        steps=self.root/'verified-steps.jsonl'
        with steps.open('wb',buffering=0) as stream:
            stream.write(b'{"kind":"verified_step","query_id":"q"')
            self.assertFalse(parent.poll(.15))
            stream.write(b'}\n')
        self.assertTrue(parent.poll(5))
        self.assertEqual(parent.recv()['query_id'],'q')
        workload.write_json(self.root/'end.json',self.end)
        self.assertTrue(parent.poll(5))
        self.assertEqual(parent.recv(),self.end)
        proc.join(5); self.assertEqual(proc.exitcode,0)
