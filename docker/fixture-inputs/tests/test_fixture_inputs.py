from __future__ import annotations

from contextlib import contextmanager
import json
import os
import signal
import subprocess
import time
import hashlib
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import fixture_inputs as inputs
import provision
import python_environment


class FixtureInputsTest(unittest.TestCase):
    """Build only absent targets; environment differences are not admission facts."""

    @contextmanager
    def fake_docker(self, root, mode="ok", *, alias=False):
        """Exercise acquisition and custody with observable fake Docker resources."""
        command = root / 'docker'
        command.write_text(r'''#!/usr/bin/env python3
import json,os,sys,time
from pathlib import Path
root=Path(os.environ['FAKE_DOCKER_ROOT']); args=sys.argv[1:]
with (root/'commands').open('a') as f: f.write(json.dumps(args)+'\n')
mode=os.environ['FAKE_DOCKER_MODE']; cid='a'*64
if args[:2]==['image','inspect']:
    if (root/'alias').exists() or (args[2]=='source:42' and (root/'source').exists()):
        print(json.dumps({'Id':'sha256:actual', 'Os':'linux', 'Architecture':'amd64'}))
    else:
        print('Error: No such image: '+args[2],file=sys.stderr);sys.exit(1)
elif args[0]=='pull':
    print('pull progress from Docker',flush=True);(root/'source').touch()
elif args[0]=='tag': (root/'alias').touch()
elif args[0]=='run':
    if mode=='no-cid':
        print('creation transport failed',file=sys.stderr);sys.exit(9)
    Path(args[args.index('--cidfile')+1]).write_text(cid);(root/'present').touch()
    if mode in ('timeout','cleanup-fail','signal','daemon-lost'): time.sleep(30)
    if mode=='command-fail':
        print('check failed',file=sys.stderr);sys.exit(7)
    if mode!='remains': (root/'present').unlink()
    if mode=='aws': print('Version: 1.0.1425\nRelease date: fixture\nCommit: fixture')
    else: print('wrong version' if mode=='mismatch' else 'Trino CLI 42')
elif args[:2]==['rm','-f']:
    if mode=='cleanup-fail':
        print('cannot remove owned container',file=sys.stderr);sys.exit(3)
    (root/'present').unlink(missing_ok=True)
elif args[:2]==['container','inspect']:
    if mode in ('cleanup-fail','daemon-lost'):
        print('Cannot connect to Docker daemon',file=sys.stderr);sys.exit(1)
    if (root/'present').exists(): print(json.dumps({'Id':cid}))
    else:
        print('Error: No such container: '+cid,file=sys.stderr);sys.exit(1)
else: sys.exit(13)
''')
        command.chmod(0o755)
        if alias: (root / 'alias').touch()
        with mock.patch.dict(os.environ, {'PATH':str(root)+os.pathsep+os.environ['PATH'],
                'FAKE_DOCKER_ROOT':str(root), 'FAKE_DOCKER_MODE':mode}):
            yield

    def trino_recipe(self):
        return {'schema':1, 'images':{'trino':{'source':'source', 'version':'42',
            'creation_check':'trino-cli-version', 'jdbc_artifact':'driver.jar',
            'variants':{'linux/arm64':{'platform':'linux/arm64','alias':'fixture:42'}}}},
            'artifacts':{'driver.jar':{'url':'https://example.invalid/42/driver.jar'}},
            'derived_images':{}, 'python_environments':{}}

    def commands(self, root):
        return [json.loads(line) for line in (root / 'commands').read_text().splitlines()]

    def test_mysql_lines_select_one_native_image_without_other_inputs(self):
        for platform in ("linux/amd64", "linux/arm64"):
            for name, tag in (("mysql-8", "8.4.13.1"), ("mysql-9", "9.7.4.1")):
                with self.subTest(platform=platform, name=name):
                    recipe = inputs.load_inputs(ROOT / "versions.json", platform=platform,
                                                consumer=f"image:{name}")
                    self.assertEqual(recipe["images"], {
                        name: {"source": "mysql", "version": tag, "platform": platform,
                               "alias": f"novarocks/fixture-mysql:{tag}"}
                    })
                    for kind in ("artifacts", "derived_images", "python_environments"):
                        self.assertEqual(recipe[kind], {})

    def test_aws_emulator_requires_an_explicit_local_image(self):
        for arch in ("amd64", "arm64"):
            recipe = inputs.load_inputs(ROOT / "versions.json", platform=f"linux/{arch}", consumer="aws-emulator")
            self.assertEqual(set(recipe["images"]), {"aws-emulator"})
            self.assertFalse(recipe["artifacts"] or recipe["derived_images"])
            with tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                with self.fake_docker(root), self.assertRaisesRegex(inputs.FixtureInputError, "local fixture"):
                    self.builder(root, recipe).prepare("aws-emulator")
                self.assertEqual([cmd[0] for cmd in self.commands(root)], ["image"])

    def test_aws_emulator_checks_the_bound_id_offline(self):
        recipe = inputs.load_inputs(ROOT / "versions.json", platform="linux/amd64", consumer="aws-emulator")
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            builder = self.builder(root, recipe)
            with self.fake_docker(root, mode="mismatch", alias=True), self.assertRaisesRegex(
                    inputs.FixtureInputError, "version mismatch"):
                builder.prepare("aws-emulator")
            with self.fake_docker(root, mode="aws", alias=True):
                result = builder.prepare("aws-emulator")
            self.assertEqual(result["images"]["aws-emulator"]["image_id"], "sha256:actual")
            checks = [cmd for cmd in self.commands(root) if cmd[0] == "run"]
            self.assertEqual(len(checks), 2)
            for cmd in checks:
                self.assertEqual(cmd[-4:], ["--network", "none", "sha256:actual", "--version"])
                self.assertEqual(cmd[cmd.index("--pull") + 1], "never")
            self.assertFalse((root / "present").exists())

    def test_aws_emulator_interrupted_start_removes_only_the_owned_container(self):
        recipe = inputs.load_inputs(ROOT / "versions.json", platform="linux/amd64", consumer="aws-emulator")
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            builder = self.builder(root, recipe)
            builder.timeout = 3
            with self.fake_docker(root, mode="timeout", alias=True), self.assertRaisesRegex(
                    inputs.FixtureInputError, "timed out.*cleanup=confirmed absent"):
                builder.prepare("aws-emulator")
            self.assertEqual([cmd for cmd in self.commands(root) if cmd[0] == "rm"],
                             [["rm", "-f", "a" * 64]])
            self.assertFalse((root / "present").exists())

    def test_directory_image_is_an_independent_native_input(self):
        for arch in ("arm64", "amd64"):
            platform = f"linux/{arch}"
            recipe = inputs.load_inputs(ROOT / "versions.json", platform=platform, consumer="image:ldap")
            self.assertEqual(set(recipe["images"]), {"ldap"})
            self.assertEqual(recipe["images"]["ldap"]["platform"], platform)
            with tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                with self.fake_docker(root, alias=True):
                    result = self.builder(root, recipe).image("images", "ldap")
                self.assertEqual(result["image_id"], "sha256:actual")
                self.assertEqual([cmd[0] for cmd in self.commands(root)], ["image"])

    def test_missing_reference_alias_is_checked_before_tagging(self):
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary)
            recipe=inputs.resolve_inputs(self.trino_recipe(),'linux/arm64',consumer='image:trino')
            builder=self.builder(root,recipe)
            with self.fake_docker(root): result=builder.image('images','trino')
            self.assertEqual(result, {'alias':'fixture:42','image_id':'sha256:actual','platform':'linux/arm64','version':'42'})
            commands=self.commands(root)
            self.assertEqual([c[0] for c in commands],['image','image','pull','image','run','container','tag'])
            self.assertIn('--pull',commands[4]);self.assertIn('never',commands[4])
            self.assertFalse((root/'present').exists())
            self.assertFalse(list((root/'builds').glob('fixture-image-check-*')))

    def test_reference_creation_mismatch_does_not_tag(self):
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary)
            builder=self.builder(root,inputs.resolve_inputs(self.trino_recipe(),'linux/arm64',consumer='image:trino'))
            with self.fake_docker(root,'mismatch'):
                with self.assertRaisesRegex(inputs.FixtureInputError,'mismatch.*wrong version.*cleanup=confirmed absent'):
                    builder.image('images','trino')
            self.assertNotIn('tag',[c[0] for c in self.commands(root)])

    def test_existing_reference_alias_is_not_checked(self):
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary)
            builder=self.builder(root,inputs.resolve_inputs(self.trino_recipe(),'linux/arm64',consumer='image:trino'))
            with self.fake_docker(root,alias=True): builder.image('images','trino')
            self.assertEqual([c[0] for c in self.commands(root)],['image'])

    def test_unknown_creation_check_is_rejected(self):
        recipe=self.trino_recipe();recipe['images']['trino']['creation_check']='guess'
        with mock.patch.object(inputs,'read_json',return_value=recipe):
            with self.assertRaisesRegex(inputs.FixtureInputError,'unknown fixture creation_check'):
                inputs.read_recommendations(Path('unused'))

    def test_jdbc_artifact_must_exist_and_match_image_version(self):
        for artifacts in ({}, {'driver.jar':{'url':'https://example.invalid/41/driver.jar'}}):
            recipe=self.trino_recipe();recipe['artifacts']=artifacts
            with mock.patch.object(inputs,'read_json',return_value=recipe):
                with self.assertRaises(inputs.FixtureInputError): inputs.read_recommendations(Path('unused'))

    def test_owned_check_waits_for_explicit_absence(self):
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary)
            with self.fake_docker(root):
                result=inputs.run_owned_check('sha256:actual','linux/arm64',work_dir=root)
            self.assertEqual(result.stdout,'Trino CLI 42\n')
            self.assertEqual([c[0] for c in self.commands(root)],['run','container'])

    def test_owned_check_timeout_removes_exact_cid_and_keeps_primary(self):
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary)
            with self.fake_docker(root,'timeout'):
                with self.assertRaisesRegex(inputs.FixtureInputError,'timed out.*cleanup=confirmed absent: '+ 'a'*64):
                    inputs.run_owned_check('sha256:actual','linux/arm64',timeout_seconds=3,work_dir=root)
            self.assertEqual(self.commands(root)[1],['rm','-f','a'*64])
            self.assertFalse((root/'present').exists())

    def test_owned_check_cleanup_failure_keeps_original_and_identity(self):
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary)
            with self.fake_docker(root,'cleanup-fail'):
                with self.assertRaisesRegex(inputs.FixtureInputError,'timed out.*cleanup=failed:.*Cannot connect'):
                    inputs.run_owned_check('sha256:actual','linux/arm64',timeout_seconds=3,work_dir=root)
            self.assertEqual(next(root.glob('fixture-image-check-*/container-id')).read_text(),'a'*64)
            self.assertTrue((root/'present').exists())

    def test_owned_check_without_cid_does_not_guess_cleanup_target(self):
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary)
            with self.fake_docker(root,'no-cid'):
                with self.assertRaisesRegex(inputs.FixtureInputError,'command failed.*creation transport failed.*creation outcome unknown'):
                    inputs.run_owned_check('sha256:actual','linux/arm64',work_dir=root)
            self.assertEqual([c[0] for c in self.commands(root)],['run'])

    def test_owned_check_failed_command_is_removed(self):
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary)
            with self.fake_docker(root,'command-fail'):
                with self.assertRaisesRegex(inputs.FixtureInputError,'command failed.*check failed.*cleanup=confirmed absent'):
                    inputs.run_owned_check('sha256:actual','linux/arm64',work_dir=root)
            self.assertFalse((root/'present').exists())

    def test_owned_check_unconfirmed_normal_exit_is_reclaimed_and_rejected(self):
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary)
            with self.fake_docker(root,'remains'):
                with self.assertRaisesRegex(inputs.FixtureInputError,'initial removal confirmation failed.*cleanup=confirmed absent'):
                    inputs.run_owned_check('image','linux/arm64',timeout_seconds=3,work_dir=root)
            self.assertFalse((root/'present').exists())
            self.assertIn(['rm','-f','a'*64],self.commands(root))

    def test_owned_check_daemon_loss_never_claims_absence(self):
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary)
            with self.fake_docker(root,'daemon-lost'):
                with self.assertRaisesRegex(inputs.FixtureInputError,'timed out.*cleanup=failed:.*Cannot connect'):
                    inputs.run_owned_check('image','linux/arm64',timeout_seconds=3,work_dir=root)
            self.assertTrue(list(root.glob('fixture-image-check-*/container-id')))

    def check_signal_settles_custody(self, cancellation):
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary)
            with self.fake_docker(root,'signal'):
                env={**os.environ,'PYTHONPATH':str(ROOT)}
                code="from pathlib import Path; from fixture_inputs import run_owned_check; run_owned_check('image','linux/arm64',timeout_seconds=3,work_dir=Path("+repr(str(root))+"))"
                child=subprocess.Popen([sys.executable,'-c',code],env=env,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
                try:
                    until=time.monotonic()+5
                    while not (root/'present').exists() and child.poll() is None and time.monotonic()<until: time.sleep(.01)
                    self.assertTrue((root/'present').exists())
                    child.send_signal(cancellation)
                    _,err=child.communicate(timeout=5)
                    self.assertNotEqual(child.returncode,0)
                    self.assertIn(signal.Signals(cancellation).name,err);self.assertIn('cleanup=confirmed absent',err)
                    self.assertFalse((root/'present').exists())
                finally:
                    if child.poll() is None: child.kill();child.communicate()

    def test_owned_check_sigterm_settles_custody(self):
        self.check_signal_settles_custody(signal.SIGTERM)

    def test_owned_check_sigint_settles_custody(self):
        self.check_signal_settles_custody(signal.SIGINT)

    def test_without_spark_prepares_and_publishes_every_other_image(self):
        for consumer, images in provision._COMPOSE_IMAGES.items():
            spark = images['SPARK_IMAGE']
            prepared = []
            builder = provision.InputBuilder.__new__(provision.InputBuilder)
            builder.inputs, builder.outputs, builder.store = {'platform': 'p'}, {}, Path('store')
            builder.image = lambda kind, name: prepared.append((kind, name))
            builder.python = lambda name: prepared.append(('python_environments', name))
            builder.prepare(consumer, frozenset({spark}))
            self.assertEqual(prepared, [root for root in provision.CONSUMER_INPUT_ROOTS[consumer] if root != spark])
            result = {'python_environments': {'oss-sdk': {'path': '/python'}}}
            for kind, name in images.values():
                if (kind, name) != spark:
                    result.setdefault(kind, {})[name] = {'alias': name}
            with tempfile.TemporaryDirectory() as temporary:
                path = Path(temporary) / 'compose.env'
                provision.write_compose_env(path, result, consumer, frozenset({spark}))
                self.assertNotIn('SPARK_IMAGE', path.read_text())
                self.assertIn('REST_MV_IMAGE', path.read_text())

    def test_oss_rest_uses_only_the_v2_adapter_while_spark_also_builds_hadoop_s3a(self):
        selected = inputs.load_inputs(ROOT / 'versions.json', platform='linux/amd64', consumer='iceberg-rest-oss')
        for name in ('iceberg-rest-oss', 'rest-mv-oss', 'iceberg-spark-oss'):
            with self.subTest(name=name):
                recipe = selected['derived_images'][name]
                spark = name == 'iceberg-spark-oss'
                self.assertEqual(recipe['build_args']['SERVICE_KIND'], 'spark' if spark else 'rest')
                jars = recipe['artifacts']
                self.assertTrue(any(j.startswith('iceberg-aws-bundle-') for j in jars))
                self.assertEqual(any(j.startswith('aws-java-sdk-bundle-') for j in jars), spark)

    def test_result_file_is_complete_despite_cold_pull_diagnostics(self):
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary);recipe=root/'versions.json';recipe.write_text(json.dumps(self.trino_recipe()))
            result=root/'result.json'
            command=[sys.executable,str(ROOT/'provision.py'),'--store',str(root/'store'),'--versions',str(recipe),
                     '--consumer','image:trino','--platform','linux/arm64']
            with self.fake_docker(root):
                completed=subprocess.run([*command,'--result',str(result)],text=True,capture_output=True)
                self.assertEqual(completed.returncode,0,completed.stderr)
                value=json.loads(result.read_text())
                self.assertEqual(value['images']['trino']['version'],'42')
                self.assertEqual(completed.stdout,'pull progress from Docker\n')
                self.assertIn('NOVA_FIXTURE_INPUT '+json.dumps({'action':'image_pull','input':'trino'}),completed.stderr)
                reused=subprocess.run(command,text=True,capture_output=True)
                self.assertEqual(json.loads(reused.stdout),value)
                self.assertNotIn('NOVA_FIXTURE_INPUT ',reused.stderr)
                (root/'alias').unlink()
                failed=subprocess.run([*command,'--result',str(root/'failed.json')],env={**os.environ,'FAKE_DOCKER_MODE':'mismatch'},text=True,capture_output=True)
                self.assertNotEqual(failed.returncode,0)
                self.assertFalse((root/'failed.json').exists())
            self.assertFalse(list(root.glob('.result.json.*.tmp')))

    def test_platform_selection_keeps_recipe_dependencies(self):
        arm = inputs.load_inputs(ROOT / 'versions.json', platform='linux/arm64', consumer='iceberg-rest')
        self.assertEqual(arm['images']['iceberg-rest']['version'], '1.10.1')
        self.assertFalse(arm['python_environments'])
        oss = inputs.load_inputs(ROOT / 'versions.json', platform='linux/amd64', consumer='iceberg-rest-oss')
        self.assertNotIn('minio', oss['derived_images'])
        self.assertEqual(set(oss['python_environments']), {'oss-sdk'})
        order = inputs.derived_build_order(oss)
        self.assertLess(order.index('iceberg-spark'), order.index('iceberg-spark-oss'))
        with self.assertRaisesRegex(inputs.FixtureInputError, 'unsupported fixture input platform'):
            inputs.load_inputs(ROOT / 'versions.json', platform='linux/arm64', consumer='iceberg-rest-oss')

    def test_gateway_and_database_are_one_opt_in_consumer(self):
        definitions = inputs.read_recommendations(ROOT / 'versions.json')
        services = {'trino-gateway', 'gateway-postgres'}
        for platform in ('linux/arm64', 'linux/amd64'):
            selected = inputs.resolve_inputs(definitions, platform, consumer='trino-gateway')
            self.assertEqual(set(selected['images']), services)
            self.assertEqual({v['platform'] for v in selected['images'].values()}, {platform})
            self.assertFalse(selected['derived_images'])
            self.assertFalse(selected['artifacts'])
            for name in ('image:trino', 'iceberg-rest'):
                regular = inputs.resolve_inputs(definitions, platform, consumer=name)
                self.assertTrue(services.isdisjoint(regular['images']))

    def test_helm_directory_closure_is_limited_to_the_locked_chart_and_image(self):
        definitions = inputs.read_recommendations(ROOT / 'versions.json')
        name = 'trino-helm-directories'
        recipe = definitions['derived_directories'][name]
        for platform in ('linux/arm64', 'linux/amd64'):
            selected = inputs.resolve_inputs(definitions, platform, consumer=f'directory:{name}')
            self.assertEqual(selected['derived_directories'], {name: recipe})
            self.assertEqual(set(selected['images']), {recipe['helm_image']})
            self.assertEqual(set(selected['artifacts']), {recipe['chart_artifact']})
            self.assertFalse(selected['derived_images'])
            self.assertFalse(selected['python_environments'])
            self.assertEqual(selected['images'][recipe['helm_image']]['platform'], platform)
            self.assertRegex(selected['images'][recipe['helm_image']]['digest'], r'^sha256:[0-9a-f]{64}$')
        ordinary = inputs.resolve_inputs(definitions, 'linux/arm64', consumer='iceberg-rest')
        self.assertNotIn(recipe['helm_image'], ordinary['images'])
        self.assertFalse(ordinary['derived_directories'])

    def helm_maps(self):
        def resource(component, data):
            return {'kind': 'ConfigMap', 'metadata': {'labels': {
                'app.kubernetes.io/component': component}}, 'data': data}

        common = {
            'node.properties': 'node.environment=values-test\n',
            'jvm.config': '-server\n-Xmx8G\n',
            'log.properties': 'io.trino=INFO\n',
        }
        return [
            resource('coordinator', {**common, 'config.properties': 'coordinator=true\n\n'}),
            resource('coordinator', None),
            resource('worker', {**common, 'config.properties': 'coordinator=false\n'}),
            resource('catalogs', {'tpch.properties': 'connector.name=tpch\ntpch.splits-per-node=1\n'}),
        ]

    def test_helm_role_files_keep_literal_configmap_bytes_and_entry_names(self):
        configmaps = self.helm_maps()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            inputs.write_trino_helm_directories(configmaps, root)
            for role, source in (('fe', configmaps[0]), ('be', configmaps[2])):
                base = root / role
                self.assertEqual({file.name for file in base.iterdir()}, {*source['data'], 'catalog'})
                for name, contents in source['data'].items():
                    self.assertEqual((base / name).read_bytes(), contents.encode())
                self.assertEqual(
                    (base / 'catalog/tpch.properties').read_bytes(),
                    configmaps[3]['data']['tpch.properties'].encode(),
                )

    def test_duplicate_or_traversing_helm_configmaps_are_rejected_before_writes(self):
        for change in ('duplicate', 'invalid-name', 'missing-node'):
            with self.subTest(change=change), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                configmaps = self.helm_maps()
                if change == 'duplicate':
                    configmaps.append(configmaps[0])
                elif change == 'invalid-name':
                    configmaps[3]['data']['../outside.properties'] = 'unexpected'
                else:
                    del configmaps[2]['data']['node.properties']
                with self.assertRaises(inputs.FixtureInputError):
                    inputs.write_trino_helm_directories(configmaps, root)
                self.assertFalse(list(root.iterdir()))

    def test_helm_directory_reuses_the_exact_published_receipt_without_dependencies(self):
        name = 'trino-helm-directories'
        recipe = inputs.load_inputs(ROOT / 'versions.json', platform='linux/arm64', consumer=f'directory:{name}')
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            builder = self.builder(root, recipe)
            chart_path = root / 'verified-chart'
            runtime = {'platform': 'linux/arm64', 'image_id': 'sha256:actual'}
            literal = b'rendered Helm source bytes\n'

            def render(_image, _chart, work, **_options):
                (work / 'decoder').mkdir()
                (work / 'decoder/rendered.yaml').write_bytes(literal)
                return self.helm_maps()

            with mock.patch.object(builder, 'artifact', return_value=chart_path) as artifact, \
                 mock.patch.object(builder, 'image', return_value=runtime) as image, \
                 mock.patch.object(provision, 'helm_configmaps', side_effect=render) as helm:
                first = builder.prepare(f'directory:{name}')['derived_directories'][name]
                artifact.assert_called_once_with(recipe['derived_directories'][name]['chart_artifact'])
                image.assert_called_once_with('images', 'helm')
                self.assertEqual(helm.call_args.args[:2], (runtime, chart_path))
            self.assertEqual(Path(first['coordinator']).name, 'fe')
            self.assertEqual(Path(first['worker']).name, 'be')
            self.assertEqual(first['rendered_sha256'], inputs.sha256_bytes(literal))
            self.assertEqual(first['helm_image_id'], runtime['image_id'])
            with mock.patch.object(provision.InputBuilder, 'artifact', side_effect=AssertionError('artifact read')), \
                 mock.patch.object(provision.InputBuilder, 'image', side_effect=AssertionError('image check')), \
                 mock.patch.object(provision, 'helm_configmaps', side_effect=AssertionError('renderer launched')):
                another = provision.InputBuilder(root, ROOT, recipe)
                second = another.prepare(f'directory:{name}')['derived_directories'][name]
            self.assertEqual(second, first)

    def test_oss_python_abis_select_distinct_complete_closures_at_the_same_platform(self):
        def select(version):
            return inputs.load_inputs(ROOT / 'versions.json', platform='linux/amd64', consumer='python:oss-sdk',
                                      oss_sdk_python=version)
        legacy = select(None)
        self.assertEqual(legacy, select('3.14'))
        noble = select('3.12')
        old, new = [manifest['python_environments']['oss-sdk'] for manifest in (legacy, noble)]
        self.assertNotIn('storage_name', old)
        self.assertEqual(new['storage_name'], 'oss-sdk-3.12')
        self.assertEqual(set(new['packages']) - set(old['packages']), {'typing-extensions'})
        self.assertEqual(set(new['package_artifacts'].values()), set(noble['artifacts']))
        for name, filename in old['package_artifacts'].items():
            with self.subTest(name=name):
                if '-cp314-' in filename:
                    self.assertIn('-cp312-cp312-manylinux', new['package_artifacts'][name])
                    self.assertTrue(new['package_artifacts'][name].endswith('x86_64.whl'))
                else:
                    self.assertEqual(new['package_artifacts'][name], filename)
        for artifact in noble['artifacts'].values():
            self.assertGreater(artifact['bytes'], 0)
            self.assertRegex(artifact['sha256'], r'^[a-f0-9]{64}$')
            self.assertRegex(artifact['sha1'], r'^[a-f0-9]{40}$')
        with self.assertRaisesRegex(inputs.FixtureInputError, 'unsupported fixture Python version'):
            select('3.13')

    def test_side_by_side_sdk_reuses_only_the_requested_interpreter(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for version, location in (('3.14', 'oss-sdk'), ('3.12', 'oss-sdk-3.12')):
                python = root / 'python-environments' / location / 'bin/python'
                python.parent.mkdir(parents=True)
                python.touch()
            for version, location in (('3.12', 'oss-sdk-3.12'), ('3.14', 'oss-sdk')):
                selection = inputs.load_inputs(ROOT / 'versions.json', platform='linux/amd64',
                    consumer='python:oss-sdk', oss_sdk_python=version)
                builder = provision.InputBuilder(root, ROOT, selection)
                with mock.patch('python_environment.prepare_environment') as create:
                    output = builder.python('oss-sdk')
                self.assertEqual(Path(output['path']), root / 'python-environments' / location / 'bin/python')
                create.assert_not_called()

    def test_python_client_selection_needs_only_its_locked_wheels(self):
        selected = inputs.load_inputs(
            ROOT / 'versions.json', platform='linux/amd64', consumer='python:trino-client')
        self.assertFalse(selected['images'])
        self.assertFalse(selected['derived_images'])
        self.assertEqual(set(selected['python_environments']), {'trino-client'})
        environment = selected['python_environments']['trino-client']
        self.assertEqual(set(selected['artifacts']), set(environment['package_artifacts'].values()))
        self.assertTrue(all(name.endswith('.whl') for name in selected['artifacts']))
        self.assertEqual({Path(name).parent.name for name in selected['artifacts']},
                         {'oss-python', 'trino-python'})

    def test_python_consumers_default_to_the_host_and_images_to_linux(self):
        with mock.patch.object(inputs.host_platform, 'system', return_value='Darwin'), \
             mock.patch.object(inputs.host_platform, 'machine', return_value='arm64'):
            self.assertEqual(inputs.native_platform('python:trino-client'), 'darwin/arm64')
            self.assertEqual(inputs.native_platform('artifact:trino-jdbc-484.jar'), 'linux/arm64')
            self.assertEqual(inputs.native_platform(), 'linux/arm64')

    def test_platform_wheels_replace_only_their_own_packages(self):
        recipe = inputs.platform_recipe({
            'python_version': '3.14',
            'package_artifacts': {'pure': 'pure-any.whl'},
            'variants': {
                'linux/amd64': {'platform': 'linux/amd64', 'package_artifacts': {'native': 'native-linux.whl'}},
                'darwin/arm64': {'platform': 'darwin/arm64', 'package_artifacts': {'native': 'native-mac.whl'}},
            },
        }, 'darwin/arm64')
        self.assertEqual(recipe, {
            'python_version': '3.14', 'platform': 'darwin/arm64',
            'package_artifacts': {'pure': 'pure-any.whl', 'native': 'native-mac.whl'},
            'artifacts': ['pure-any.whl', 'native-mac.whl'],
        })

    def test_recipe_cycle_is_an_input_error(self):
        recipe = {'images': {}, 'artifacts': {}, 'derived_images': {
            'one': {'bases': {}, 'derived_bases': {'BASE': 'two'}, 'artifacts': []},
            'two': {'bases': {}, 'derived_bases': {'BASE': 'one'}, 'artifacts': []}}}
        with self.assertRaisesRegex(inputs.FixtureInputError, 'cycle'):
            inputs.selected_input_names(recipe, 'derived:one')

    def builder(self, root, recipe=None):
        if recipe is None:
            recipe = inputs.load_inputs(ROOT / 'versions.json', platform='linux/arm64', consumer='iceberg-rest')
        (root / 'builds').mkdir()
        return provision.InputBuilder(root, ROOT.parents[1], recipe)

    def test_existing_derived_target_does_not_resolve_or_prepare_its_dependencies(self):
        with tempfile.TemporaryDirectory() as temporary:
            builder = self.builder(Path(temporary))
            with mock.patch.object(provision, 'inspect_image', return_value={'Id': 'old-actual-image'}) as inspect, \
                 mock.patch.object(provision, 'run') as run, mock.patch.object(builder, 'artifact') as artifact:
                result = builder.image('derived_images', 'iceberg-spark')
            self.assertEqual('old-actual-image', result['image_id'])
            inspect.assert_called_once_with(builder.inputs['derived_images']['iceberg-spark']['alias'])
            run.assert_not_called()
            artifact.assert_not_called()

    def test_only_explicit_absence_fetches_recommended_version(self):
        with tempfile.TemporaryDirectory() as temporary:
            builder = self.builder(Path(temporary))
            item = builder.inputs['images']['iceberg-rest']
            with mock.patch.object(provision, 'inspect_image', side_effect=[None, None, {'Id': 'acquired'}]), \
                 mock.patch.object(provision, 'run') as run:
                result = builder.image('images', 'iceberg-rest')
            self.assertEqual('acquired', result['image_id'])
            self.assertEqual(run.call_args_list, [
                mock.call(['docker', 'pull', '--platform', 'linux/arm64', 'apache/iceberg-rest-fixture:1.10.1'], timeout_seconds=180),
                mock.call(['docker', 'tag', 'acquired', item['alias']])])

    def test_unavailable_docker_does_not_trigger_pull_or_build(self):
        with tempfile.TemporaryDirectory() as temporary:
            builder = self.builder(Path(temporary))
            with mock.patch.object(provision, 'inspect_image', side_effect=inputs.FixtureInputError('permission denied')), \
                 mock.patch.object(provision, 'run') as run:
                with self.assertRaisesRegex(inputs.FixtureInputError, 'permission denied'):
                    builder.image('images', 'iceberg-rest')
            run.assert_not_called()

    def test_docker_absence_is_distinct_from_failed_observation(self):
        with mock.patch.object(inputs.subprocess, 'run', return_value=mock.Mock(returncode=1, stderr='Error response from daemon: No such image: fixture:v1')):
            self.assertIsNone(inputs.inspect_image('fixture:v1'))
        with mock.patch.object(inputs.subprocess, 'run', return_value=mock.Mock(returncode=1, stderr='Cannot connect to the Docker daemon')):
            with self.assertRaisesRegex(inputs.FixtureInputError, 'Cannot connect'):
                inputs.inspect_image('fixture:v1')

    def test_corrupt_build_input_is_not_overwritten(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            builder = self.builder(root)
            data = b'correct'
            builder.inputs['artifacts']['input.jar'] = {'url': 'https://example.invalid/input.jar', 'bytes': len(data), 'sha1': hashlib.sha1(data).hexdigest()}
            (root / 'artifacts').mkdir()
            (root / 'artifacts/input.jar').write_bytes(b'corrupt')
            with mock.patch.object(provision, 'download') as download:
                with self.assertRaisesRegex(inputs.FixtureInputError, 'integrity mismatch'):
                    builder.artifact('input.jar')
            download.assert_not_called()
            self.assertEqual(b'corrupt', (root / 'artifacts/input.jar').read_bytes())

    def test_failed_download_keeps_its_partial_and_does_not_publish_target(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            builder = self.builder(root)
            builder.inputs['artifacts']['input.jar'] = {'url': 'https://example.invalid/input.jar', 'bytes': 4, 'sha1': 'unused'}
            def failed(url, path):
                path.write_bytes(b'partial')
                raise inputs.FixtureInputError('transfer failed')
            with mock.patch.object(provision, 'download', side_effect=failed):
                with self.assertRaisesRegex(inputs.FixtureInputError, 'transfer failed'):
                    builder.artifact('input.jar')
            self.assertFalse((root / 'artifacts/input.jar').exists())
            self.assertEqual(1, len(list((root / 'builds').glob('download-*/payload'))))

    def test_existing_sdk_is_used_without_package_or_directory_verification(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            builder = self.builder(root)
            builder.inputs['python_environments']['sdk'] = {'python_version': '3.14', 'artifacts': []}
            (root / 'python-environments/sdk/bin').mkdir(parents=True)
            (root / 'python-environments/sdk/bin/python').write_bytes(b'existing interpreter')
            with mock.patch('python_environment.prepare_environment') as prepare:
                value = builder.python('sdk')
            prepare.assert_not_called()
            self.assertEqual(str(root / 'python-environments/sdk/bin/python'), value['path'])

    def test_interrupted_owned_creation_never_reuses_a_half_installed_interpreter(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            selection = {"python_environments": {"oss-sdk": {"storage_name": "oss-sdk-3.12", "artifacts": []}}}
            builder = provision.InputBuilder(root, ROOT, selection)
            directory = root / "python-environments/oss-sdk-3.12"
            (directory / "bin").mkdir(parents=True)
            (directory / "bin/python").write_text("partial")
            pending = directory.with_name(".oss-sdk-3.12.installing")
            pending.touch()

            def install(recipe, inputs, store, target):
                self.assertFalse(target.exists())
                (target / "bin").mkdir(parents=True)
                (target / "bin/python").write_text("complete")

            with mock.patch("python_environment.prepare_environment", side_effect=install):
                output = builder.python("oss-sdk")
            self.assertEqual(Path(output["path"]).read_text(), "complete")
            self.assertFalse(pending.exists())

    def test_partial_existing_sdk_is_not_rebuilt(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            builder = self.builder(root)
            builder.inputs['python_environments']['sdk'] = {'python_version': '3.14', 'artifacts': []}
            (root / 'python-environments/sdk').mkdir(parents=True)
            with mock.patch('python_environment.prepare_environment') as prepare:
                with self.assertRaisesRegex(inputs.FixtureInputError, 'interpreter is unavailable'):
                    builder.python('sdk')
            prepare.assert_not_called()

    def locked_python_recipe(self):
        wheel = 'example/example.whl'
        return {
            'platform': 'linux/amd64',
            'artifacts': {wheel: {'sha256': 'wheel identity'}},
            'python_environments': {'client': {
                'python_version': '3.14', 'platform': 'linux/amd64', 'distribution': 'example',
                'packages': {'example': '1.0'}, 'package_artifacts': {'example': wheel},
                'definition_files': ['docker/fixture-inputs/python_environment.py'],
                'artifacts': [wheel], 'bootstrap_artifacts': [wheel], 'pip_artifact': wheel,
            }},
        }

    def test_locked_python_caches_exact_version_abi_and_dependency_recipe(self):
        def prepare(item, inputs, store, directory, *, executable):
            self.assertEqual(executable, '/source/python')
            (directory / 'bin').mkdir()
            (directory / 'bin/python').write_bytes(b'isolated interpreter')

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            selected = self.locked_python_recipe()
            environment = selected['python_environments']['client']
            builder = self.builder(root, selected)
            with mock.patch.object(python_environment, 'interpreter_identity') as identify, \
                    mock.patch.object(python_environment, 'prepare_environment', side_effect=prepare) as build, \
                    mock.patch.object(python_environment, 'check_distribution') as check, \
                    mock.patch.object(builder, 'artifact') as artifact:
                def resolve(abi, version):
                    identify.return_value = ('/source/python', abi)
                    environment['packages']['example'] = version
                    builder.outputs['python_environments'].clear()
                    return builder.python('client')

                first = resolve('abi1', '1.0')
                upgraded = resolve('abi1', '2.0')
                abi_changed = resolve('abi2', '2.0')
                selected['artifacts'][environment['pip_artifact']]['sha256'] = 'new wheel identity'
                recipe_changed = resolve('abi2', '2.0')
                warm = resolve('abi2', '2.0')
                self.assertEqual(build.call_count, 4)
                self.assertEqual(artifact.call_count, 4)
                self.assertEqual(check.call_count, 4)

            environments = [first, upgraded, abi_changed, recipe_changed]
            self.assertEqual(len({value['path'] for value in environments}), 4)
            self.assertTrue(all(Path(value['path']).is_file() for value in environments))
            self.assertEqual(warm, recipe_changed)
            self.assertEqual((warm['version'], warm['abi'], warm['platform']),
                             ('2.0', 'abi2', 'linux/amd64'))

    def test_interrupted_python_install_never_publishes_existing_interpreter(self):
        def interrupted(item, selected, store, directory, *, executable):
            (directory / 'bin').mkdir()
            (directory / 'bin/python').touch()
            raise inputs.FixtureInputError('offline install interrupted')

        with tempfile.TemporaryDirectory() as temporary:
            builder = self.builder(Path(temporary), self.locked_python_recipe())
            with mock.patch.object(python_environment, 'interpreter_identity', return_value=('/source/python', 'abi')), \
                    mock.patch.object(builder, 'artifact'), \
                    mock.patch.object(python_environment, 'prepare_environment', side_effect=interrupted) as build:
                with self.assertRaisesRegex(inputs.FixtureInputError, 'offline install interrupted'):
                    builder.python('client')
                with self.assertRaisesRegex(inputs.FixtureInputError, 'installation is incomplete'):
                    builder.python('client')
                build.assert_called_once()
                self.assertFalse(builder.outputs['python_environments'])

    def test_python_install_passes_exact_local_parents_to_offline_pip(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            builder = self.builder(root, self.locked_python_recipe())
            recipe = builder.inputs['python_environments']['client']
            environment = root / 'venv'
            environment.mkdir()
            for multiple in (False, True):
                if multiple:
                    other_wheel = 'vendor/second.whl'
                    recipe['packages']['second'] = '2.0'
                    recipe['package_artifacts']['second'] = other_wheel
                    builder.inputs['artifacts'][other_wheel] = {'sha256': 'second identity'}
                with mock.patch.object(python_environment, 'run', return_value='3.14\n') as run:
                    python_environment.prepare_environment(recipe, builder.inputs, root, environment)
                pip_call, = [
                    call.args[0] for call in run.call_args_list if '--require-hashes' in call.args[0]
                ]
                self.assertIn('--no-index', pip_call)
                self.assertIn('--require-hashes', pip_call)
                parents = [pip_call[index + 1] for index, flag in enumerate(pip_call)
                           if flag == '--find-links']
                expected = ['example', 'vendor'] if multiple else ['example']
                self.assertEqual(parents, [str(root / 'artifacts' / name) for name in expected])

    def test_build_context_keeps_declared_source_and_artifact_layout(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / 'repo').mkdir()
            (root / 'repo/Dockerfile').write_text('FROM scratch\nCOPY artifacts/input.jar /input.jar\n')
            (root / 'artifacts').mkdir()
            (root / 'artifacts/input.jar').write_bytes(b'input')
            recipe = {'derived_images': {'image': {'definition_files': ['Dockerfile'], 'dockerfile': 'Dockerfile', 'artifacts': ['input.jar']}}}
            out = provision.build_context(recipe, 'image', root / 'repo', root / 'artifacts', root / 'context')
            self.assertEqual(b'input', (out / 'artifacts/input.jar').read_bytes())
            self.assertIn('FROM scratch', (out / 'Dockerfile').read_text())

    def test_transport_changes_repository_not_release(self):
        sources = provision.parse_image_sources(['iceberg-rest=mirror.example/iceberg'], {'iceberg-rest'})
        self.assertEqual({'iceberg-rest': 'mirror.example/iceberg'}, sources)
        prefixes = provision.parse_artifact_url_prefixes(['https://repo.maven.apache.org/maven2/=https://mirror.example/maven/'])
        self.assertEqual('https://mirror.example/maven/org/a.jar', provision.artifact_transport_url('https://repo.maven.apache.org/maven2/org/a.jar', prefixes))


if __name__ == '__main__':
    unittest.main()
