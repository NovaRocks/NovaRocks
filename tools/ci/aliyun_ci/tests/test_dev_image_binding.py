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

"""A hardware template and an image capture have independent, proof-carrying identities."""
import base64
from concurrent.futures import ThreadPoolExecutor
import hashlib
import io
import json
from pathlib import Path
import subprocess
import tarfile
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

from aliyun_ci import dev_cloud as cloud, dev_image, dev_image_binding as binding, dev_snapshot, dev_storage
from aliyun_ci.config import validate_config
from aliyun_ci.instance import dev_build
from aliyun_ci.ports import APIError
from .test_dev_disk import Compute
from .test_dev_snapshot import ECS as SnapshotIndex, VOLUME, enable_snapshots, example, native
from .test_dev_task import ECS, NOW, OFFICIAL, Store, config


class StorageReceiptTests(unittest.TestCase):
    @staticmethod
    def invoke(script, guard=''):
        # Cloud Assistant supplies a single combined output stream.
        command = dev_storage.storage_command('e30=', script, guard)
        return subprocess.run(['sh', '-c', command], stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT, text=True)

    def test_success_keeps_only_the_json_receipt_and_failure_keeps_the_diagnostic(self):
        diagnostic = 'import os; os.write(2, b"filesystem diagnostic\\n")\n'
        success = self.invoke(diagnostic + 'print(\'{"unmounted": true}\')')
        self.assertEqual(success.returncode, 0, success.stdout)
        self.assertEqual(json.loads(success.stdout), {'unmounted': True})
        failure = self.invoke(diagnostic + 'raise SystemExit(7)')
        self.assertEqual(failure.returncode, 7)
        self.assertIn('filesystem diagnostic', failure.stdout)

    def test_a_missing_filesystem_cannot_reenter_initialization_on_replacement(self):
        guard = 'blkid() { return 2; }\n' + dev_storage.recovery_guard('d-retained', VOLUME)
        result = self.invoke('print("unexpected initialization")', guard)
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn('unexpected initialization', result.stdout)


class TaskStore(Store):
    """Only the task journal is available to this controller."""

    def get(self, key):
        assert '/dev-tasks/' in key, key
        return super().get(key)

    def put(self, key, data, *, write_once):
        assert '/dev-tasks/' in key, key
        return super().put(key, data, write_once=write_once)

    def list(self, prefix):
        assert '/dev-tasks/' in prefix, prefix
        return super().list(prefix)


class SnapshotBindingTests(unittest.TestCase):
    def setUp(self):
        self.repo = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        (self.repo / 'Cargo.toml').write_text('[profile.dev]\nincremental = true\n')
        (self.repo / 'rust-toolchain.toml').write_text('[toolchain]\nchannel = "1.100.1"\n')
        git = ['git', '-C', self.repo]
        subprocess.run([*git, 'init', '-q'], check=True)
        subprocess.run([*git, 'add', '.'], check=True)
        subprocess.run([*git, '-c', 'user.name=Test', '-c', 'user.email=test@example.invalid',
                        'commit', '-qm', 'Build inputs'], check=True)
        self.sha = subprocess.check_output([*git, 'rev-parse', 'HEAD'], text=True).strip()
        data = config().data
        data['work_disk'] = example()['work_disk']
        data['template'].update(mode='prebaked', image_id='m-bound')
        enable_snapshots(data)
        self.cfg = validate_config(data)
        self.api, self.index, self.store = Compute(self.cfg), SnapshotIndex(self.cfg), TaskStore()
        self.api.launch['ImageId'] = OFFICIAL
        self.mappings = [dict(Type='system', Device='/dev/xvda', Size=40, SnapshotId='s-system')]
        image = data['work_disk']['snapshot_image']
        def call(action, **params):
            if action == 'DescribeImages':
                self.assertEqual((params['ImageId'], params['ImageOwnerAlias']), ('m-bound', 'self'))
                return dict(Images=dict(Image=[dict(ImageId='m-bound', ImageOwnerAlias='self', Architecture='x86_64',
                                                    Status='Available', DiskDeviceMappings=dict(DiskDeviceMapping=self.mappings))]))
            if action in ('ListTagResources', 'DescribeSnapshots'):
                return self.index.call(action, **params)
            return Compute.call(self.api, action, **params)
        self.api.call = call
        self.build = dev_build.candidate(self.repo, self.sha, image, image['home'], self.cfg['cargo_registry'])
        record = dict(compatibility=self.build, source=dict(sha='e' * 40))
        tags = dev_snapshot.snapshot_tags(self.cfg, 'x' * 128, record, 'a' * 64, VOLUME)
        self.index.rows['s-ready'] = dict(SnapshotId='s-ready', RegionId=self.cfg['region'], SnapshotType='user',
                                          SourceDiskType='data', SourceDiskId='d-published', SourceDiskSize='150',
                                          CreationTime='2026-12-26T00:00:00Z', Available=True, Status='accomplished',
                                          Tags=native(dict(tags, Status='published')))

    def open(self, task, size=None):
        return cloud.open_attempt(self.cfg, self.store, task, False, lambda: NOW, ecs=self.api,
                                  source=self.repo, sha=self.sha, data_disk_size_gib=size)

    def test_direct_image_launch_and_replacement_only_use_the_task_journal(self):
        cfg = validate_config(dict(self.cfg.data, work_disk=example()['work_disk']))
        opening = cloud.open_attempt(cfg, self.store, 'direct', False, lambda: NOW, ecs=self.api)
        def allocate(attempt):
            return cloud.allocate(cfg, self.api, self.store, attempt, Mock(observer='station', marks={}),
                                  lambda: NOW, lambda _: None)['InstanceId']
        first = allocate(opening)
        self.api.call('DeleteInstance', InstanceId=first)
        closed = dict(compute='released', instance_id=first, attempt=1, disk=dict(disk_id='d-retained'))
        replacement = cloud.replacement(cfg, self.api, self.store, opening, closed, lambda: NOW)
        self.assertNotEqual(allocate(replacement), first)
        self.assertEqual([r['ImageId'] for r in self.api.calls_for('RunInstances')], ['m-bound', 'm-bound'])
        self.assertEqual(len(self.api.calls_for('CreateDisk')), 1)
        self.assertFalse(self.index.calls)

    def test_direct_image_cannot_supply_an_extra_disk(self):
        self.mappings.append(dict(Type='data', Device='/dev/xvdb', Size=80, SnapshotId='s-extra'))
        with self.assertRaisesRegex(ValueError, 'system-only'):
            self.open('extra')
        self.assertFalse(self.api.calls_for('CreateDisk'))
        self.assertFalse(self.api.calls_for('RunInstances'))

    def test_snapshot_tool_inputs_belong_to_the_requested_image_and_preparation(self):
        for change in ({'image_id': 'm-wrong'}, {'preparation_sha': 'c' * 40}):
            disk = self.cfg['work_disk']
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, 'snapshot build tools'):
                validate_config(dict(self.cfg.data, work_disk=dict(disk, snapshot_image=dict(disk['snapshot_image'], **change))))

    def test_selection_freezes_original_snapshot_before_create_and_delivers_pinned_probe(self):
        opening = self.open('fresh', 200)
        request = opening['work_disk']
        self.assertEqual((request['uuid'], request['SnapshotId'], request['Size']), (VOLUME, 's-ready', 200))
        self.assertEqual(request['selection']['key'], self.build['key'])
        self.assertNotIn('image_binding', opening)
        self.assertFalse(self.api.calls_for('CreateDisk'))
        self.index.rows.clear()
        self.assertEqual(self.open('fresh'), opening)
        self.assertEqual(len(self.index.history('ListTagResources')), 1)
        instance = cloud.allocate(self.cfg, self.api, self.store, opening, Mock(observer='initial', marks={}),
                                  lambda: NOW, lambda _: None)
        self.assertEqual(self.api.calls_for('CreateDisk')[0]['SnapshotId'], 's-ready')
        execute = Mock(return_value='{"prepared":true}')
        def pinned(command):
            sha, path = command[-1].split(':')
            self.assertEqual(sha, opening['preparation_sha'])
            return (Path(__file__).resolve().parents[4] / path).read_bytes()
        context = dict(opening, original_disk_id='d-retained', volume=None)
        with patch.object(dev_storage.subprocess, 'check_output', side_effect=pinned):
            dev_storage.prepare_guest(self.cfg, self.api, context, instance['InstanceId'], execute)
        command, _ = execute.call_args.args
        self.assertLessEqual(len(base64.b64encode(command.encode())), 24 * 1024)
        payload = json.loads(base64.b64decode(command.split('/usr/bin/python3 -I - ', 1)[1].split(' ', 1)[0]))
        self.assertEqual(payload['snapshot'], request['selection'])
        self.assertEqual(payload['disk']['DiskId'], 'd-retained')
        self.assertEqual(payload['initial_uuid'], VOLUME)

    def test_official_registry_does_not_select_the_aliyun_cache(self):
        self.cfg = validate_config(dict(self.cfg.data, cargo_registry='crates-io'))
        disk = self.open('different-registry')['work_disk']
        self.assertEqual(disk['selection']['reason'], 'no_match')
        self.assertNotEqual(disk['selection']['key'], self.build['key'])

    def test_empty_disk_decision_is_frozen_before_creation(self):
        small = self.open('small', 80)['work_disk']
        self.assertNotIn('SnapshotId', small)
        self.assertNotEqual(small['uuid'], VOLUME)
        self.assertEqual(small['selection']['reason'], 'insufficient_capacity')
        self.index.rows.clear()
        missing = self.open('missing')['work_disk']
        self.assertEqual(missing['selection'], dict(source='empty', reason='no_match', key=self.build['key']))
        self.assertNotIn('SnapshotId', missing)
        self.assertFalse(self.api.calls_for('CreateDisk'))

    def test_concurrent_controllers_honor_the_first_frozen_selection(self):
        barrier = threading.Barrier(2)
        snapshot = dev_snapshot.select(self.cfg, self.api, self.build, 150)
        missing = dict(source='empty', reason='no_match', key=self.build['key'])
        def choose(*args):
            return [snapshot, missing][barrier.wait(timeout=10)]
        with patch.object(dev_snapshot, 'select', side_effect=choose), ThreadPoolExecutor(max_workers=2) as pool:
            left, right = pool.map(self.open, ('concurrent', 'concurrent'))
        self.assertEqual(left, right)
        self.assertIn(left['work_disk']['selection'], (snapshot, missing))
        self.assertEqual(self.open('concurrent'), left)

    def test_reconcile_a_refusal_before_reselecting_with_the_original_capacity(self):
        opening = self.open('recover', 200)
        self.api.refuse = APIError('InvalidSnapshotId.NotFound')
        with patch.object(cloud, 'close_snapshot_refusal', side_effect=InterruptedError()), self.assertRaises(InterruptedError):
            cloud.allocate(self.cfg, self.api, self.store, opening, Mock(observer='first', marks={}),
                           lambda: NOW, lambda _: None)
        self.assertEqual(cloud.latest(self.cfg, self.store, 'recover'), (opening, None))
        with self.assertRaisesRegex(ValueError, 'still advertises'):
            self.open('recover')
        self.assertEqual(cloud.latest(self.cfg, self.store, 'recover')[1]['disk']['state'], 'snapshot_gone')
        self.index.rows.clear()
        new = self.open('recover')
        self.assertEqual((new['attempt'], new['disk_owner'], new['work_disk']['Size']), (2, 2, 200))
        self.assertEqual(new['work_disk']['selection']['reason'], 'no_match')
        self.assertEqual(len(self.api.calls_for('CreateDisk')), 1)
        self.assertFalse(self.api.calls_for('RunInstances'))


class TargetCloud(ECS):
    def __init__(self, deployment):
        super().__init__(deployment)
        self.templates = {}
        self.snapshots = []
        self.import_task = {'TaskId': 't-import', 'TaskAction': 'ImportImage', 'TaskStatus': 'Finished', 'ResourceId': 'm-import'}
        self.expected_type = 'ecs.e-c1m2.2xlarge'
        self.source_snapshot = 's-data'

    def call(self, action, **params):
        if action == 'DescribeLaunchTemplateVersions':
            identifier, version = params['LaunchTemplateId'], int(params['LaunchTemplateVersion'][0])
            row = {'LaunchTemplateId': identifier, 'VersionNumber': version, 'LaunchTemplateData': self.templates[version]}
            return {'LaunchTemplateVersionSets': {'LaunchTemplateVersionSet': [row]}}
        if action == 'DescribeImages' and params['ImageOwnerAlias'] == 'self':
            return {'Images': {'Image': [{'ImageId': 'm-import', 'ImageOwnerAlias': 'self', 'Architecture': 'x86_64',
                                          'Status': 'Available', 'DiskDeviceMappings': {'DiskDeviceMapping': self.snapshots}}]}}
        if action == 'DescribeTasks':
            if params.get('TaskIds') != 't-import' or params.get('ResourceIds') != ['m-import']:
                raise AssertionError('DescribeTasks did not address the original import and image')
            return {'TaskSet': {'Task': [self.import_task]}}
        if action == 'DescribeDisks':
            disks = [
                {**m, 'DiskId': 'd-' + m['Type'], 'Size': int(m['Size']), 'InstanceId': params['InstanceId'],
                 'SourceSnapshotId': self.source_snapshot if m['Type'] == 'data' else '', 'DeleteWithInstance': True,
                 'Category': 'cloud_essd' if m['Type'] == 'data' else 'cloud_essd_entry', 'PerformanceLevel': 'PL0'}
                for m in self.snapshots]
            if all(d['Type'] == 'system' for d in disks):
                disks.append({**self.work_disks[params['InstanceId']], 'DiskId': 'd-work', 'Device': '/dev/xvdb',
                              'Type': 'data', 'InstanceId': params['InstanceId'], 'SourceSnapshotId': self.source_snapshot})
            return {'TotalCount': len(disks), 'Disks': {'Disk': disks}}
        value = super().call(action, **params)
        if action == 'RunInstances':
            instance = self.instances[value['InstanceIdSets']['InstanceIdSet'][0]]
            instance.update(ImageId=params['ImageId'], InstanceType=self.expected_type, Cpu=8, Memory=16384)
        return value


class BindingTests(unittest.TestCase):
    def setUp(self):
        self.cfg = config()
        self.cfg['template'].update(id='lt-target', version=5)
        self.cfg.data['preparation_sha'] = 'c'*40
        self.api = TargetCloud(self.cfg)
        self.store = Store()
        self.api.templates[5] = {'ImageId': OFFICIAL, 'InstanceType': 'ecs.e-c1m2.2xlarge', 'SpotStrategy': 'SpotAsPriceGo',
            'SystemDisk.Size': 40, 'SystemDisk.Category': 'cloud_essd_entry', 'DataDisks': {'DataDisk': [
                {'Size': 150, 'Category': 'cloud_essd', 'PerformanceLevel': 'PL0', 'DeleteWithInstance': True}]}}
        self.api.templates[9] = {**self.api.templates[5], 'InstanceType': 'ecs.u1-c1m2.3xlarge', 'SpotStrategy': 'NoSpot'}
        self.disks = [{'Type': 'system', 'Size': 40, 'Device': '/dev/xvda', 'SnapshotId': 's-system'},
                      {'Type': 'data', 'Size': 150, 'Device': '/dev/xvdb', 'SnapshotId': 's-data'}]
        objects = [{'size_gib': d['Size'], 'device': d['Device'], 'sha256': 'd'*64, 'bucket': 'imports',
                    'key': 'sealed/' + d['Type'] + '.qcow2'} for d in self.disks]
        self.api.snapshots = [{**d, 'Size': str(d['Size']), 'ImportOSSBucket': o['bucket'], 'ImportOSSObject': o['key']}
                              for d, o in zip(self.disks, objects)]
        self.candidate = {'schema': 1, 'image_id': 'm-import', 'region': self.cfg['region'], 'base_image_id': None,
            'builder_instance_id': 'i-manual', 'build_id': 'fresh-import', 'os': 'ubuntu-24.04', 'architecture': 'x86_64',
            'preparation_sha': self.cfg['preparation_sha'], 'user': 'ubuntu', 'home': '/home/ubuntu',
            'uid': 1000, 'gid': 1000, 'sdk_python': '/home/ubuntu/ops/bin/python', 'cargo_build_jobs': 6,
            'worker_swap': {'path': '/swapfile', 'file_bytes': 16*1024**3, 'swappiness': 60, 'active': False,
                            'activate_on_boot': True}, 'disks': self.disks,
            'images': {'iceberg-rest-oss': {'id': 'sha256:'+'e'*64}},
            'source_manual': {'method': 'import_image', 'instance_id': 'i-manual', 'custody': 'retained',
                              'task_id': 't-import', 'objects': objects, 'base': {'distribution': 'ubuntu-24.04',
                              'format': 'qcow2', 'sha256': 'f'*64, 'source_url': 'https://cloud-images.ubuntu.com/noble/current/amd64.img'}}}
        self.tmp = self.enterContext(tempfile.TemporaryDirectory())
        self.sha = 'a'*40
        def trusted_profile(args):
            self.assertEqual(args[-1], self.cfg['preparation_sha'] + ':tools/dev/profiles/aliyun-ubuntu24-amd64.json')
            return b'{"cargo_build_jobs": 6}'
        self.enterContext(patch.object(dev_image.subprocess, 'check_output', side_effect=trusted_profile))

    def register(self):
        return dev_image.register_import(self.cfg, self.api, self.store, self.candidate)

    def select(self):
        selected, value = dev_image.target_version(self.cfg, self.api, self.store, self.candidate)
        return validate_config({**self.cfg.data, 'base_image_id': self.candidate.get('base_image_id'), 'template': selected}), value

    def archive(self, selected, instance, *, step_count=1, rows=None):
        request = {'image_id': 'm-import', 'image_mode': 'prebaked', 'qualify': True,
                   'image_binding_sha256': binding.digest(selected), 'instance_id': instance, 'test': 'oss-smoke',
                   'task': 'qualify-'+binding.digest(selected)[:40], 'attempt': 1, 'round': 1, 'sha': self.sha,
                   'preparation_sha': self.cfg['preparation_sha'], 'qualification_probe_uri': 's3://bucket/exact'}
        evt = {'kind': 'verified_step', 'step': 3, 'suite': 'iceberg-rest-object-store',
               'case': 'object_store_read_write_delete', 'query_id': 'original', 'row_count': 3,
               'columns': ['id','value'], 'column_types': ['integer','varchar'],
               'rows': [['1','alpha'], ['2','beta'], ['3','gamma']] if rows is None else rows}
        identity = {k: request[k] for k in ('task','attempt','round','sha')}
        end = {**identity, 'exit_code': 0, 'sdk_probe': 'passed', 'sql': 'passed', 'cleanup': 'passed',
               'writers_exited': True}
        probe = {'uri': request['qualification_probe_uri'], 'sha256': '0'*64,
                 **{k: {'ok': True} for k in ('put','get','delete')}, 'stat': {'ok': True, 'status': 404, 'exists': False}}
        image = {k: self.candidate[k] for k in ('uid','gid','sdk_python','home')}
        image['images'] = {name: ref['id'] for name, ref in self.candidate['images'].items()}
        if selected.get('storage_layout') == 'system-tools':
            request.update(storage_layout='system-tools', data_disk_size_gib=selected['data_disks'][0]['Size'])
            image['storage_layout'] = 'system-tools'
        fixture = {'worker_swap': {**self.candidate['worker_swap'], 'active': True}, 'cargo_build_jobs': '6'}
        files = {'request.json': request, 'end.json': end, 'image-reuse.json': image, 'sdk-probe.json': probe, 'fixture.json': fixture}
        output = io.BytesIO()
        with tarfile.open(fileobj=output, mode='w:gz') as archive:
            members = {k: json.dumps(v).encode() for k, v in files.items()}
            members['workload.log'] = b''
            members['events.jsonl'] = json.dumps({**identity, 'kind': 'sql_exit'}).encode() + b'\n'
            if step_count is not None:
                members['verified-steps.jsonl'] = (json.dumps(evt).encode() + b'\n') * step_count
            for key, content in members.items():
                entry = tarfile.TarInfo(key)
                entry.size = len(content)
                archive.addfile(entry, io.BytesIO(content))
        payload = output.getvalue()
        reference = {'key': self.cfg['oss']['prefix']+'/dev-tasks/'+request['task']+'/evidence.tar.gz',
                     'sha256': hashlib.sha256(payload).hexdigest()}
        self.store.put(reference['key'], payload, write_once=True)
        return {**identity, 'archive': 'verified', 'evidence': reference, 'passed': True, 'instance_id': instance}

    def qualify(self, *, step_count=1, rows=None):
        identifier = 'i-qualifier-' + str(self.cfg['template']['version'])
        def run(warm, ecs, store, **kw):
            self.assertEqual((kw['test'], kw['qualify']), ('oss-smoke', True))
            opening = cloud.open_attempt(warm, store, kw['task'], True, lambda: NOW)
            cloud.validate_launch(warm, ecs, store, opening)
            self.assertEqual(warm['template']['version'], self.cfg['template']['version'])
            return self.archive(opening['image_binding'], identifier, step_count=step_count, rows=rows)
        clean = {'compute': 'released', 'instance_id': identifier, 'archive': 'verified'}
        with patch.object(dev_image, 'run_dev', side_effect=run), patch.object(dev_image, 'close_dev', return_value=clean):
            return dev_image.qualify(self.cfg, self.api, self.store, image_id='m-import', source=Path(self.tmp),
                                     sha=self.sha, evidence_root=self.tmp)

    def test_import_source_and_qualification_target_are_independent(self):
        self.assertEqual(self.register()['compute'], 'retained')
        self.assertNotIn('DiskId', self.candidate['disks'][0])
        warm, target = self.select()
        opening = cloud.open_attempt(warm, self.store, 'ordinary-v5', False, lambda: NOW)
        with self.assertRaisesRegex(ValueError, 'no matching qualified release'):
            cloud.validate_launch(warm, self.api, self.store, opening)
        release = self.qualify()
        self.assertEqual((release['template_version'], release['base_image_id']), (5, None))
        self.assertEqual(release['qualification']['binding_sha256'], binding.digest(target))
        args = cloud.validate_launch(warm, self.api, self.store, opening)['overrides']
        self.assertEqual((args['ImageId'], args['DataDisk'][0]['SnapshotId']), ('m-import', 's-data'))
        timeline = Mock(observer='original', marks={})
        machine = cloud.allocate(warm, self.api, self.store, opening, timeline, lambda: NOW, lambda _: None)
        self.assertEqual(machine['Cpu'], 8)
        original = self.api.calls_for('RunInstances')[0]
        self.assertEqual((original['LaunchTemplateVersion'], original['LaunchTemplateId']), ('5', 'lt-target'))
        self.assertEqual(self.candidate['cargo_build_jobs'], 6)
        self.assertTrue(any(k.endswith('/running-disks.json') for k in self.store.values))
        self.api.source_snapshot = 's-unrelated'
        with self.assertRaisesRegex(ValueError, 'original image snapshot'):
            cloud.allocate(warm, self.api, self.store, opening, timeline, lambda: NOW, lambda _: None)
        self.cfg['template']['version'] = 9
        other, second = self.select()
        fresh = cloud.open_attempt(other, self.store, 'ordinary-v9', False, lambda: NOW)
        with self.assertRaisesRegex(ValueError, 'no matching qualified release'):
            cloud.validate_launch(other, self.api, self.store, fresh)
        self.assertNotEqual(binding.digest(second), binding.digest(target))
        self.assertEqual(self.qualify()['template_version'], 9)
        self.assertFalse(self.api.calls_for('CreateLaunchTemplateVersion'))

    def test_wrong_snapshot_original_object_task_or_claimed_official_base_refuses_registration(self):
        for changes in ({'SnapshotId': 's-other'}, {'ImportOSSObject': 'other.qcow2'}):
            with self.subTest(changes=changes), patch.dict(self.api.snapshots[0], changes), self.assertRaises(ValueError):
                self.register()
        for changes in ({'TaskStatus': 'Processing'}, {'ResourceId': 'm-other'}):
            with self.subTest(changes=changes), patch.dict(self.api.import_task, changes), self.assertRaises(ValueError):
                self.register()
        with patch.dict(self.candidate, {'base_image_id': OFFICIAL}), self.assertRaises(ValueError):
            self.register()
        with patch.dict(self.candidate, {'cargo_build_jobs': 12}), self.assertRaisesRegex(ValueError, 'parallelism'):
            self.register()
        self.assertFalse(self.store.values)

    def test_missing_actual_verified_query_cannot_publish_a_target_release(self):
        self.register()
        with self.assertRaisesRegex(ValueError, 'verified OSS query result'):
            self.qualify(step_count=None)
        self.assertFalse(any(k.endswith('/qualified.json') for k in self.store.values))

    def test_duplicate_query_results_cannot_qualify_the_image(self):
        self.register()
        with self.assertRaisesRegex(ValueError, 'verified OSS query result'):
            self.qualify(step_count=2)

    def test_empty_step_stream_cannot_qualify_the_image(self):
        self.register()
        with self.assertRaisesRegex(ValueError, 'verified OSS query result'):
            self.qualify(step_count=0)

    def test_wrong_query_rows_cannot_qualify_the_image(self):
        self.register()
        with self.assertRaisesRegex(ValueError, 'verified OSS query result'):
            self.qualify(rows=[['1', 'alpha'], ['2', 'beta'], ['3', 'wrong']])

    def test_result_from_another_round_cannot_qualify_the_image(self):
        self.register()
        _, target = self.select()
        run = self.archive(target, 'i-qualifier')
        archive = self.store.get(run['evidence']['key'])
        with self.assertRaisesRegex(ValueError, 'different request'):
            dev_image.qualification_proof(archive, self.candidate, dict(run, round=2), target)

    def test_image_free_numeric_template_does_not_assign_an_ecs_base_to_an_import(self):
        self.api.templates[5]['ImageId'] = ''
        self.register()
        warm, _ = self.select()
        opening = cloud.open_attempt(warm, self.store, 'qualify-empty', True, lambda: NOW)
        receipt = cloud.validate_launch(warm, self.api, self.store, opening)
        self.assertIsNone(receipt['base_image_id'])
        self.assertEqual(receipt['overrides']['ImageId'], 'm-import')

    def test_one_system_tools_qualification_serves_80_200_and_the_template_default(self):
        self.candidate['storage_layout'] = 'system-tools'
        self.candidate['disks'] = self.disks[:1]
        self.candidate['source_manual']['objects'] = self.candidate['source_manual']['objects'][:1]
        self.api.snapshots = self.api.snapshots[:1]
        self.api.source_snapshot = ''
        self.register()
        qualified = self.qualify()
        warm, original = self.select()
        self.assertEqual(original['storage_layout'], 'system-tools')
        self.assertEqual(original['data_disks'][0]['Size'], 150)
        self.assertNotIn('SnapshotId', original['data_disks'][0])
        for requested, size in ((80, 80), (200, 200), (None, 150)):
            with self.subTest(size=size):
                task = 'work-' + str(size)
                opening = cloud.open_attempt(warm, self.store, task, False, lambda: NOW, data_disk_size_gib=requested)
                timeline = Mock(observer=task, marks={})
                instance = cloud.allocate(warm, self.api, self.store, opening, timeline, lambda: NOW, lambda _: None)
                self.assertEqual(qualified['binding_sha256'], binding.digest(opening['image_binding']))
                self.assertEqual(opening['data_disk_size_gib'], size)
                self.assertEqual(self.api.work_disks[instance['InstanceId']]['Size'], size)
                self.assertNotIn('SnapshotId', self.api.calls_for('RunInstances')[-1]['DataDisk'][0])
                result = Mock(return_value='{"prepared":true}')
                with patch.object(dev_storage.subprocess, 'check_output', return_value=b'# pinned storage preparation'):
                    dev_storage.prepare_guest(warm, self.api, opening, instance['InstanceId'], result)
                script, name = result.call_args.args
                payload = json.loads(base64.b64decode(script.split('/usr/bin/python3 -I - ', 1)[1].split(' ', 1)[0]))
                self.assertEqual(name, 'task-storage')
                self.assertEqual((payload['layout'], payload['mode'], payload['disk']['Size'], payload['disk']['DiskId']),
                                 ('system-tools', 'prebaked', size, 'd-work'))
        resumed = cloud.open_attempt(warm, self.store, 'work-80', False, lambda: NOW)
        self.assertEqual(resumed['data_disk_size_gib'], 80)
        with self.assertRaisesRegex(ValueError, 'original attempt'):
            cloud.open_attempt(warm, self.store, 'work-80', False, lambda: NOW, data_disk_size_gib=200)
        self.api.source_snapshot = 's-unrequested'
        with self.assertRaisesRegex(ValueError, 'blank disposable'):
            cloud.allocate(warm, self.api, self.store, resumed, Mock(observer='retry', marks={}), lambda: NOW, lambda _: None)

    def test_false_layout_or_snapshot_backed_target_cannot_bind_a_fresh_worker(self):
        self.candidate['storage_layout'] = 'system-tools'
        with self.assertRaisesRegex(ValueError, 'exactly one system snapshot'):
            self.register()
        self.candidate['disks'] = self.disks[:1]
        target = self.api.templates[5]['DataDisks']['DataDisk'][0]
        for change in ({'SnapshotId': 's-snapshot'}, {'DeleteWithInstance': False}, {'Category': ''}):
            with self.subTest(change=change), patch.dict(target, change), self.assertRaisesRegex(ValueError, 'blank'):
                binding.make_binding(self.api.templates[5], self.candidate, self.cfg['template'])
        with patch.dict(self.api.templates[5], {'DataDisks': {'DataDisk': []}}), self.assertRaisesRegex(ValueError, 'exactly one'):
            binding.make_binding(self.api.templates[5], self.candidate, self.cfg['template'])

    def test_builder_does_not_run_the_guest_disk_preparation(self):
        opening = cloud.open_attempt(self.cfg, self.store, 'system-builder', False, lambda: NOW, builder=True)
        called = Mock()
        result = dev_storage.prepare_guest(self.cfg, self.api, opening, 'i-builder', called)
        self.assertEqual(result['layout'], 'builder-system-only')
        called.assert_not_called()

    def test_native_capture_qualifies_on_an_unrelated_hardware_template_after_builder_release(self):
        self.candidate.pop('source_manual')
        self.candidate.update(base_image_id=OFFICIAL, source_template={'id': 'lt-builder', 'version': 31,
                              'mode': 'cold', 'image_id': OFFICIAL})
        root = binding.image_root(self.cfg, self.candidate['image_id'])
        self.store.put(root+'/candidate.json', cloud.encode(self.candidate), write_once=True)
        with self.assertRaisesRegex(ValueError, 'builder release'):
            self.qualify()
        captured = self.cfg['oss']['prefix']+'/dev-image-builds/'+self.cfg['deployment_id']+'/fresh-import/captured.json'
        self.store.put(captured, cloud.encode({**self.candidate, 'compute': 'released'}), write_once=True)
        result = self.qualify()
        self.assertEqual((result['template_id'], result['template_version'], result['base_image_id']), ('lt-target', 5, OFFICIAL))
