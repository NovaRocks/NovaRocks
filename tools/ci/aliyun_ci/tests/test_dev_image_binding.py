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
import hashlib
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import Mock, patch

from aliyun_ci import dev_cloud as cloud, dev_image, dev_image_binding as binding
from aliyun_ci.config import validate_config
from .test_dev_task import ECS, NOW, OFFICIAL, Store, config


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
            return {'TotalCount': 2, 'Disks': {'Disk': [
                {**m, 'DiskId': 'd-' + m['Type'], 'Size': int(m['Size']), 'InstanceId': params['InstanceId'],
                 'SourceSnapshotId': self.source_snapshot if m['Type'] == 'data' else '', 'DeleteWithInstance': True,
                 'Category': 'cloud_essd' if m['Type'] == 'data' else 'cloud_essd_entry', 'PerformanceLevel': 'PL0'}
                for m in self.snapshots]}}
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

    def archive(self, selected, instance, *, q3=True):
        request = {'image_id': 'm-import', 'image_mode': 'prebaked', 'qualify': True,
                   'image_binding_sha256': binding.digest(selected), 'instance_id': instance, 'test': 'oss-smoke',
                   'task': 'qualify-'+binding.digest(selected)[:40], 'attempt': 1, 'round': 1, 'sha': self.sha,
                   'preparation_sha': self.cfg['preparation_sha'], 'qualification_probe_uri': 's3://bucket/exact'}
        evt = {'kind': 'verified_step', 'step': 3, 'suite': 'iceberg-rest-object-store',
               'case': 'object_store_read_write_delete', 'query_id': 'original', 'row_count': 3,
               'columns': ['id','value'], 'column_types': ['integer','varchar'],
               'rows': [['1','alpha'], ['2','beta'], ['3','gamma']],
               **{k: request[k] for k in ('task','attempt','round','sha')}}
        end = {'exit_code': 0, 'sdk_probe': 'passed', 'sql': 'passed', 'cleanup': 'passed', 'writers_exited': True}
        probe = {'uri': request['qualification_probe_uri'], 'sha256': '0'*64,
                 **{k: {'ok': True} for k in ('put','get','delete')}, 'stat': {'ok': True, 'status': 404, 'exists': False}}
        image = {k: self.candidate[k] for k in ('uid','gid','sdk_python','home')}
        image['images'] = {name: ref['id'] for name, ref in self.candidate['images'].items()}
        fixture = {'worker_swap': {**self.candidate['worker_swap'], 'active': True}, 'cargo_build_jobs': '6'}
        files = {'request.json': request, 'end.json': end, 'image-reuse.json': image, 'sdk-probe.json': probe, 'fixture.json': fixture}
        output = io.BytesIO()
        with tarfile.open(fileobj=output, mode='w:gz') as archive:
            for key, content in {**{k: json.dumps(v).encode() for k, v in files.items()}, 'workload.log': b'',
                                 'events.jsonl': json.dumps(evt).encode()+b'\n' if q3 else b''}.items():
                entry = tarfile.TarInfo(key)
                entry.size = len(content)
                archive.addfile(entry, io.BytesIO(content))
        payload = output.getvalue()
        reference = {'key': self.cfg['oss']['prefix']+'/dev-tasks/'+request['task']+'/evidence.tar.gz',
                     'sha256': hashlib.sha256(payload).hexdigest()}
        self.store.put(reference['key'], payload, write_once=True)
        return {'archive': 'verified', 'evidence': reference, 'passed': True, 'instance_id': instance, 'sha': self.sha}

    def qualify(self, *, q3=True):
        identifier = 'i-qualifier-' + str(self.cfg['template']['version'])
        def run(warm, ecs, store, **kw):
            self.assertEqual((kw['test'], kw['qualify']), ('oss-smoke', True))
            opening = cloud.open_attempt(warm, store, kw['task'], True, lambda: NOW)
            cloud.validate_launch(warm, ecs, store, opening)
            self.assertEqual(warm['template']['version'], self.cfg['template']['version'])
            return self.archive(opening['image_binding'], identifier, q3=q3)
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
            self.qualify(q3=False)
        self.assertFalse(any(k.endswith('/qualified.json') for k in self.store.values))

    def test_image_free_numeric_template_does_not_assign_an_ecs_base_to_an_import(self):
        self.api.templates[5]['ImageId'] = ''
        self.register()
        warm, _ = self.select()
        opening = cloud.open_attempt(warm, self.store, 'qualify-empty', True, lambda: NOW)
        receipt = cloud.validate_launch(warm, self.api, self.store, opening)
        self.assertIsNone(receipt['base_image_id'])
        self.assertEqual(receipt['overrides']['ImageId'], 'm-import')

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
