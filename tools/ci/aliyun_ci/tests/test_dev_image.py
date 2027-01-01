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

"""Evidence constraints for the immutable development image and selected data disk."""
import copy
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import Mock, patch

from aliyun_ci import dev_image, dev_storage
from aliyun_ci.ports import APIError
from .test_dev_task import ECS, NOW, Store, config


def guest_module():
    source=Path(dev_image.__file__).parent/'image/dev-storage.py'
    spec=importlib.util.spec_from_file_location('guest_storage',source)
    module=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class ImageTest(unittest.TestCase):
    def setUp(self):
        self.base={'ImageId':'','InstanceType':'ecs.e-c1m2.2xlarge','ZoneId':'cn-beijing-f',
                   'ImageOwnerAlias':'system','SystemDisk.Size':40,'SystemDisk.Category':'cloud_essd_entry',
                   'DataDisks':{'DataDisk':[{'Size':150,'Category':'cloud_essd','PerformanceLevel':'PL0',
                                            'DeleteWithInstance':True}]},'Tags':{'Tag':[]},
                   'NetworkInterfaces':{'NetworkInterface':[]},'SpotDuration':0}
        self.disks=[{'Type':'system','Size':40,'Device':'/dev/xvda','Category':'cloud_essd_entry'},
                    {'Type':'data','Size':150,'Device':'/dev/xvdb','Category':'cloud_essd'}]
        mappings=[{'Device':d['Device'],'SnapshotId':'s-'+d['Type'],'Size':str(d['Size'])} for d in self.disks]
        self.candidate={'image_id':'m-example','disks':dev_image.capture_disks(mappings,self.disks),
                        'builder_instance_id':'i-builder','preparation_sha':'a'*40,'home':'/home/dev',
                        'uid':1001,'gid':1001,'sdk_python':'/home/dev/venv/bin/python',
                        'cargo_build_jobs':6,
                        'worker_swap':{'path':'/swapfile','file_bytes':16*1024**3,'swappiness':60,
                                       'activate_on_boot':True,'active':False},
                        'images':{k:{'id':'sha256:'+chr(97+i)*64} for i,k in enumerate(
                            ('iceberg-rest-oss','iceberg-spark-oss','rest-mv-oss'))}}

    def test_numeric_template_preserves_hardware_and_restores_original_snapshots(self):
        original = copy.deepcopy(self.base)
        selected = {'id': 'lt-target', 'version': 5}
        candidate = {**self.candidate, 'region': 'cn-beijing'}
        bound = dev_image.binding.make_binding(self.base, candidate, selected)
        self.assertEqual(self.base, original)
        self.assertEqual(bound['data_disks'], [{**original['DataDisks']['DataDisk'][0],
                                               'Device': '/dev/xvdb', 'SnapshotId': 's-data'}])
        self.assertEqual((bound['system_disk']['Size'], bound['image_id'], bound['instance_type']),
                         (40, 'm-example', 'ecs.e-c1m2.2xlarge'))
        with self.assertRaises(ValueError):
            dev_image.capture_disks([{'Device':'/dev/xvda','Size':'40','SnapshotId':'s-system'}], self.disks)

    def test_qualification_requires_actual_archive_sdk_cleanup_and_no_repairs(self):
        candidate=self.candidate
        end={'exit_code':0,'sdk_probe':'passed','sql':'passed','cleanup':'passed','writers_exited':True}
        uri='s3://bucket/dev/tasks/qualify/1/qualification/123'
        request={'image_id':'m-example','image_mode':'prebaked','instance_id':'i-new','qualify':True,
                 'sha':'b'*40,'preparation_sha':'c'*40,'image_preparation_sha':candidate['preparation_sha'],
                 'qualification_probe_uri':uri}
        reuse={k:candidate[k] for k in ('home','uid','gid','sdk_python','preparation_sha')}
        reuse['images']={k:v['id'] for k,v in candidate['images'].items()}
        fixture = {'cargo_build_jobs': '6', 'worker_swap': {
            'path': '/swapfile', 'file_bytes': 16*1024**3, 'swappiness': 60, 'active': True}}
        probe={'uri':uri,'sha256':'a'*64,**{k:{'ok':True} for k in ('put','get','delete')},
               'stat':{'ok':True,'status':404,'exists':False}}
        def check(log=b'', new='i-new'):
            out=io.BytesIO()
            with tarfile.open(fileobj=out,mode='w:gz') as archive:
                rows={'request.json':request,'end.json':end,'image-reuse.json':reuse,'sdk-probe.json':probe,
                      'fixture.json':fixture}
                for name,data in [(name,json.dumps(value).encode()) for name,value in rows.items()]+[('workload.log',log)]:
                    header=tarfile.TarInfo(name); header.size=len(data)
                    archive.addfile(header,io.BytesIO(data))
            packed=out.getvalue()
            run={'passed':True,'archive':'verified','evidence':{'key':'remote','sha256':hashlib.sha256(packed).hexdigest()},
                 'instance_id':new,'sha':'b'*40}
            return dev_image.qualification_proof(packed, candidate, run, 'c' * 40)
        self.assertEqual(check()['sdk_probe'],'passed')
        for record, field in ((request, 'preparation_sha'), (request, 'image_preparation_sha'),
                              (reuse, 'preparation_sha')):
            with self.subTest(field=field), patch.dict(record, {field: 'e' * 40}), self.assertRaises(ValueError):
                check()
        with self.assertRaises(ValueError):
            check(b'NOVA_FIXTURE_INPUT {"action":"derived_build"}\n')
        with self.assertRaises(ValueError):
            check(new='i-builder')
        for different in ({'cargo_build_jobs': '12'}, {'worker_swap': {**fixture['worker_swap'], 'active': False}}):
            with self.subTest(different=different), patch.dict(fixture, different), self.assertRaisesRegex(
                    ValueError, 'worker resources'):
                check()
        probe['stat']={'ok':False,'status':403}
        with self.assertRaises(ValueError):
            check()

    def test_guest_ignores_system_disk_and_rejects_partitioned_data_volume(self):
        storage=guest_module()
        disk={'DiskId':'d-data7','Size':150,'Device':'/dev/xvdb'}
        row={'serial':'data7','size':150*1024**3,'type':'disk','path':'/dev/vdb'}
        system={**row,'path':'/dev/vda','serial':'system8','children':[{'type':'part'}]}
        with patch.object(storage,'output',return_value=json.dumps({'blockdevices':[system,row]})):
            self.assertEqual(storage.select_device(disk)['path'],'/dev/vdb')
        row['children']=[{'type':'part'}]
        with patch.object(storage,'output',return_value=json.dumps({'blockdevices':[row]})), self.assertRaises(ValueError):
            storage.select_device(disk)

    def test_online_growth_reports_ext4_bytes(self):
        storage = guest_module()
        with patch.object(storage, 'output', side_effect=['', 'Block size: 4096\nBlock count: 78643200']) as run:
            self.assertEqual(storage.grow_ext4('/dev/vdb'), 300 * 1024**3)
            self.assertEqual(run.call_args_list[0].args, ('resize2fs', '/dev/vdb'))

    def test_retained_volume_growth_updates_only_local_capacity(self):
        storage = guest_module()
        dev = Mock(pw_name='ubuntu', pw_uid=1000, pw_gid=1000)
        uuid = 'ea344b38-44e7-410d-a8c3-298dab2bbafa'
        metadata = dict(UUID=uuid, TYPE='ext4', LABEL=storage.LABEL)
        args = dict(initial_uuid=uuid, disk=dict(DiskId='d-retained', Size=200), volume=None)
        with tempfile.TemporaryDirectory() as root, patch.object(storage, 'save_record') as save, \
                patch.object(storage, 'MOUNT', Path(root) / 'mount'), patch.object(storage, 'FSTAB') as fstab:
            fstab.read_text.return_value = ''

            def identify(previous):
                return storage.retained_identity(args, dev, Path(root) / 'home', dict(path='/dev/vdb'),
                                                 Mock(returncode=0), metadata, previous)

            old = identify(None)
            args['volume'] = {k: v for k, v in old.items() if k not in ('layout', 'format_state')}
            args['disk']['Size'] = 300
            for previous in (old, None):
                self.assertEqual(identify(previous), dict(old, size_gib=300))
                save.assert_called_with(dict(old, size_gib=300))
            self.assertEqual(args['volume']['size_gib'], 200)
            with patch.dict(args['volume'], uid=1001), self.assertRaisesRegex(ValueError, 'identity'):
                identify(old)
            with patch.dict(metadata, UUID='foreign'), self.assertRaisesRegex(ValueError, 'probe'):
                identify(None)

    def test_warm_storage_requires_the_original_snapshot_before_guest_mutation(self):
        deployment = config()
        selected = {**deployment['template'], 'mode': 'prebaked', 'image_id': 'm-captured'}
        expected = {'Size': 150, 'Category': 'cloud_essd', 'DeleteWithInstance': True,
                    'SnapshotId': 's-selected'}
        attached = {**expected, 'Type': 'data', 'SourceSnapshotId': 's-different'}
        ecs = ECS(deployment)
        response = {'LaunchTemplateVersionSets': {'LaunchTemplateVersionSet': [{
            'LaunchTemplateId': selected['id'], 'VersionNumber': selected['version'],
            'LaunchTemplateData': {'DataDisks': {'DataDisk': [expected]}}}]}}
        with patch.object(dev_storage, 'original_disks', return_value=[attached]), patch.object(
                ecs, 'call', return_value=response), self.assertRaisesRegex(ValueError, 'captured template snapshot'):
            dev_storage.prepare_guest(deployment, ecs, {'template': selected}, 'i-warm',
                                      lambda *args: self.fail('must not touch a mismatched disk'))

class CaptureECS(ECS):
    def __init__(self, deployment):
        super().__init__(deployment)
        self.image = None
        self.snapshot = None
        self.drop_snapshot_response = False
        self.drop_create_response = False
        self.hide_next_lookup = False

    def call(self, action, **params):
        if action == 'StopInstance':
            self.calls.append((action, params))
            self.instances[params['InstanceId']]['Status'] = 'Stopped'
            return {}
        if action == 'DescribeSnapshots':
            rows = [self.snapshot] if self.snapshot else []
            return {'TotalCount': len(rows), 'Snapshots': {'Snapshot': rows}}
        if action == 'CreateSnapshot':
            self.calls.append((action, params))
            self.snapshot = {'SnapshotId': 's-system', 'SourceDiskId': params['DiskId'], 'SourceDiskType': 'system',
                             'SourceDiskSize': '40', 'SnapshotName': params['SnapshotName'], 'Status': 'accomplished'}
            if self.drop_snapshot_response:
                self.drop_snapshot_response = False
                raise TimeoutError('lost snapshot response')
            return {'SnapshotId': self.snapshot['SnapshotId']}
        if action == 'CreateImage':
            self.calls.append((action, params))
            self.image = {'ImageId': 'm-development', 'ImageName': params['ImageName'],
                          'ImageOwnerAlias': 'self', 'Architecture': 'x86_64', 'Status': 'Available',
                          'DiskDeviceMappings': {'DiskDeviceMapping': [
                              {'Device': '/dev/xvda', 'Size': '40', 'SnapshotId': 's-system'},
                              {'Device': '/dev/xvdb', 'Size': '150', 'SnapshotId': 's-data'}]}}
            if 'SnapshotId' in params:
                self.image['DiskDeviceMappings']['DiskDeviceMapping'] = [
                    {'Device': '/dev/xvda', 'Size': '40', 'SnapshotId': params['SnapshotId']}]
            if self.drop_create_response:
                self.drop_create_response = False
                self.hide_next_lookup = True
                raise TimeoutError()
            return {'ImageId': self.image['ImageId']}
        if action == 'DescribeImages' and params.get('ImageOwnerAlias') == 'self':
            self.calls.append((action, params))
            if self.hide_next_lookup:
                self.hide_next_lookup = False
                return {'Images': {'Image': []}}
            return {'Images': {'Image': [self.image] if self.image else []}}
        return super().call(action, **params)


class BakeUnitTest(unittest.TestCase):
    def test_cloud_assistant_restart_recovers_the_original_systemd_job(self):
        guest = Mock()
        guest.now.return_value = NOW
        guest._cloud.side_effect = [None, dev_image.AssistantRestarted('ClientRestarted')]
        guest._upload.return_value = 'd' * 64
        guest.read_file.return_value = b'log'
        facts = dict(user='ubuntu', home='/home/ubuntu', architecture='x86_64',
                     os='ubuntu-24.04', preparation_sha='a'*40)
        guest._run.side_effect = [
            b'LoadState=loaded\nActiveState=active\nSubState=running\n',
            b'LoadState=loaded\nActiveState=active\nSubState=exited\nResult=success\nExecMainStatus=0\n',
            b'yes', json.dumps(facts).encode()]
        original = dict(ssh=dict(user='ubuntu', home='/home/ubuntu'), token='b'*64,
                        preparation_sha='a'*40, deadline='2099-01-01T00:00:00Z')
        with tempfile.TemporaryDirectory() as temp:
            result = dev_image.guest_bake(guest, Path('archive'), original, Mock(directory=Path(temp)), Store(), 'key')
        self.assertEqual(result['preparation_sha'], original['preparation_sha'])
        self.assertEqual(guest._cloud.call_count, 2)
        unit = 'novarocks-dev-bake-' + 'b' * 24 + '.service'
        self.assertIn(unit, guest._cloud.call_args.args[0])
        self.assertIn('systemd-run', guest._cloud.call_args.args[0])
        self.assertEqual([call.args[0][-1] for call in guest._run.call_args_list[:2]], [unit, unit])

    def test_missing_bake_is_unknown_and_failed_bake_is_terminal(self):
        guest = Mock()
        guest.now.return_value = NOW
        guest._run.side_effect = [b'LoadState=not-found\n', b'LoadState=loaded\nActiveState=failed\nResult=exit-code\n']
        with self.assertRaisesRegex(RuntimeError, 'unknown'):
            dev_image.observe_bake(guest, 'unit', '2099-01-01T00:00:00Z')
        with self.assertRaisesRegex(ValueError, 'exit-code'):
            dev_image.observe_bake(guest, 'unit', '2099-01-01T00:00:00Z')
        guest._cloud.assert_not_called()


class BuildRecoveryTest(unittest.TestCase):
    def setUp(self):
        self.deployment = config()
        self.store = Store()
        self.ecs = CaptureECS(self.deployment)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name)
        self.disks = [{'Type': 'system', 'Size': 40, 'Device': '/dev/xvda', 'DiskId': 'd-builder-system'},
                      {'Type': 'data', 'Size': 150, 'Device': '/dev/xvdb', 'DiskId': 'd-builder-work'}]
        for obj, method, result in (
            (dev_image, 'preparation_archive', self.directory / 'original.tar.gz'),
            (dev_image, 'SSHGuest', object()),
            (dev_image, 'guest_bake', {'preparation_sha': self.deployment['preparation_sha'], 'storage_layout': 'system-tools'}),
            (dev_image, 'run_command', ''),
            (dev_storage, 'original_disks', self.disks),
        ):
            self.enterContext(patch.object(obj, method, return_value=result))

    def build(self):
        return dev_image.build(self.deployment, self.ecs, self.store, build_id='noble',
                               evidence_root=self.directory, now=lambda: NOW,
                               sleep=lambda _: None)

    def test_observer_error_keeps_machine_and_only_failed_unit_triggers_normal_cleanup(self):
        dev_image.guest_bake.side_effect = [dev_image.AssistantRestarted('unknown'), dev_image.BakeFailed('failed')]
        with self.assertRaises(dev_image.AssistantRestarted):
            self.build()
        self.assertFalse(self.ecs.calls_for('DeleteInstance'))
        self.assertFalse(self.ecs.calls_for('StopInstance'))
        with self.assertRaises(dev_image.BakeFailed):
            self.build()
        self.assertEqual(len(self.ecs.calls_for('RunInstances')), 1)
        self.assertFalse(self.ecs.calls_for('StopInstance')[0]['ForceStop'])
        self.assertFalse(self.ecs.calls_for('DeleteInstance')[0]['Force'])

    def test_lost_snapshot_response_recovers_only_the_original_system_disk(self):
        self.ecs.drop_snapshot_response = True
        with self.assertRaises(TimeoutError):
            self.build()
        captured = self.build()
        self.assertEqual([d['DiskId'] for d in captured['disks']], ['d-builder-system'])
        self.assertEqual([p['DiskId'] for p in self.ecs.calls_for('CreateSnapshot')], ['d-builder-system'])
        create, = self.ecs.calls_for('CreateImage')
        self.assertEqual(create['SnapshotId'], 's-system')
        self.assertNotIn('InstanceId', create)

    def test_unknown_capture_recovers_its_image_without_restarting_the_builder(self):
        self.ecs.drop_create_response = True
        with self.assertRaisesRegex(APIError, 'ImageCreationOutcomeUnknown'):
            self.build()
        self.assertEqual(self.ecs.instances['i-1']['Status'], 'Stopped')
        captured = self.build()
        self.assertEqual((captured['image_id'], captured['compute'], captured['builder_seconds']),
                         ('m-development', 'released', 'NOT_MEASURED'))
        self.assertEqual(self.build(), captured)
        for action in ('RunInstances', 'StopInstance', 'CreateImage', 'DeleteInstance'):
            self.assertEqual(len(self.ecs.calls_for(action)), 1, action)

    def test_publication_recovers_if_the_original_builder_was_already_released(self):
        put = self.store.put

        def interrupted(key, data, *, write_once):
            if key.endswith('/captured.json'):
                raise APIError('TransportUnknown')
            return put(key, data, write_once=write_once)

        with patch.object(self.store, 'put', side_effect=interrupted), self.assertRaises(APIError):
            self.build()
        self.assertFalse(self.ecs.instances)
        self.assertEqual(self.build()['builder_instance_id'], 'i-1')
        self.assertEqual(len(self.ecs.calls_for('RunInstances')), 1)
        self.assertEqual(len(self.ecs.calls_for('DeleteInstance')), 1)
