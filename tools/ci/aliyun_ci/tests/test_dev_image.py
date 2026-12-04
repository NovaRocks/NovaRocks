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
from itertools import count
import importlib.util
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import patch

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
                        'images':{k:{'id':'sha256:'+chr(97+i)*64} for i,k in enumerate(
                            ('iceberg-rest-oss','iceberg-spark-oss','rest-mv-oss'))}}

    def test_warm_template_restores_all_data_and_preserves_original(self):
        original=copy.deepcopy(self.base)
        warm=dev_image.warm_parameters(self.base,self.candidate)
        self.assertEqual(self.base,original)
        self.assertEqual(warm['DataDisk'],[{**original['DataDisks']['DataDisk'][0],
                                           'Device':'/dev/xvdb','SnapshotId':'s-data'}])
        self.assertEqual((warm['SystemDisk.Size'],warm['ImageId'],warm['ImageOwnerAlias'],warm['SpotDuration']),
                         (40,'m-example','self',0))
        with self.assertRaises(ValueError):
            dev_image.capture_disks([{'Device':'/dev/xvda','Size':'40','SnapshotId':'s-system'}], self.disks)

    def test_qualification_requires_actual_archive_sdk_cleanup_and_no_repairs(self):
        candidate=self.candidate
        end={'exit_code':0,'sdk_probe':'passed','sql':'passed','cleanup':'passed','writers_exited':True}
        uri='s3://bucket/dev/tasks/qualify/1/qualification/123'
        request={'image_id':'m-example','image_mode':'prebaked','instance_id':'i-new','qualify':True,
                 'sha':'b'*40,'preparation_sha':candidate['preparation_sha'],'qualification_probe_uri':uri}
        reuse={k:candidate[k] for k in ('home','uid','gid','sdk_python')}
        reuse['images']={k:v['id'] for k,v in candidate['images'].items()}
        probe={'uri':uri,'sha256':'a'*64,**{k:{'ok':True} for k in ('put','get','delete')},
               'stat':{'ok':True,'status':404,'exists':False}}
        def check(log=b'', new='i-new'):
            out=io.BytesIO()
            with tarfile.open(fileobj=out,mode='w:gz') as archive:
                rows={'request.json':request,'end.json':end,'image-reuse.json':reuse,'sdk-probe.json':probe}
                for name,data in [(name,json.dumps(value).encode()) for name,value in rows.items()]+[('workload.log',log)]:
                    header=tarfile.TarInfo(name); header.size=len(data)
                    archive.addfile(header,io.BytesIO(data))
            packed=out.getvalue()
            run={'passed':True,'archive':'verified','evidence':{'key':'remote','sha256':hashlib.sha256(packed).hexdigest()},
                 'instance_id':new,'sha':'b'*40}
            return dev_image.qualification_proof(packed,candidate,run)
        self.assertEqual(check()['sdk_probe'],'passed')
        with self.assertRaises(ValueError):
            check(b'NOVA_FIXTURE_INPUT {"action":"derived_build"}\n')
        with self.assertRaises(ValueError):
            check(new='i-builder')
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

    def test_template_search_recovers_a_version_beyond_the_first_page(self):
        ecs = ECS(config())
        sequence = count(1)

        def versions(action, **params):
            self.assertEqual(action, 'DescribeLaunchTemplateVersions')
            page = next(sequence)
            self.assertEqual(params['PageNumber'], page)
            rows = [{'LaunchTemplateId': 'lt-original', 'VersionNumber': i} for i in range(1, 51)]
            if page == 2:
                rows = [{'LaunchTemplateId': 'lt-original', 'VersionNumber': 51, 'VersionDescription': 'capture'}]
            return {'TotalCount': 51, 'LaunchTemplateVersionSets': {'LaunchTemplateVersionSet': rows}}

        with patch.object(ecs, 'call', side_effect=versions):
            self.assertEqual(dev_image.template_version_by_description(ecs, 'cn-beijing', 'lt-original', 'capture'), 51)


class CaptureECS(ECS):
    def __init__(self, deployment):
        super().__init__(deployment)
        self.image = None
        self.drop_create_response = False
        self.hide_next_lookup = False

    def call(self, action, **params):
        if action == 'StopInstance':
            self.calls.append((action, params))
            self.instances[params['InstanceId']]['Status'] = 'Stopped'
            return {}
        if action == 'CreateImage':
            self.calls.append((action, params))
            self.image = {'ImageId': 'm-development', 'ImageName': params['ImageName'],
                          'ImageOwnerAlias': 'self', 'Architecture': 'x86_64', 'Status': 'Available',
                          'DiskDeviceMappings': {'DiskDeviceMapping': [
                              {'Device': '/dev/xvda', 'Size': '40', 'SnapshotId': 's-system'},
                              {'Device': '/dev/xvdb', 'Size': '150', 'SnapshotId': 's-data'}]}}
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


class BuildRecoveryTest(unittest.TestCase):
    def setUp(self):
        self.deployment = config()
        self.store = Store()
        self.ecs = CaptureECS(self.deployment)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name)
        self.disks = [{'Type': 'system', 'Size': 40, 'Device': '/dev/xvda'},
                      {'Type': 'data', 'Size': 150, 'Device': '/dev/xvdb'}]
        for obj, method, result in (
            (dev_image, 'preparation_archive', self.directory / 'original.tar.gz'),
            (dev_image, 'SSHGuest', object()),
            (dev_image, 'guest_bake', {'preparation_sha': self.deployment['preparation_sha']}),
            (dev_image, 'run_command', ''),
            (dev_storage, 'original_disks', self.disks),
        ):
            self.enterContext(patch.object(obj, method, return_value=result))

    def build(self):
        return dev_image.build(self.deployment, self.ecs, self.store, build_id='noble',
                               evidence_root=self.directory, now=lambda: NOW,
                               sleep=lambda _: self.fail('unexpected wait for a stopped builder'))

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
