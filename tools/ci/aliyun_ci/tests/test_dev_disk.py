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

"""Request, observe and reconnect an independent ECS disk."""

import base64
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import timedelta
import json
from pathlib import Path
import threading
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

from aliyun_ci import dev_cloud as cloud, dev_disk, dev_image_binding as binding
from aliyun_ci.config import validate_config
from aliyun_ci.dev_task import Actions, resume_dev, close_dev, status_dev
from aliyun_ci.ports import APIError
from .test_dev_task import ECS, NOW, Store, config


class Compute(ECS):
    def __init__(self, cfg):
        super().__init__(cfg)
        self.lock = threading.RLock()
        self.disk = None
        self.refuse = None
        self.publication = 'idle'
        self.lost = set()
        self.launch = {'ZoneId': 'cn-beijing-f', 'VSwitchId': 'vsw-original',
                       'SecurityGroupId': 'sg-test', 'RamRoleName': cfg['instance_ram_role'],
                       'ImageId': self.launch_image, 'InstanceType': 'ecs.c9i.2xlarge',
                       'SystemDisk.Size': 40, 'SystemDisk.Category': 'cloud_essd',
                       'SystemDisk.PerformanceLevel': 'PL0', 'SystemDisk.DeleteWithInstance': True,
                       'SpotDuration': 1, 'SpotStrategy': 'SpotAsPriceGo', 'InstanceChargeType': 'PostPaid',
                       'DataDisks': {'DataDisk': []}}

    def call(self, action, **params):
        with self.lock:
            if action == 'DescribeLaunchTemplateVersions':
                reply = super().call(action, **params)
                reply['LaunchTemplateVersionSets']['LaunchTemplateVersionSet'][0]['LaunchTemplateData'] = self.launch
                return reply
            if action == 'RunInstances':
                assert 'DataDisk' not in params
                reply = super().call(action, **params)
                instance = self.instances[reply['InstanceIdSets']['InstanceIdSet'][0]]
                instance.update({k: self.launch[k] for k in ('InstanceType', 'InstanceChargeType', 'SpotStrategy', 'ZoneId')})
                if 'SpotStrategy' in params:
                    instance['SpotStrategy'] = params['SpotStrategy']
                instance['VpcAttributes'] = {'VSwitchId': 'vsw-original'}
                return reply
            if action == 'RunCommand':
                assert b'novarocks-dev-publishing-' in base64.b64decode(params['CommandContent'])
                return dict(InvokeId='check-publish')
            if action == 'DescribeInvocationResults':
                assert params['InvokeId'] == 'check-publish'
                row = dict(InstanceId=params['InstanceId'], InvokeId=params['InvokeId'], InvocationStatus='Success',
                           ExitCode=0, Output=base64.b64encode(self.publication.encode()).decode())
                return dict(Invocation=dict(InvocationResults=dict(InvocationResult=[row])))
            if action == 'StopInstance':
                self.calls.append((action, params))
                assert params['ForceStop'] is False
                self.instances[params['InstanceId']]['Status'] = 'Stopped'
                return {}
            if action == 'DeleteInstance':
                reply = super().call(action, **params)
                if self.disk and self.disk['InstanceId'] == params['InstanceId']:
                    self.disk.update(InstanceId='', Status='Available')
                return reply
            if action not in ('DescribeDisks', 'CreateDisk', 'AttachDisk'):
                return super().call(action, **params)
            self.calls.append((action, params))
            if action == 'DescribeDisks':
                rows = []
                if identifier := params.get('InstanceId'):
                    rows.append(dict(DiskId='d-system', InstanceId=identifier, Type='system', Category='cloud_essd',
                                     Device='/dev/xvda', Size=40, PerformanceLevel='PL0', DeleteWithInstance=True))
                    if self.disk and self.disk['InstanceId'] == identifier:
                        rows.append(self.disk)
                elif self.disk:
                    assert params.get('DiskIds') == '["d-retained"]' or params.get('Tag')
                    rows.append(self.disk)
                return {'TotalCount': len(rows), 'Disks': {'Disk': deepcopy(rows)}}
            if action == 'CreateDisk':
                assert not self.disk and 'Category' not in params
                if self.refuse:
                    raise self.refuse
                self.disk = {k: params[k] for k in ('RegionId', 'ZoneId', 'PerformanceLevel', 'Size')}
                self.disk.update(Category=params['DiskCategory'], SourceSnapshotId=params.get('SnapshotId'))
                self.disk.update(DiskId='d-retained', Type='data', InstanceId='', Status='Available', DeleteWithInstance=False,
                                 Tags={'Tag': [dict(TagKey=t['Key'], TagValue=t['Value']) for t in params['Tag']]})
            else:
                assert params['DeleteWithInstance'] is False and params['DiskId'] == self.disk['DiskId']
                self.disk.update(InstanceId=params['InstanceId'], Status='In_use', Device='/dev/xvdb')
            if action in self.lost:
                self.lost.remove(action)
                raise TimeoutError()
            return {'DiskId': self.disk['DiskId']}


class DiskTests(unittest.TestCase):
    def setUp(self):
        self.value = config().data
        settings = json.loads((Path(__file__).parents[1] / 'config.dev.example.json').read_text())['work_disk']
        self.value['work_disk'] = settings
        self.cfg = validate_config(self.value)
        self.ecs = Compute(self.cfg)
        self.oss = Store()
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.opts = dict(task='checkout', evidence_root=Path(directory.name), now=lambda: NOW, sleep=lambda _: None)

    def opening(self, **kw):
        return cloud.open_attempt(self.cfg, self.oss, 'checkout', False, lambda: NOW, ecs=self.ecs, **kw)

    def allocate(self, observer, **kw):
        return cloud.allocate(self.cfg, self.ecs, self.oss, self.opening(**kw),
                              Mock(observer=observer, marks={}), lambda: NOW, lambda _: time.sleep(0.001))

    def test_original_disk_precedes_compute_and_recovers_both_lost_responses(self):
        self.ecs.lost = {'CreateDisk', 'AttachDisk'}
        machine = self.allocate('first')
        self.assertEqual(machine, self.allocate('second'))
        opening = self.opening()
        self.assertEqual(opening['disk_owner'], 1)
        self.assertEqual(self.ecs.disk['Size'], 150)
        self.assertNotEqual(self.ecs.calls_for('CreateDisk')[0]['ClientToken'], opening['token'])
        mutations = [name for name, _ in self.ecs.calls if not name.startswith('Describe')]
        self.assertEqual(mutations, ['CreateDisk', 'RunInstances', 'AttachDisk'])
        root = cloud.attempt_root(self.cfg, opening)
        self.assertEqual(cloud.optional(self.oss, root + '/disk.json')['disk_id'], 'd-retained')
        self.assertEqual(cloud.optional(self.oss, root + '/running-disks.json')['disk_id'], 'd-retained')

    def select_snapshot(self):
        proposal = self.opening()
        self.oss = Store()
        selection = dict(source='snapshot', reason='selected', snapshot_id='s-frozen', size_gib=80,
                         uuid=proposal['work_disk']['uuid'], key='f' * 64)
        proposal['work_disk'] = dev_disk.select(proposal, self.value['work_disk'], 150, selection=selection)
        return cloud.elect(self.oss, cloud.attempt_root(self.cfg, proposal) + '/open.json', proposal)

    def test_snapshot_request_recovers_lost_responses_without_reselection(self):
        opening = self.select_snapshot()
        self.ecs.lost = {'CreateDisk', 'AttachDisk'}
        self.allocate('original')
        self.allocate('reconnect')
        request, = self.ecs.calls_for('CreateDisk')
        self.assertEqual((request['DiskCategory'], request['SnapshotId'], request['Size']),
                         ('cloud_essd', 's-frozen', 150))
        self.assertEqual(request['ClientToken'], opening['work_disk']['ClientToken'])
        self.ecs.disk['SourceSnapshotId'] = 's-wrong'
        with self.assertRaisesRegex(ValueError, 'source'):
            dev_disk.ensure(self.cfg, self.ecs, self.oss, opening, 'second', lambda: NOW, None)
        self.assertFalse(self.ecs.calls_for('ListTagResources'))
        self.assertEqual(len(self.ecs.calls_for('CreateDisk')), 1)

    def test_only_definite_create_disk_snapshot_refusal_closes_the_exact_attempt(self):
        opening = self.select_snapshot()
        actions = Actions(self.cfg, self.oss, opening)
        action = actions.submit_round(dict(kind='round', key='fetch', explicit_key=True, sha='1' * 40, tree='2' * 40,
                                           test='rust', rust_filter=None, observer='first', bundle_sha256='3' * 64))
        self.ecs.refuse = APIError('InvalidSnapshotId.NotFound')
        with self.assertRaises(dev_disk.SnapshotGone):
            self.allocate('first')
        self.assertEqual(actions.result(action)['state'], 'not_started')
        self.assertEqual(actions.result(action)['archive'], 'not_run')
        self.assertEqual(list(actions.rows())[-1]['kind'], 'close')
        original, closed = cloud.latest(self.cfg, self.oss, opening['task'])
        self.assertEqual(original, opening)
        self.assertEqual(closed['compute'], 'released')
        self.assertEqual(closed['disk']['state'], 'snapshot_gone')
        self.assertEqual(closed['disk']['snapshot_id'], 's-frozen')
        self.assertFalse(self.ecs.calls_for('RunInstances') or self.ecs.calls_for('DeleteInstance'))
        self.ecs.refuse = None
        retry = self.opening()
        self.assertEqual(retry['attempt'], 2)
        self.assertNotEqual(retry['work_disk']['ClientToken'], opening['work_disk']['ClientToken'])
        # A late observer of the first submission cannot close the new attempt.
        with self.assertRaises(dev_disk.SnapshotGone):
            dev_disk.ensure(self.cfg, self.ecs, self.oss, original, 'late', lambda: NOW, None)
        self.assertEqual(cloud.latest(self.cfg, self.oss, opening['task']), (retry, None))
        self.assertEqual(len(self.ecs.calls_for('CreateDisk')), 1)

    def test_snapshot_permission_or_unknown_outcome_never_elects_another_disk(self):
        for error in (APIError('Forbidden'), TimeoutError(), APIError('InvalidSnapshotId.NotReady')):
            with self.subTest(error=error):
                self.oss, self.ecs = Store(), Compute(self.cfg)
                opening = self.select_snapshot()
                self.ecs.refuse = error
                for failure in (type(error), TimeoutError):
                    with self.assertRaises(failure):
                        dev_disk.ensure(self.cfg, self.ecs, self.oss, opening, 'first',
                                        lambda: NOW + timedelta(days=1), None)
                    self.ecs.refuse = APIError('InvalidSnapshotId.NotFound')
                self.assertEqual(len(self.ecs.calls_for('CreateDisk')), 1)
                self.assertEqual(cloud.latest(self.cfg, self.oss, opening['task']), (opening, None))
                self.assertIsNone(dev_disk.snapshot_refusal(self.cfg, self.ecs, self.oss, opening))

    def test_on_demand_is_explicit_scoped_and_checked_against_the_actual_instance(self):
        self.value['launch_overrides']['spot_strategy'] = 'NoSpot'
        self.cfg = validate_config(self.value)
        machine = self.allocate('temporary')
        self.assertEqual(machine['SpotStrategy'], 'NoSpot')
        self.assertEqual(self.ecs.launch['SpotStrategy'], 'SpotAsPriceGo')
        request, = self.ecs.calls_for('RunInstances')
        self.assertEqual(request['InstanceChargeType'], 'PostPaid')
        self.assertEqual(request['SpotStrategy'], 'NoSpot')
        self.assertNotIn('SpotDuration', request)
        self.assertFalse(self.ecs.disk['DeleteWithInstance'])
        self.value['launch_overrides'].pop('spot_strategy')
        self.cfg = validate_config(self.value)
        self.assertEqual(self.allocate('reconnect')['InstanceId'], machine['InstanceId'])
        self.ecs.instances[machine['InstanceId']]['SpotStrategy'] = 'SpotAsPriceGo'
        with self.assertRaisesRegex(ValueError, 'SpotStrategy'):
            self.allocate('mismatch')
        self.assertEqual(len(self.ecs.calls_for('RunInstances')), 1)

    def layout(self, opening):
        return dict(disk_id='d-retained', uuid=opening['work_disk']['uuid'], label='novarocks-dev',
                      size_gib=150, user='ubuntu', uid=1000, gid=1000, home='/home/ubuntu', bindings={},
                      root='/srv/novarocks-dev', format_state='formatted')

    def test_only_replacement_can_explicitly_return_to_the_original_spot_template(self):
        self.value['launch_overrides']['spot_strategy'] = 'NoSpot'
        self.cfg = validate_config(self.value)
        first = self.allocate('temporary')
        previous = self.opening()
        with self.assertRaisesRegex(ValueError, 'original attempt is on-demand'):
            resume_dev(self.cfg, self.ecs, self.oss, use_template_spot=True, **self.opts)
        self.assertEqual(len(self.ecs.calls_for('RunInstances')), 1)
        layout = self.layout(previous)
        proof = dict(**layout, unmounted=True, ext4={'needs_recovery': False})
        with patch('aliyun_ci.dev_storage.prepare_guest', return_value={'layout': proof}):
            close_dev(self.cfg, self.ecs, self.oss, **self.opts)
        guest = Mock(storage={'layout': layout})
        guest._run.return_value = b''
        self.cfg = validate_config(dict(self.value, cargo_registry='crates-io'))
        restored = resume_dev(self.cfg, self.ecs, self.oss, use_template_spot=True,
                              guest_factory=Mock(return_value=guest), **self.opts)
        guest.configure_registry.assert_called_once_with()
        self.assertEqual(self.opening()['cargo_registry'], 'aliyun')
        self.assertEqual(restored['previous_instance_id'], first['InstanceId'])
        self.assertEqual(restored['disk_id'], layout['disk_id'])
        self.assertEqual(self.ecs.instances[restored['instance_id']]['SpotStrategy'], 'SpotAsPriceGo')
        first_request, second_request = self.ecs.calls_for('RunInstances')
        self.assertEqual(first_request['SpotStrategy'], 'NoSpot')
        self.assertNotIn('SpotStrategy', second_request)
        self.assertEqual(len(self.ecs.calls_for('CreateDisk')), 1)
        self.assertEqual(previous['launch_overrides']['spot_strategy'], 'NoSpot')
        self.assertEqual(self.opening()['template'], previous['template'])
        self.assertEqual(self.opening()['work_disk'], previous['work_disk'])

    def test_refuse_unsupported_purchase_overrides(self):
        for value in ('SpotWithPriceLimit', 'NoSpot', ''):
            data = deepcopy(self.value)
            data['launch_overrides']['spot_strategy'] = value
            if value == 'NoSpot':
                data.pop('work_disk')
            with self.assertRaisesRegex(ValueError, 'spot_strategy'):
                validate_config(data)
        machine = self.allocate('original')
        self.assertEqual(machine['SpotStrategy'], 'SpotAsPriceGo')
        self.assertNotIn('SpotStrategy', self.ecs.calls_for('RunInstances')[0])

    def test_concurrent_stations_share_disk_uuid_and_token(self):
        with ThreadPoolExecutor(max_workers=2) as pool:
            a, b = pool.map(self.allocate, ('a', 'b'))
        self.assertEqual(a, b)
        self.assertEqual(len(self.ecs.calls_for('CreateDisk')), 1)
        self.assertEqual(dev_disk.original(self.cfg, self.oss, self.opening())['request'], self.opening()['work_disk'])

    def test_system_only_builder_and_explicit_capacity(self):
        self.allocate('builder', builder=True)
        self.assertFalse(self.ecs.calls_for('CreateDisk'))
        self.assertFalse(self.ecs.calls_for('AttachDisk'))
        self.oss = Store()
        self.ecs = Compute(self.cfg)
        self.allocate('worker', data_disk_size_gib=80)
        self.assertEqual(self.ecs.disk['Size'], 80)
        with self.assertRaisesRegex(ValueError, 'original attempt'):
            self.opening(data_disk_size_gib=90)

    def test_config_and_template_fail_before_creating_any_resource(self):
        for field, value in [('size_gib', True), ('zone_id', 'cn-other-f'), ('snapshots', True), ('category', 'unknown')]:
            with self.subTest(field=field), self.assertRaises(ValueError):
                validate_config(dict(self.value, work_disk={**self.value['work_disk'], field: value}))
        for change in [dict(DataDisks={'DataDisk': [self.ecs.template_work_disk]}), dict(ZoneId='other'),
                       dict(SpotDuration=0), dict(InstanceType='other'), {'SystemDisk.DeleteWithInstance': False}]:
            self.ecs = Compute(self.cfg)
            self.ecs.launch.update(change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.allocate('first')
            self.assertFalse(self.ecs.calls_for('CreateDisk'))
            self.assertFalse(self.ecs.calls_for('RunInstances'))

    def test_foreign_or_missing_disk_never_causes_replacement(self):
        self.allocate('first')
        original = self.ecs.disk
        for change in [dict(Size=1), dict(DeleteWithInstance=True), dict(ZoneId='elsewhere'),
                       dict(InstanceId='i-other'), dict(SourceSnapshotId='s-other'), dict(Tags={}), None]:
            self.ecs.disk = dict(original, **change) if change else None
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.allocate('second')
        self.assertEqual(len(self.ecs.calls_for('CreateDisk')), 1)
        self.assertEqual(len(self.ecs.calls_for('RunInstances')), 1)

    def test_numeric_version_is_scoped_to_the_template_and_not_the_work_disk(self):
        candidate = dict(region=self.cfg['region'], preparation_sha=self.cfg['preparation_sha'], image_id='m-new',
                         storage_layout='system-tools', disks=[dict(Type='system', Device='/dev/xvda',
                                                                    Size=40, SnapshotId='s-system')])
        target = self.cfg['template']
        first, second = [binding.make_binding(self.ecs.launch, candidate, dict(target, id=name), independent=True)
                         for name in ('lt-first', 'lt-second')]
        self.assertNotEqual(binding.digest(first), binding.digest(second))
        self.assertEqual(first['data_disks'], [])
        self.assertEqual(first['template_version'], second['template_version'])

    def test_reconnect_release_and_replace_preserve_one_original_disk_and_dirty_files(self):
        first = self.allocate('original')
        opening = self.opening()
        layout = self.layout(opening)
        guest = Mock(storage={'layout': layout})
        guest._run.return_value = b'0' * 40 + b'\n M src/main.rs\n?? notes\n'
        def recover():
            return resume_dev(self.cfg, self.ecs, self.oss, guest_factory=Mock(return_value=guest), **self.opts)
        self.assertEqual(recover()['instance_id'], first['InstanceId'])
        proof = dict(unmounted=True, disk_id=layout['disk_id'], uuid=layout['uuid'], ext4={'needs_recovery': False})
        with patch('aliyun_ci.dev_storage.prepare_guest', return_value={'layout': proof}) as unmount:
            closed = close_dev(self.cfg, self.ecs, self.oss, **self.opts)
        self.assertTrue(unmount.call_args.kwargs['unmount'])
        self.assertFalse(self.ecs.calls_for('DeleteInstance')[0]['Force'])
        self.assertEqual(closed['disk']['state'], 'retained')
        with self.assertRaisesRegex(ValueError, 'dev-resume'):
            self.opening()
        current = recover()
        self.assertEqual(current['previous_instance_id'], first['InstanceId'])
        self.assertNotEqual(first['InstanceId'], current['instance_id'])
        self.assertEqual(current['git_status'], [' M src/main.rs', '?? notes'])
        self.assertEqual(current['test'], 'not_run')
        self.assertEqual(status_dev(self.cfg, self.ecs, self.oss, **self.opts)['disk']['state'], 'attached')
        self.assertEqual(len(self.ecs.calls_for('CreateDisk')), 1)
        self.assertEqual(len(self.ecs.calls_for('RunInstances')), 2)
        self.assertEqual({x['DiskId'] for x in self.ecs.calls_for('AttachDisk')}, {'d-retained'})
        guest.stage.assert_not_called()
        guest.start.assert_not_called()

    def test_original_compute_loss_does_not_permit_guessing_an_attached_or_missing_disk(self):
        instance = self.allocate('original')
        del self.ecs.instances[instance['InstanceId']]
        with self.assertRaisesRegex(ValueError, 'still attached'):
            resume_dev(self.cfg, self.ecs, self.oss, **self.opts)
        self.ecs.disk = None
        with self.assertRaisesRegex(ValueError, 'missing'):
            resume_dev(self.cfg, self.ecs, self.oss, **self.opts)
        self.assertEqual(len(self.ecs.calls_for('RunInstances')), 1)
        self.assertEqual(len(self.ecs.calls_for('CreateDisk')), 1)
