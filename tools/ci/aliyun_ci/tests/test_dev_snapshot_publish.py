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

"""Exercise real publication orchestration with in-memory ECS and guest ports."""
from copy import deepcopy
from datetime import timedelta
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from aliyun_ci import dev_cloud as cloud, dev_publication, dev_snapshot as snapshots, dev_snapshot_publish as publisher
from aliyun_ci.config import validate_config
from aliyun_ci.lifecycle import tags_of
from aliyun_ci.plan import timestamp
from aliyun_ci.ports import APIError
from aliyun_ci.sdk import rpc_parameters
from .test_dev_snapshot import ECS, compatibility, enable_snapshots, example, native, VOLUME


REQUEST = 'build-example'
GIB = publisher.GIB


def pairs(params):
    return {item['Key']: item['Value'] for item in params['Tag']}


class Compute(ECS):
    def __init__(self, config):
        super().__init__(config)
        self.events = []
        self.zone = config['work_disk']['zone_id']
        self.created = timestamp(cloud.utcnow() - timedelta(hours=1))
        self.volumes = {}
        self.lose = set()
        self.reject = {}
        self.no_ack = set()
        self.charge = .002
        self.calls = []
        for name, size in [('system', 40), ('source', 150), ('kept', 125)]:
            self.volumes['d-' + name] = dict(DiskId='d-' + name, Type='system' if name == 'system' else 'data',
                Category='cloud_essd', PerformanceLevel='PL0', Size=size, RegionId=self.region, ZoneId=self.zone,
                Status='Available' if name == 'kept' else 'In_use', InstanceId='' if name == 'kept' else 'i-source',
                DeleteWithInstance=name == 'system', DiskChargeType='PostPaid', CreationTime=self.created,
                Tags=native({}))

    def call(self, action, **params):
        if action in ('ListTagResources', 'DescribeSnapshots'):
            return super().call(action, **params)
        if action == 'DescribeDisks':
            self.calls.append((action, params))
            rows = list(self.volumes.values())
            if 'Tag' in params:
                rows = [row for row in rows if all(tags_of(row).get(k) == v for k, v in pairs(params).items())]
            for k in ('InstanceId', 'DiskChargeType', 'Category', 'DiskType', 'SnapshotId'):
                key = {'DiskType': 'Type', 'SnapshotId': 'SourceSnapshotId'}.get(k, k)
                if k in params:
                    rows = [r for r in rows if r.get(key) == params[k]]
            if 'DiskIds' in params:
                rows = [r for r in rows if r['DiskId'] in json.loads(params['DiskIds'])]
            start = int(params.get('NextToken', 0))
            return {'Disks': {'Disk': deepcopy(rows[start:start + 2])},
                    'NextToken': str(start + 2) if start + 2 < len(rows) else ''}
        if action == 'DescribeSnapshotLinks':
            if action in self.reject:
                raise APIError(self.reject[action])
            link = dict(RegionId=self.region, SourceDiskId=json.loads(params['DiskIds'])[0], TotalSize=1234)
            return dict(TotalCount=1, SnapshotLinks={'SnapshotLink':[link]})
        if action == 'DescribeAvailableResource':
            disk = dict(Value='cloud_essd', Status='Available', Min=1, Max=65536, Unit='GiB')
            kind = dict(Type='DataDisk', SupportedResources={'SupportedResource':[disk]})
            zone = dict(ZoneId=self.zone, RegionId=self.region, Status='Available',
                        AvailableResources={'AvailableResource':[kind]})
            return dict(AvailableZones={'AvailableZone':[zone]})
        if action == 'DescribePrice':
            self.calls.append((action, params))
            return dict(PriceInfo={'Price': dict(Currency='CNY', TradePrice=params['DataDisk'][0]['Size'] * self.charge)})
        self.calls.append((action, params))
        role = None
        if action == 'CreateDisk':
            role = pairs(params)['DiskUse']
        elif action in ('AttachDisk', 'DetachDisk'):
            role = tags_of(self.volumes[params['DiskId']])['DiskUse']
        elif action == 'TagResources':
            role = params['ResourceType']
        step = action + ('-' + role if role else '')
        self.events.append(step)
        if step in self.reject:
            raise APIError(self.reject[step], 'sensitive error')
        if step in self.no_ack:
            raise TimeoutError()
        if action == 'CreateDisk':
            identifier = 'd-' + role
            if identifier in self.volumes:
                raise AssertionError('reissued CreateDisk')
            self.volumes[identifier] = dict(self.volumes['d-kept'], DiskId=identifier, Size=params['Size'],
                Category=params['DiskCategory'], Tags=native(pairs(params)), SourceSnapshotId=params.get('SnapshotId'))
            result = dict(DiskId=identifier)
        elif action in ('AttachDisk', 'DetachDisk'):
            assert params['DeleteWithInstance'] is False and params['InstanceId'] == 'i-source'
            row = self.volumes[params['DiskId']]
            if action == 'AttachDisk':
                row.update(Status='In_use', InstanceId=params['InstanceId'])
            else:
                row.update(Status='Available', InstanceId='')
            result = {}
        elif action == 'CreateSnapshot':
            disk = self.volumes[params['DiskId']]
            assert disk['Status'] == 'Available' and not disk['InstanceId']
            assert 's-c' not in self.rows and 'Status' not in pairs(params)
            self.rows['s-c'] = dict(SnapshotId='s-c', SnapshotType='user', RegionId=self.region,
                SourceDiskType='data', SourceDiskId=disk['DiskId'], SourceDiskSize=str(disk['Size']),
                Status='accomplished', Available=True, Usage='none', Tags=native(pairs(params)),
                CreationTime=timestamp(cloud.utcnow()))
            result = dict(SnapshotId='s-c')
        elif action == 'TagResources':
            rows = self.rows if role == 'snapshot' else self.volumes
            row = rows[params['ResourceId'][0]]
            row['Tags'] = native(dict(tags_of(row), **pairs(params)))
            assert len(tags_of(row)) <= 20
            result = {}
        else:
            raise AssertionError(action)
        if step in self.lose:
            self.lose.remove(step)
            raise TimeoutError()
        return result


class Guest:
    def __init__(self, source, ecs):
        self.ecs = ecs
        self.source = source
        self.fail = None
        self.binding = compatibility()
        self.sizes = dict(scratch_required_bytes=14 * GIB + 1, publication_required_bytes=8 * GIB)
        self.replayed = 7 * GIB
        self.bad_marker = False

    def __call__(self, operation, **args):
        self.ecs.events.append(operation + ('-' + args['role'] if 'role' in args else ''))
        if self.fail == operation:
            raise ValueError('guest refused operation')
        if operation == 'begin':
            return dict(record_sha256=self.source['record_sha256'], owner=self.source['owner'],
                        compatibility=self.binding, source={'sha': 'c' * 40})
        if operation == 'recover':
            return {'cleanup_only': True}
        if operation == 'estimate':
            return self.sizes
        if operation == 'unmount':
            assert args['disk']['DiskId'] == 'd-' + args['role']
            return dict(unmounted=True, disk_id=args['disk']['DiskId'])
        if operation == 'finish':
            return dict(released=True)
        for role, disk in args['volumes'].items():
            assert disk['DiskId'] == 'd-' + role and disk['InstanceId'] == 'i-source'
            assert disk['Type'] == 'data' and disk['DeleteWithInstance'] is False
            assert disk['uuid'] == tags_of(self.ecs.volumes[disk['DiskId']])['VolumeUuid']
        if operation == 'stage':
            return dict(staged_bytes=10 * GIB)
        usage = dict(logical_bytes=6 * GIB, allocated_bytes=5 * GIB, manifest_sha256='a' * 64)
        if operation == 'replay':
            return dict(usage, publication_required_bytes=self.replayed)
        if operation == 'verify':
            assert args['volumes']['trial']['SourceSnapshotId'] == 's-c'
            assert args['publication_disk_id'] == 'd-publication' and args['manifest_sha256'] == 'a' * 64
            if self.bad_marker:
                usage['manifest_sha256'] = '0' * 64
        return dict(usage, key=compatibility()['key'], schema=1, disk_id='d-publication', request_id=REQUEST)


class PublicationTest(unittest.TestCase):
    def setUp(self):
        data = example()
        data['template'].update(mode='prebaked', image_id='m-proven')
        enable_snapshots(data)
        self.config = validate_config(data)
        self.ecs = Compute(self.config)
        self.source = dict(instance_id='i-source', request_id=REQUEST, build_record='/home/ubuntu/build.json',
            deadline=timestamp(cloud.utcnow() + timedelta(minutes=15)), record_sha256='d' * 64,
            owner=dict(kind='managed', task='build', attempt=1, round=4, instance_id='i-source', disk_id='d-source'),
            source_disk=dict(DiskId='d-source', Size=150, DeleteWithInstance=False))
        self.guest = Guest(self.source, self.ecs)
        self.auth = dict(request_id=REQUEST, record_sha256=self.source['record_sha256'], payer='dev',
            max_total_gib=50, max_disk_cny_per_hour=1, snapshot_cny_per_gib_month=.15, snapshot_price_source='rate-card',
            max_snapshot_cny_per_month=5, regional_essd_quota_gib=350, quota_source='quota-center')
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        record = dict(compatibility=compatibility(), source={'sha': 'a' * 40})
        tags = snapshots.snapshot_tags(self.config, 'prior', record, 'b' * 64, VOLUME)
        self.ecs.rows['s-a'] = dict(SnapshotId='s-a', SnapshotType='user', RegionId=self.config['region'],
            SourceDiskType='data', SourceDiskId='d-old', SourceDiskSize='100', Status='accomplished', Available=True,
            Usage='disk', Tags=native(dict(tags, Status='published')), CreationTime=self.ecs.created)

    def publish(self, expected):
        result = publisher.publish(self.config, self.ecs, REQUEST, self.source, self.guest, self.auth, self.directory)
        self.assertEqual(result, json.loads((self.directory / 'resources.json').read_bytes()))
        self.assertEqual(result['state'], expected, result)
        self.assertEqual(result['request_id'], REQUEST)
        self.assertFalse(self.ecs.history('DeleteDisk') or self.ecs.history('DeleteSnapshot'))
        self.assertEqual(self.ecs.volumes['d-source']['InstanceId'], 'i-source')
        selected = snapshots.select(self.config, self.ecs, compatibility(), 150)
        self.assertEqual(selected['snapshot_id'], 's-c' if expected == 'published' else 's-a')
        return result

    def test_custom_registry_releases_reservation_before_allocating_disks(self):
        self.guest.binding['fields']['registry'] = 'custom-source'
        self.publish('failed')
        self.assertEqual(self.ecs.events, ['begin', 'finish'])
        self.assertFalse(self.ecs.history('CreateDisk'))

    def test_estimate_counts_retained_regional_disks_and_never_provisions(self):
        self.auth = None
        result = self.publish('estimated')
        self.assertEqual(self.ecs.events, ['begin', 'estimate', 'finish'])
        self.assertEqual(result['quote']['regional_gib'], 275)
        self.assertEqual(result['quote']['additional_gib'], 31)
        self.assertEqual(result['quote']['disks']['scratch']['size_gib'], 15)
        params = rpc_parameters(self.ecs.history('DescribePrice')[0])
        self.assertEqual(params['DataDisk.1.PerformanceLevel'], 'PL0')

    def test_budget_quota_and_invalid_scope_stop_before_allocation(self):
        original = self.auth
        for key, value in [('max_total_gib', 30), ('max_disk_cny_per_hour', .01),
                           ('max_snapshot_cny_per_month', 1), ('regional_essd_quota_gib', 305),
                           ('record_sha256', 'a' * 64), ('quota_source', ''), ('max_total_gib', True)]:
            with self.subTest(key=key, value=value):
                self.auth = dict(original, **{key: value})
                result = self.publish('failed')
                if 'quote' in result:
                    self.assertIn(key, result['quote']['gaps'])
        self.assertFalse(self.ecs.history('CreateDisk'))

    def test_replay_updates_required_capacity_before_publication_disk(self):
        self.guest.replayed = 25 * GIB
        result = self.publish('failed')
        self.assertEqual(result['pending_disk_ids'], ['d-scratch'])
        self.assertEqual(result['quote']['total_gib'], 65)
        self.assertEqual(result['resources']['scratch']['state'], 'Available')

    def test_full_sequence_lost_responses_and_offline_readback(self):
        self.ecs.lose.update(['CreateDisk-scratch', 'AttachDisk-publication', 'DetachDisk-publication',
                              'CreateSnapshot', 'CreateDisk-trial', 'TagResources-snapshot'])
        result = self.publish('published')
        self.assertFalse(self.ecs.lose)
        events = self.ecs.events
        sequence = ['begin', 'stage', 'replay', 'seal', 'unmount-publication', 'DetachDisk-publication',
                    'CreateSnapshot', 'CreateDisk-trial', 'verify', 'unmount-trial', 'DetachDisk-trial',
                    'finish', 'TagResources-snapshot']
        self.assertEqual([s for s in events if s in sequence], sequence)
        self.assertEqual(result['snapshot_id'], 's-c')
        self.assertEqual(result['source_key'], publisher.source_key(task='build', attempt=1, number=4))
        self.assertEqual(result['pending_disk_ids'], ['d-publication', 'd-scratch', 'd-trial'])
        self.assertEqual(result['resources']['trial']['blocks_snapshot_deletion'], 's-c')
        self.assertEqual(result['resources']['snapshot']['chain_bytes'], 1234)
        self.assertEqual(result['resources']['snapshot']['derived_disk_ids'], ['d-trial'])
        self.assertEqual(result['resources']['publication']['allocated_bytes'], 5 * GIB)
        self.assertEqual(result['resources']['publication']['size_gib'], 7)
        self.assertEqual(result['resources']['publication']['state'], 'Available')
        self.assertEqual(result['resources']['publication']['charge_type'], 'PostPaid')
        self.assertTrue(result['resources']['trial']['quoted_cny_per_hour'])
        self.assertTrue(result['resources']['trial']['elapsed_seconds'] >= 3600)
        requests = self.ecs.history('CreateDisk')
        self.assertEqual(len({op['ClientToken'] for op in requests}), 3)
        self.assertTrue(all('InstanceId' not in op and op['DiskCategory'] == 'cloud_essd' for op in requests))
        self.assertEqual(pairs(requests[1])['VolumeUuid'], pairs(requests[2])['VolumeUuid'])
        self.assertNotEqual(pairs(requests[0])['VolumeUuid'], pairs(requests[2])['VolumeUuid'])
        self.assertEqual(requests[2]['SnapshotId'], 's-c')
        self.ecs.events.clear()
        self.publish('published')
        del self.ecs.volumes['d-source']
        restored = publisher.status(self.config, self.ecs, REQUEST)
        self.assertEqual(restored['state'], 'published')
        self.assertFalse(self.ecs.events)

    def test_offline_cli_reentry_checks_managed_identity_before_asking_for_a_source(self):
        self.publish('published')
        self.ecs.events.clear()
        self.ecs.volumes.clear()
        args = SimpleNamespace(command='dev-snapshot-publish', request_id=REQUEST, evidence_root=self.directory,
                               authorization=None, task='build', attempt=1, round=4, instance_id=None, build_record=None)
        with patch('aliyun_ci.sdk.adapters', return_value={'ecs': self.ecs}):
            result, code = dev_publication.execute(self.config, args)
            self.assertEqual((result['snapshot_id'], code), ('s-c', 0))
            args.round = 5
            with self.assertRaisesRegex(ValueError, 'another build'):
                dev_publication.execute(self.config, args)
        self.assertFalse(self.ecs.events)

    def test_snapshot_must_finish_before_a_trial(self):
        call = self.ecs.call
        progressing = True

        def delayed(action, **params):
            nonlocal progressing
            reply = call(action, **params)
            if action == 'DescribeSnapshots' and progressing and 's-c' in json.loads(params['SnapshotIds']):
                reply['Snapshots']['Snapshot'][0].update(Status='progressing', Available=False)
                progressing = False
            return reply

        self.ecs.call = delayed
        with patch.object(publisher.time, 'sleep') as wait:
            self.publish('published')
            wait.assert_called_once()

    def test_fresh_price_check_prevents_expensive_followup_volumes(self):
        action = self.guest

        def guest(operation, **params):
            if operation == 'replay':
                self.ecs.charge = .5
            return action(operation, **params)

        self.guest = guest
        result = self.publish('failed')
        self.assertIn('max_disk_cny_per_hour', result['quote']['gaps'])
        self.assertEqual(result['pending_disk_ids'], ['d-scratch'])

    def test_source_reservation_refusal_stops_before_mutation(self):
        self.guest.fail = 'begin'
        self.publish('failed')
        self.assertEqual(self.ecs.events, ['begin'])

    def test_successful_step_order_is_mandatory_for_all_failure_paths(self):
        previous = self.ecs.rows['s-a']
        for step in ('stage', 'replay', 'seal', 'verify'):
            with self.subTest(step=step):
                self.ecs = Compute(self.config)
                self.ecs.rows['s-a'] = previous
                self.guest = Guest(self.source, self.ecs)
                self.guest.fail = step
                result = self.publish('failed')
                self.assertNotIn('TagResources-snapshot', self.ecs.events)
                self.assertEqual(result['errors'][0]['phase'], step)
                self.assertEqual(self.ecs.events[-1], 'finish')
                for identifier in result['pending_disk_ids']:
                    self.assertEqual(self.ecs.volumes[identifier]['Status'], 'Available')

    def test_failed_capture_reuses_detached_sealed_disk(self):
        self.ecs.reject['CreateSnapshot'] = 'Forbidden.RAM'
        result = self.publish('failed')
        self.assertEqual(result['pending_disk_ids'], ['d-publication', 'd-scratch'])
        self.assertEqual(result['errors'][0]['code'], 'Forbidden.RAM')
        self.assertNotIn('sensitive', json.dumps(result))
        self.ecs.reject.clear()
        self.publish('published')
        self.assertEqual(self.ecs.events.count('seal'), 1)
        self.assertEqual(len(self.ecs.history('CreateDisk')), 3)
        self.assertEqual(self.ecs.history('CreateSnapshot')[0], self.ecs.history('CreateSnapshot')[1])

    def test_failed_trial_then_tag_denied_reenter_the_same_snapshot(self):
        self.ecs.reject['CreateDisk-trial'] = 'QuotaExhausted'
        result = self.publish('failed')
        self.assertEqual(result['snapshot_id'], 's-c')
        self.assertNotIn('Status', tags_of(self.ecs.rows['s-c']))
        self.ecs.reject = {'TagResources-snapshot': 'Forbidden.RAM'}
        self.publish('failed')
        self.assertNotIn('Status', tags_of(self.ecs.rows['s-c']))
        self.ecs.reject.clear()
        self.publish('published')
        self.assertEqual(len(self.ecs.history('CreateSnapshot')), 1)
        self.assertEqual(self.ecs.history('CreateDisk')[-1], self.ecs.history('CreateDisk')[-2])

    def test_unknown_creation_or_publication_never_infers_success(self):
        self.ecs.no_ack.add('CreateDisk-scratch')
        result = self.publish('unknown')
        self.assertEqual(result['intents']['scratch'], self.ecs.history('CreateDisk')[0])
        self.assertNotIn('stage', self.ecs.events)
        self.ecs.no_ack = {'CreateSnapshot'}
        result = self.publish('unknown')
        self.assertIn('snapshot', result['intents'])
        self.assertNotIn('verify', self.ecs.events)
        self.ecs.no_ack = {'TagResources-snapshot'}
        result = self.publish('unknown')
        self.assertEqual(result['snapshot_id'], 's-c')
        self.assertEqual(len(result['pending_disk_ids']), 3)
        self.assertNotIn('Status', tags_of(self.ecs.rows['s-c']))

    def test_wrong_trial_readback_prevents_publication(self):
        self.guest.bad_marker = True
        result = self.publish('failed')
        self.assertIn('d-trial', result['pending_disk_ids'])
        self.assertNotIn('TagResources-snapshot', self.ecs.events)

    def test_no_unmount_receipt_means_no_detach_or_capture(self):
        self.guest.fail = 'unmount'
        result = self.publish('failed')
        self.assertFalse(self.ecs.history('DetachDisk'))
        self.assertFalse(self.ecs.history('CreateSnapshot'))
        self.assertEqual(result['resources']['publication']['state'], 'In_use')

    def test_successor_slot_allows_cleaning_the_original_request_without_publication(self):
        self.guest.fail = 'unmount'
        self.publish('failed')
        self.guest.fail = None
        self.ecs.events.clear()
        self.source['cleanup_only'] = True
        self.publish('superseded')
        self.assertEqual(self.ecs.events[0], 'recover')
        self.assertEqual(self.ecs.events[-1], 'finish')
        self.assertFalse(set(self.ecs.events) & {'begin', 'stage', 'replay', 'seal', 'verify'})
        self.assertFalse(self.ecs.history('CreateSnapshot'))

    def test_expired_request_can_only_release_its_own_temporary_mounts(self):
        self.guest.fail = 'unmount'
        self.publish('failed')
        self.guest.fail = None
        self.ecs.events.clear()
        self.source.update(deadline=timestamp(cloud.utcnow() - timedelta(seconds=1)),
                           cleanup_deadline=timestamp(cloud.utcnow() + timedelta(minutes=1)))
        result = self.publish('expired')
        self.assertTrue(result['work_deadline_expired'])
        self.assertFalse(set(self.ecs.events) & {'begin', 'stage', 'replay', 'seal', 'verify'})
        self.assertEqual(result['resources']['publication']['state'], 'Available')
        self.assertEqual(result['resources']['scratch']['state'], 'Available')
        self.assertEqual(self.ecs.events[-1], 'finish')
        self.assertFalse(self.ecs.history('CreateSnapshot'))
        self.assertEqual(len(self.ecs.history('CreateDisk')), 2)

    def test_unrelated_device_stops_before_reserving_or_attach(self):
        self.ecs.volumes['d-kept'].update(InstanceId='i-source', Status='In_use')
        self.publish('failed')
        self.assertFalse(self.ecs.events)

    def test_changed_record_or_missing_disk_scope_cannot_adopt_partial_work(self):
        self.ecs.reject['CreateSnapshot'] = 'Forbidden.RAM'
        self.publish('failed')
        self.ecs.events.clear()
        self.source['record_sha256'] = self.auth['record_sha256'] = 'b' * 64
        self.publish('failed')
        self.assertFalse(self.ecs.events)
        self.ecs.volumes['d-publication']['DeleteWithInstance'] = True
        self.publish('unknown')
        self.assertFalse(self.ecs.events)

    def test_snapshot_chain_reporting_is_independent_of_initial_publication(self):
        self.ecs.reject['DescribeSnapshotLinks'] = 'Forbidden.RAM'
        result = self.publish('published')
        self.assertIsNone(result['resources']['snapshot']['chain_bytes'])
        self.assertEqual(result['errors'], [dict(phase='snapshot_chain', code='Forbidden.RAM')])

    def test_manual_source_key_is_scoped_to_the_full_path(self):
        self.source['owner'] = dict(kind='manual', instance_id='i-source', disk_id='d-source')
        result = self.publish('published')
        self.assertEqual(result['source_key'], publisher.source_key(instance_id='i-source',
                                                                   build_record=Path('/home/ubuntu/build.json')))
        self.assertNotEqual(result['source_key'], publisher.source_key(instance_id='i-source',
                                                                      build_record='/home/ubuntu/other/build.json'))
