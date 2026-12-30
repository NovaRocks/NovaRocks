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


"""A deterministic cloud and detached guest exercise the public development commands."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, redirect_stderr
from datetime import datetime, timedelta, timezone
import io
import json
from pathlib import Path
import subprocess
import tarfile
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from aliyun_ci.config import validate_config
from aliyun_ci import dev_cloud as cloud, dev_disk
from aliyun_ci.dev_task import Actions, close_dev, extend_dev, make_request, run_dev, status_dev
from aliyun_ci.dev_timing import first_query
from aliyun_ci.ports import APIError
from aliyun_ci import source_bundle

NOW = datetime(2026, 12, 4, 6, 42, tzinfo=timezone.utc)
OFFICIAL = 'ubuntu_24_04_x64_20G_alibase_20261123.vhd'
VOLUME = '95d53fd1-9aa5-412a-9d91-725dfe16b9bf'


def config():
    value = json.loads((Path(__file__).parents[1] / 'config.dev.example.json').read_text())
    value.pop('work_disk')  # Original numeric templates include their disposable disk.
    value.update(base_image_id=OFFICIAL, template={'id': 'lt-original', 'version': 7, 'mode': 'cold', 'image_id': OFFICIAL})
    value['ssh'] = {'user': 'ubuntu', 'home': '/home/ubuntu'}
    value['launch_overrides'] = {'security_group_id': 'sg-test', 'key_pair_name': 'development-ssh'}
    return validate_config(value)


class Store:
    def __init__(self):
        self.values = {}
        self.lock = threading.Lock()

    def put(self, key, data, *, write_once):
        with self.lock:
            if write_once and key in self.values and self.values[key] != data:
                raise APIError('ImmutableObjectConflict')
            self.values[key] = data

    def list(self, prefix):
        with self.lock:
            return sorted(k for k in self.values if k.startswith(prefix))

    def get(self, key):
        with self.lock:
            try:
                return self.values[key]
            except KeyError:
                raise APIError('NoSuchKey') from None


class ECS:
    def __init__(self, cfg):
        self.cfg = cfg
        self.instances, self.ids, self.calls, self.hidden = {}, {}, [], 0
        self.template_work_disk = {'Category': 'cloud_essd', 'PerformanceLevel': 'PL0', 'Size': 150, 'DeleteWithInstance': True}
        self.work_disks = {}
        self.lose_create, self.lose_without_effect = False, False
        self.launch_image = cfg['template']['image_id']
        self.missing_auto_release = False
        self.no_stock_once = False
        self.lock = threading.Lock()

    def call(self, action, **params):
        with self.lock:
            self.calls.append((action, params))
            if action == 'DescribeLaunchTemplateVersions':
                template = self.cfg['template']
                return {'LaunchTemplateVersionSets': {'LaunchTemplateVersionSet': [{
                    'LaunchTemplateId': template['id'], 'VersionNumber': template['version'],
                    'LaunchTemplateData': {'ImageId': self.launch_image, 'InstanceType': 'ecs.test',
                                           'SystemDisk.Size': 200, 'DataDisks': {'DataDisk': [self.template_work_disk]}}}]}}
            if action == 'DescribeImages':
                return {'Images': {'Image': [{'ImageId': OFFICIAL, 'Architecture': 'x86_64', 'ImageOwnerAlias': 'system',
                                              'ImageFamily': 'acs:ubuntu_24_04_x64'}]}}
            if action == 'DescribeInstances':
                if 'InstanceIds' in params:
                    ids = json.loads(params['InstanceIds'])
                    rows = [self.instances[key] for key in ids if key in self.instances]
                elif self.hidden:
                    self.hidden -= 1
                    rows = []
                else:
                    required = {p['Key']: p['Value'] for p in params['Tag']}
                    rows = [instance for instance in self.instances.values()
                            if all(any(tag['TagKey'] == key and tag['TagValue'] == value
                                       for tag in instance['Tags']['Tag']) for key, value in required.items())]
                return {'TotalCount': len(rows), 'Instances': {'Instance': rows}}
            if action == 'DescribeDisks':
                identifier = params['InstanceId']
                rows = [{'Type': 'system', 'Device': '/dev/xvda', 'Size': 200, 'Category': 'cloud_essd_entry',
                         'DiskId': 'd-system-' + identifier, 'InstanceId': identifier},
                        {**self.work_disks[identifier], 'Type': 'data', 'Device': '/dev/xvdb',
                         'DiskId': 'd-work-' + identifier, 'InstanceId': identifier}]
                return {'TotalCount': len(rows), 'Disks': {'Disk': rows}}
            if action == 'RunInstances':
                if self.no_stock_once:
                    self.no_stock_once = False
                    raise APIError('OperationDenied.NoStock')
                if self.lose_without_effect:
                    raise TimeoutError()
                token = params['ClientToken']
                identifier = self.ids.setdefault(token, 'i-' + str(len(self.ids) + 1))
                self.work_disks[identifier] = dict(params.get('DataDisk', [self.template_work_disk])[0])
                self.instances[identifier] = {'RegionId': self.cfg['region'], 'InstanceId': identifier,
                    'ImageId': self.cfg['template']['image_id'], 'Status': 'Running', 'AutoReleaseTime': params['AutoReleaseTime'],
                    'SecurityGroupIds': {'SecurityGroupId': [params['SecurityGroupId']]}, 'KeyPairName': params['KeyPairName'],
                    'Tags': {'Tag': [{'TagKey': i['Key'], 'TagValue': i['Value']} for i in params['Tag']]}}
                if self.missing_auto_release:
                    self.instances[identifier].pop('AutoReleaseTime')
                if self.lose_create:
                    self.lose_create, self.hidden = False, 1
                    raise TimeoutError()
                return {'InstanceIdSets': {'InstanceIdSet': [identifier]}}
            if action == 'DescribeInstanceRamRole':
                return {'InstanceRamRoleSets': {'InstanceRamRoleSet': [{'InstanceId': json.loads(params['InstanceIds'])[0],
                                                                         'RamRoleName': self.cfg['instance_ram_role']}]}}
            if action == 'ModifyInstanceAutoReleaseTime':
                assert set(params) == {'RegionId', 'InstanceId', 'AutoReleaseTime'}
                assert params['RegionId'] == self.cfg['region'] and params['AutoReleaseTime']
                self.instances[params['InstanceId']]['AutoReleaseTime'] = params['AutoReleaseTime']
                return {'RequestId': 'extension'}
            if action == 'DeleteInstance':
                del self.instances[params['InstanceId']]
                return {}
            raise AssertionError(action)

    def calls_for(self, name):
        return [p for action, p in self.calls if action == name]


QUERY = {'kind': 'verified_step', 'suite': 'iceberg-rest-object-store', 'case': 'object_store_read_write_delete',
         'step': 3, 'query_id': 'original-query', 'row_count': 3, 'columns': ['id', 'value'],
         'column_types': ['integer', 'varchar'], 'rows': [['1', 'alpha'], ['2', 'beta'], ['3', 'gamma']]}


class Guest:
    def __init__(self):
        self.requests, self.states, self.starts = {}, {}, []
        self.disconnect, self.cancel_unknown, self.omit_query, self.fail_sql = False, False, False, False
        self.disconnect_after_q3 = False
        self.import_failed = False
        self.archives = {}

    def factory(self, cfg, ecs, opening, instance, directory, timeline, now, sleep):
        timeline.mark('Tremote')
        return self

    def stage(self, request, archive, source_dir):
        assert request['bundle_sha256'] == json.loads((source_dir / 'source.json').read_text())['bundle_sha256']
        self.requests[request['round_dir']] = request
        self.states.setdefault(request['round_dir'], 'not_started')

    def start(self, request):
        if self.states[request['round_dir']] == 'not_started':
            self.starts.append(request)
            self.states[request['round_dir']] = 'running'

    def event(self, request, **body):
        return {**{k: request[k] for k in ('task', 'attempt', 'round', 'sha')}, **body}

    def end(self, request):
        return self.event(request, kind='end', sql='failed' if self.fail_sql else 'passed', cleanup='passed',
                          writers_exited=True, exit_code=int(self.fail_sql))

    def status(self, request):
        return self.event(request, state=self.states[request['round_dir']], end=self.end(request))

    def cancel(self, request):
        self.states[request['round_dir']] = 'unknown' if self.cancel_unknown else 'terminal'
        return self.status(request)

    @contextmanager
    def observe(self, request):
        def events():
            yield self.event(request, kind='ready'), time.monotonic_ns()
            if self.disconnect:
                self.disconnect = False
                raise ConnectionError('test connection lost')
            if not self.import_failed:
                yield self.event(request, kind='source_ready', tree=request['tree'], members_verified=2), time.monotonic_ns()
                for kind in ('fixture_ready', 'binary_ready'):
                    yield self.event(request, kind=kind), time.monotonic_ns()
            if not self.omit_query:
                yield self.event(request, **QUERY), time.monotonic_ns()
            if self.disconnect_after_q3:
                self.disconnect_after_q3 = False
                raise ConnectionError('test disconnection during later SQL')
            self.states[request['round_dir']] = 'terminal'
            yield self.end(request), time.monotonic_ns()
        yield events()

    def collect(self, request):
        if request['round_dir'] in self.archives:
            return self.archives[request['round_dir']]
        data = io.BytesIO()
        with tarfile.open(fileobj=data, mode='w:gz') as archive:
            files = dict.fromkeys(('platform.json', 'source-verified.json', 'fixture.json', 'events.jsonl',
                                   'workload.log', 'artifacts.json', 'server-build-info.json', 'runner-build-info.json',
                                   'results.jsonl', 'sdk-probe.json', 'image-reuse.json'), b'{}')
            if self.import_failed:
                del files['source-verified.json']
            else:
                files['source-verified.json'] = cloud.encode(dict(sha=request['sha'], tree=request['tree'], members_verified=2))
            files.update({'end.json': cloud.encode(self.end(request)), 'request.json': cloud.encode(request)})
            for name, data_in in files.items():
                member = tarfile.TarInfo(name)
                member.size = len(data_in)
                archive.addfile(member, io.BytesIO(data_in))
        self.archives[request['round_dir']] = data.getvalue()
        return data.getvalue()


class DevTests(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.root = Path(root.name)
        self.source = self.root / 'git'
        self.source.mkdir()
        self.git('init', '--quiet')
        self.git('config', 'user.name', 'Development Test')
        self.git('config', 'user.email', 'development@example.test')
        self.sha = self.commit('first')
        self.cfg, self.store, self.guest = config(), Store(), Guest()
        self.ecs = ECS(self.cfg)
        self.options = {'task': 'feature-a', 'evidence_root': self.root / 'evidence',
                        'guest_factory': self.guest.factory, 'now': lambda: NOW, 'sleep': lambda _: None}
        redirect = redirect_stderr(io.StringIO())
        redirect.__enter__()
        self.addCleanup(redirect.__exit__, None, None, None)

    def git(self, *cmd):
        return subprocess.check_output(['git', '-C', self.source, *cmd], stderr=subprocess.DEVNULL, text=True).strip()

    def commit(self, value):
        (self.source / 'candidate').write_text(value)
        (self.source / '.gitignore').write_text('target/\n')
        self.git('add', '.')
        self.git('commit', '--quiet', '-m', value)
        return self.git('rev-parse', 'HEAD')

    def run_round(self, **kwargs):
        return run_dev(self.cfg, self.ecs, self.store, source=self.source, sha=self.sha,
                       build_preparation=lambda sha, dest: dest, **{**self.options, **kwargs})

    def close(self, **kwargs):
        return close_dev(self.cfg, self.ecs, self.store, **{**self.options, **kwargs})

    def status(self, **kwargs):
        return status_dev(self.cfg, self.ecs, self.store, **{**self.options, **kwargs})

    def retained_fixture(self):
        from .test_dev_disk import Compute
        self.cfg.data['work_disk'] = json.loads((Path(__file__).parents[1] /
            'config.dev.example.json').read_text())['work_disk']
        self.cfg = validate_config(self.cfg.data)
        self.ecs = Compute(self.cfg)

        def mounted(cfg, ecs, opening, *args):
            guest = self.guest.factory(cfg, ecs, opening, *args)
            guest.storage = dict(layout=dict(disk_id='d-retained', uuid=opening['work_disk']['uuid'],
                label='novarocks-dev', size_gib=150, user='ubuntu', uid=1000, gid=1000, home='/home/ubuntu',
                root='/srv/novarocks-dev', bindings={}, format_state='formatted'))
            return guest

        self.options.update(guest_factory=mounted)

    def close_mounted(self):
        proof = dict(self.guest.storage['layout'], unmounted=True, ext4={'needs_recovery': False})
        with patch('aliyun_ci.dev_storage.prepare_guest', return_value={'layout': proof}):
            return self.close()

    def extend(self, target='2026-12-04T10:42:00Z', instance_id='i-1', minutes=143):
        return extend_dev(self.cfg, self.ecs, self.store, task=self.options['task'], instance_id=instance_id,
                          auto_release=target, evidence_root=self.options['evidence_root'],
                          now=lambda: NOW + timedelta(minutes=minutes))

    def interrupt_confirmation(self, **kwargs):
        put = self.store.put

        def interrupt(key, *args, **options):
            if key.endswith('/confirmed.json'):
                raise ConnectionError('lost confirmation')
            put(key, *args, **options)

        with patch.object(self.store, 'put', side_effect=interrupt), self.assertRaisesRegex(ConnectionError, 'lost confirmation'):
            self.extend(**kwargs)

    def test_extend_with_seven_minutes_left_keeps_the_instance_disk_and_original_reserves(self):
        self.retained_fixture()
        self.run_round()
        before = self.status()
        self.assertEqual(before['deadline'], '2026-12-04T09:12:00Z')
        original = dict(self.store.values)
        self.cfg.data['deadline']['upload_reserve_minutes'] = 5
        renewed = self.extend()
        self.assertEqual(renewed['deadline'], '2026-12-04T10:12:00Z')
        self.assertEqual(renewed['auto_release'], '2026-12-04T10:42:00Z')
        self.assertEqual(self.extend()['deadline'], renewed['deadline'])
        self.assertEqual(len(self.ecs.calls_for('ModifyInstanceAutoReleaseTime')), 1)
        after = self.status()
        for key in ('task', 'attempt', 'instance_id', 'disk'):
            self.assertEqual(before[key], after[key])
        for key in ('deadline', 'auto_release'):
            self.assertEqual(after[key], renewed[key])
        self.assertTrue(all(self.store.values[k] == v for k, v in original.items()))
        self.sha = self.commit('second')
        self.assertTrue(self.run_round(now=lambda: NOW + timedelta(minutes=160))['passed'])
        self.assertEqual([req['deadline'] for req in self.guest.starts], [before['deadline'], after['deadline']])
        self.assertEqual(len(self.ecs.calls_for('RunInstances')), 1)
        self.assertEqual(len(self.ecs.calls_for('AttachDisk')), 1)
        self.assertFalse(self.ecs.calls_for('DeleteInstance'))
        self.assertFalse(self.ecs.calls_for('StopInstance'))
        self.assertEqual(self.close_mounted()['disk']['state'], 'retained')

    def test_extensions_preserve_an_inflight_request_across_reconnect_and_archive(self):
        self.guest.disconnect = True
        with self.assertRaises(ConnectionError):
            self.run_round()
        request = self.guest.starts[0].copy()
        self.extend()
        self.assertEqual(self.status()['rounds'][0]['state'], 'running')
        collect = self.guest.collect

        def extend_during_follow(original):
            self.assertEqual(original, request)
            self.extend('2026-12-04T11:42:00Z', minutes=211)
            return collect(original)

        with patch.object(self.guest, 'collect', side_effect=extend_during_follow):
            observed = self.status(follow=True)
        self.assertEqual(observed['deadline'], '2026-12-04T11:12:00Z')
        self.assertTrue(observed['rounds'][0]['passed'])
        self.assertEqual(self.guest.starts, [request])
        self.assertEqual(self.close()['archive'], 'verified')

    def test_unconfirmed_extension_never_advances_the_work_deadline_or_releases_compute(self):
        self.run_round()
        before = self.status()
        call = self.ecs.call

        def refuse(action, **params):
            if action == 'ModifyInstanceAutoReleaseTime':
                raise APIError('Forbidden.RAM')
            return call(action, **params)

        def no_effect(action, **params):
            if action == 'ModifyInstanceAutoReleaseTime':
                return {'RequestId': 'pending'}
            return call(action, **params)

        with patch.object(self.ecs, 'call', side_effect=refuse), self.assertRaisesRegex(APIError, 'Forbidden.RAM'):
            self.extend('2026-12-04T09:44:00Z')
        with patch.object(self.ecs, 'call', side_effect=no_effect), self.assertRaisesRegex(ValueError, 'auto release'):
            self.extend('2026-12-04T09:48:00Z')
        self.assertEqual(self.status()['deadline'], before['deadline'])
        self.assertFalse(self.ecs.calls_for('DeleteInstance'))
        with self.assertRaisesRegex(ValueError, 'pending extension'):
            self.extend('2026-12-04T11:42:00Z')
        # At 09:20 ECS can no longer accept the 09:48 target, and still reports 09:42.
        self.interrupt_confirmation(minutes=158)
        self.assertEqual(self.extend(minutes=159)['state'], 'extended')

    def test_expired_undispatched_request_cannot_start_under_an_extension(self):
        with patch.object(self.guest, 'observe', side_effect=ConnectionError('disconnected before dispatch')):
            with self.assertRaises(ConnectionError):
                self.run_round()
        self.extend(minutes=158)
        self.options['now'] = lambda: NOW + timedelta(minutes=159)
        expired = self.run_round()
        self.assertEqual((expired['state'], expired['passed'], expired['cleanup']), ('not_started', False, 'not_run'))
        self.assertFalse(self.guest.starts)
        self.assertTrue(self.run_round(request_id='next')['passed'])
        self.assertEqual([request['round'] for request in self.guest.starts], [2])
        self.assertEqual(len(self.ecs.calls_for('RunInstances')), 1)
        self.assertEqual(self.close()['compute'], 'released')

    def test_close_during_extension_lookup_prevents_the_cloud_write(self):
        self.run_round()
        opening, _ = cloud.latest(self.cfg, self.store, self.options['task'])
        call = self.ecs.call

        def begin_close(action, **params):
            response = call(action, **params)
            if action == 'DescribeInstances':
                Actions(self.cfg, self.store, opening).reserve_close()
            return response

        with patch.object(self.ecs, 'call', side_effect=begin_close), self.assertRaisesRegex(ValueError, 'closing'):
            self.extend()
        self.assertFalse(self.ecs.calls_for('ModifyInstanceAutoReleaseTime'))
        self.assertEqual(self.close()['compute'], 'released')

    def test_close_allows_only_readback_of_a_previously_applied_extension(self):
        self.guest.disconnect = True
        with self.assertRaises(ConnectionError):
            self.run_round()
        self.interrupt_confirmation()
        with self.assertRaisesRegex(ValueError, 'auto release'):
            self.close()
        self.assertEqual(self.extend()['state'], 'extended')
        with self.assertRaisesRegex(ValueError, 'closing'):
            self.extend('2026-12-04T11:42:00Z')
        self.assertEqual(len(self.ecs.calls_for('ModifyInstanceAutoReleaseTime')), 1)
        self.assertEqual(self.close()['archive'], 'verified')

    def test_extend_recovers_lost_response_and_interrupted_confirmation_without_changing_target(self):
        self.run_round()
        call = self.ecs.call

        def lost_response(action, **params):
            result = call(action, **params)
            if action == 'ModifyInstanceAutoReleaseTime':
                raise TimeoutError()
            return result

        with patch.object(self.ecs, 'call', side_effect=lost_response):
            self.interrupt_confirmation()
        with self.assertRaises(ValueError):
            self.status()
        with self.assertRaises(ValueError):
            self.extend('2026-12-04T11:42:00Z')
        result = self.extend(minutes=185)
        self.assertEqual(self.status()['deadline'], result['deadline'])
        self.assertEqual(len(self.ecs.calls_for('ModifyInstanceAutoReleaseTime')), 1)

    def test_no_extension_on_stale_identity_recycling_or_invalid_time(self):
        self.run_round()
        instance = self.ecs.instances['i-1']
        for kwargs in (dict(instance_id='i-old'), dict(target='2026-12-04T09:41:00Z'),
                       dict(target='2026-12-04T09:52:00Z', minutes=175), dict(target='2026-12-04T10:42:01Z'),
                       dict(target='2030-12-04T10:42:00Z')):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                self.extend(**kwargs)
        for fields in (dict(Status='Stopped'), dict(AutoReleaseTime='2026-12-04T10:42:00Z'),
                       dict(ImageId='m-other'), dict(Tags={}),
                       dict(OperationLocks={'LockReason': [{'LockReason': 'Recycling'}]})):
            with self.subTest(fields=fields), patch.dict(instance, fields), self.assertRaises(ValueError):
                self.extend()
        self.assertFalse(self.ecs.calls_for('ModifyInstanceAutoReleaseTime'))
        self.assertFalse(self.ecs.calls_for('DeleteInstance'))
        self.close()
        with self.assertRaises(ValueError):
            self.extend()

    def test_verified_source_updates_disk_name_even_after_a_failed_test_and_task_switch(self):
        self.retained_fixture()
        self.options['task'] = 'BUILD-02'
        self.guest.fail_sql = True
        self.ecs.lost.add('ModifyDiskAttribute')
        first = self.run_round()
        self.assertFalse(first['passed'])
        self.assertEqual(first['disk_name']['state'], 'confirmed')
        self.assertEqual(self.ecs.disk['DiskName'], 'nr-dev-BUILD-02-' + self.sha[:12])
        self.assertEqual(len(self.ecs.calls_for('ModifyDiskAttribute')), 1)
        self.assertFalse(self.ecs.disk['DeleteWithInstance'])
        original = self.guest.starts[0]
        self.close_mounted()
        self.guest.fail_sql = False
        self.options['task'] = 'TST-V5-check'
        second = self.run_round(data_disk_id='d-retained')
        self.assertTrue(second['passed'])
        self.assertEqual(self.ecs.disk['DiskName'], 'nr-dev-TST-V5-check-' + self.sha[:12])
        self.assertEqual(len(self.ecs.calls_for('CreateDisk')), 1)
        current = self.guest.starts[-1]
        self.assertEqual(original['checkout'], current['checkout'])
        self.assertNotEqual(original['round_dir'], current['round_dir'])
        self.assertNotEqual(original['object_store']['root_prefix'], current['object_store']['root_prefix'])
        self.assertEqual(self.run_round()['disk_name'], second['disk_name'])
        self.assertEqual(len(self.ecs.calls_for('ModifyDiskAttribute')), 2)
        previous, _ = cloud.latest(self.cfg, self.store, 'BUILD-02')
        receipt = dict(sha=original['sha'], tree=original['tree'], members_verified=2)
        stale = dev_disk.name_verified(self.cfg, self.ecs, self.store, previous, original, receipt)
        self.assertEqual(stale['state'], 'unconfirmed')
        self.assertEqual(len(self.ecs.calls_for('ModifyDiskAttribute')), 2)

    def test_late_or_unverified_sources_cannot_rename_the_disk(self):
        self.retained_fixture()
        self.run_round()
        first = self.guest.starts[0]
        opening, _ = cloud.latest(self.cfg, self.store, 'feature-a')
        receipt = dict(sha=first['sha'], tree=first['tree'], members_verified=2)
        self.sha = self.commit('next')
        self.run_round()
        for bad in (receipt, dict(receipt, tree='0' * 40), dict(receipt, members_verified=0)):
            observed = dev_disk.name_verified(self.cfg, self.ecs, self.store, opening, first, bad)
            self.assertEqual(observed['state'], 'unconfirmed')
        name = 'nr-dev-feature-a-' + self.sha[:12]
        self.assertEqual(self.ecs.disk['DiskName'], name)
        self.sha = self.commit('not imported')
        self.guest.import_failed = self.guest.fail_sql = True
        self.assertFalse(self.run_round()['passed'])
        self.assertEqual(self.ecs.disk['DiskName'], name)
        self.assertEqual(len(self.ecs.calls_for('ModifyDiskAttribute')), 2)

    def test_terminal_reconnect_uses_verified_archive_without_restarting_or_replaying(self):
        self.retained_fixture()
        self.guest.disconnect = True
        with self.assertRaises(ConnectionError):
            self.run_round()
        self.assertNotIn('DiskName', self.ecs.disk)
        self.guest.states[self.guest.starts[0]['round_dir']] = 'terminal'
        result = self.status(follow=True)['rounds'][0]
        self.assertEqual(result['disk_name']['observed'], 'nr-dev-feature-a-' + self.sha[:12])
        self.assertEqual(len(self.guest.starts), 1)
        self.assertEqual(len(self.ecs.calls_for('ModifyDiskAttribute')), 1)

    def test_reconnect_can_confirm_a_name_after_a_failed_observation(self):
        self.retained_fixture()
        self.ecs.reject_name = True
        self.guest.disconnect_after_q3 = True
        with self.assertRaises(ConnectionError):
            self.run_round()
        self.assertNotIn('DiskName', self.ecs.disk)
        self.ecs.reject_name = False
        result = self.status(follow=True)['rounds'][0]
        self.assertTrue(result['passed'])
        self.assertEqual(result['disk_name']['state'], 'confirmed')
        self.assertEqual(self.status()['rounds'][0]['disk_name'], result['disk_name'])
        self.assertEqual(self.close_mounted()['rounds'][0]['disk_name'], result['disk_name'])
        self.assertEqual(len(self.ecs.calls_for('ModifyDiskAttribute')), 2)
        self.assertEqual(len(self.guest.starts), 1)

    def test_rename_refusal_keeps_native_result_and_release_evidence(self):
        self.retained_fixture()
        self.ecs.reject_name = True
        result = self.run_round()
        self.assertTrue(result['passed'])
        report = result['disk_name']
        self.assertEqual(report['error'], 'Forbidden.RAM')
        self.assertEqual(report['observed'], '')
        self.assertEqual(report['expected'], 'nr-dev-feature-a-' + self.sha[:12])
        closed = self.close_mounted()
        self.assertEqual(closed['disk']['state'], 'retained')
        self.assertEqual(closed['rounds'][0]['disk_name'], report)

    def test_lost_response_repeats_only_the_original_fixed_template_and_token(self):
        self.ecs.lose_create = True
        result = self.run_round()
        calls = self.ecs.calls_for('RunInstances')
        self.assertEqual(2, len(calls))
        self.assertEqual(calls[0], calls[1])
        self.assertEqual(('lt-original', '7', 1, 'development-ssh', 'sg-test', self.cfg['instance_ram_role']),
                         tuple(calls[0][k] for k in ('LaunchTemplateId','LaunchTemplateVersion','Amount','KeyPairName',
                                                     'SecurityGroupId','RamRoleName')))
        self.assertTrue(result['passed'])
        self.assertGreaterEqual(result['timing']['allocation_to_q3_seconds'], 0)
        self.assertEqual('verified', result['archive'])
        self.assertEqual(self.run_round()['round'], result['round'])
        self.assertEqual(1, len(self.guest.starts))

    def test_two_candidates_share_an_instance_and_incremental_timing_has_no_allocation(self):
        first = self.run_round()
        self.sha = self.commit('second')
        second = self.run_round()
        self.assertEqual([1, 2], [first['round'], second['round']])
        self.assertEqual(first['instance_id'], second['instance_id'])
        self.assertEqual(first['object_store'], second['object_store'])
        self.assertEqual(1, len(self.ecs.calls_for('RunInstances')))
        self.assertEqual('NOT_MEASURED', second['timing']['allocation_to_q3_seconds'])
        self.assertGreaterEqual(second['timing']['request_to_q3_seconds'], 0)
        self.assertEqual([first['sha'], second['sha']], [r['sha'] for r in self.status()['rounds']])
        closed = self.close()
        self.assertEqual('released', closed['compute'])
        self.assertEqual(closed, self.close())
        self.assertEqual(1, len(self.ecs.calls_for('DeleteInstance')))
        self.assertNotEqual(self.run_round()['object_store'], second['object_store'])

    def test_occupied_attempt_is_pinned_after_deployment_template_changes(self):
        a = self.run_round()
        self.cfg.data['template'] = {'id': 'lt-other', 'version': 3, 'image_id': 'm-unknown', 'mode': 'prebaked'}
        self.sha = self.commit('reuse with pinned release')
        b = self.run_round()
        self.assertEqual(a['instance_id'], b['instance_id'])
        self.assertEqual(OFFICIAL, b['image_id'])
        self.assertEqual(1, len(self.ecs.calls_for('RunInstances')))

    def test_task_prefix_and_instance_are_independent(self):
        a, b = self.run_round(), self.run_round(task='feature-b')
        self.close()
        self.assertNotEqual(a['object_store']['root_prefix'], b['object_store']['root_prefix'])
        self.assertIn(b['instance_id'], self.ecs.instances)

    def test_disconnect_replays_original_results_without_reconstructing_q3_time(self):
        self.guest.disconnect = True
        with self.assertRaises(ConnectionError):
            self.run_round()
        row = self.status(follow=True)['rounds'][0]
        self.assertTrue(row['passed'])
        self.assertEqual('NOT_MEASURED', row['timing']['request_to_q3_seconds'])
        self.assertEqual(1, len(self.guest.starts))
        self.assertEqual('verified', self.close()['archive'])

    def test_missing_notification_is_unmeasured_later_failure_retains_valid_q3(self):
        self.guest.omit_query = True
        value = self.run_round()
        self.assertTrue(value['passed'])
        self.assertEqual('NOT_MEASURED', value['timing']['request_to_q3_seconds'])
        self.guest.omit_query, self.guest.fail_sql = False, True
        failed = self.run_round(request_id='retry-on-purpose')
        self.assertFalse(failed['passed'])
        self.assertGreaterEqual(failed['timing']['request_to_q3_seconds'], 0)

    def test_ambiguous_cancel_cannot_switch_checkout_or_release_a_live_writer(self):
        self.guest.disconnect, self.guest.cancel_unknown = True, True
        with self.assertRaises(ConnectionError):
            self.run_round()
        self.sha = self.commit('different')
        with self.assertRaisesRegex(ValueError, 'writer exit'):
            self.run_round()
        self.assertEqual('awaiting_writer_exit', self.close(cancel=True)['state'])
        self.assertFalse(self.ecs.calls_for('DeleteInstance'))
        self.ecs.instances.clear()
        result = self.close(cancel=True)
        self.assertEqual(('released', 'missing', 'unknown'), (result['compute'], result['archive'], result['rounds'][0]['cleanup']))

    def test_ambiguous_creation_and_unpublished_image_cannot_open_a_second_attempt(self):
        self.ecs.lose_without_effect = True
        with self.assertRaisesRegex(APIError, 'CreateOutcomeUnknown'):
            self.run_round()
        self.assertEqual('creation_outcome_unknown', self.close()['state'])
        self.assertEqual(1, cloud.latest(self.cfg, self.store, 'feature-a')[0]['attempt'])
        self.cfg.data['template'] = {'id': 'lt-original', 'version': 8, 'mode': 'prebaked', 'image_id': 'm-g16'}
        self.ecs.launch_image = 'm-g16'
        with self.assertRaisesRegex(ValueError, 'qualified release record'):
            self.run_round(task='other-task')
        self.assertEqual(2, len(self.ecs.calls_for('RunInstances')))

    def test_concurrent_controllers_obtain_one_attempt_and_round(self):
        from aliyun_ci.dev_task import Actions
        barrier = threading.Barrier(2)
        def submit(worker):
            barrier.wait()
            opening = cloud.open_attempt(self.cfg, self.store, 'parallel', False, lambda: NOW, ecs=self.ecs)
            action = Actions(self.cfg, self.store, opening).submit_round({
                'kind':'round','key':'same','explicit_key':False,'sha':self.sha,'tree':'t','test':'rust',
                'rust_filter':None,'observer':worker})
            return opening, action
        with ThreadPoolExecutor(max_workers=2) as pool:
            first, second = pool.map(submit, ('owner-a','owner-b'))
        self.assertEqual(first, second)
        self.assertEqual(1, first[1]['slot'])

    def test_source_reuse_checks_every_blob_and_preserves_original_target(self):
        first = source_bundle.create(self.source, self.root/'one', self.sha)
        dest = self.root/'checkout'
        source_bundle.import_bundle(self.root/'one/source.bundle', first, dest)
        (dest/'target').mkdir()
        (dest/'target/cache').write_text('incremental cache')
        new = self.commit('another')
        second = source_bundle.create(self.source, self.root/'two', new)
        source_bundle.import_bundle(self.root/'two/source.bundle', second, dest, reuse=True)
        self.assertEqual('another', (dest/'candidate').read_text())
        self.assertEqual('incremental cache', (dest/'target/cache').read_text())
        (dest/'candidate').write_text('dirty')
        with self.assertRaisesRegex(ValueError, 'clean'):
            source_bundle.import_bundle(self.root/'one/source.bundle', first, dest, reuse=True)

    def test_ownership_mismatch_never_deletes_an_instance(self):
        row = self.run_round()
        tags = self.ecs.instances[row['instance_id']]['Tags']['Tag']
        next(t for t in tags if t['TagKey'] == 'dev_task')['TagValue'] = 'other'
        with self.assertRaisesRegex(ValueError, 'ownership mismatch'):
            self.close()
        self.assertFalse(self.ecs.calls_for('DeleteInstance'))

    def test_incomplete_or_wrong_typed_query_cannot_set_the_first_query_time(self):
        for changes in ({'step': 2}, {'query_id': ''}, {'column_types': ['bigint','varchar']},
                        {'rows': [[1, 'alpha'], ['2','beta'],['3','gamma']]}, {'columns':['value','id']}):
            with self.subTest(changes=changes):
                self.assertFalse(first_query({**QUERY, **changes}))

    def test_v2_cold_template_without_image_is_pinned_to_verified_official_id(self):
        self.cfg.data['template']['version'] = 2
        self.ecs.launch_image = ''
        result = self.run_round()
        self.assertEqual(OFFICIAL, result['image_id'])
        self.assertEqual(('2', OFFICIAL), tuple(self.ecs.calls_for('RunInstances')[0][k]
                                              for k in ('LaunchTemplateVersion', 'ImageId')))
        self.ecs.launch_image = 'm-other'
        with self.assertRaisesRegex(ValueError, 'image or instance role differs'):
            self.run_round(task='mismatch')

    def test_missing_auto_release_prevents_dispatch(self):
        self.ecs.missing_auto_release = True
        with self.assertRaises(ValueError):
            self.run_round()
        self.assertEqual([], self.guest.starts)
        self.assertEqual(1, len(self.ecs.calls_for('RunInstances')))
        result = self.close()
        self.assertEqual(('released', 'not_run'), (result['compute'], result['archive']))

    def test_live_q3_survives_later_observer_disconnect(self):
        self.guest.disconnect_after_q3 = True
        with self.assertRaises(ConnectionError):
            self.run_round()
        recovered = self.status(follow=True)['rounds'][0]
        self.assertTrue(recovered['passed'])
        self.assertGreaterEqual(recovered['timing']['request_to_q3_seconds'], 0)
        self.assertEqual('NOT_MEASURED', recovered['timing']['request_to_end_seconds'])
        self.close()
        self.assertEqual(recovered['timing'], self.status()['rounds'][0]['timing'])

    def test_concurrent_allocations_preserve_amount_and_one_cloud_identity(self):
        from aliyun_ci.dev_timing import Timeline
        barrier = threading.Barrier(2)
        def allocate(_):
            opening = cloud.open_attempt(self.cfg, self.store, 'parallel-ecs', False, lambda: NOW, ecs=self.ecs)
            timing = Timeline(self.root/'concurrent')
            barrier.wait()
            return cloud.allocate(self.cfg, self.ecs, self.store, opening, timing, lambda: NOW, lambda _: None)
        with ThreadPoolExecutor(max_workers=2) as pool:
            first, second = pool.map(allocate, (0, 1))
        self.assertEqual(first['InstanceId'], second['InstanceId'])
        self.assertEqual(1, len(self.ecs.instances))
        calls = self.ecs.calls_for('RunInstances')
        self.assertTrue(all(c['Amount'] == 1 and c['ClientToken'] == calls[0]['ClientToken'] for c in calls))

    def test_cold_task_pins_selected_capacity_across_rounds_and_recovers_legacy_attempt(self):
        self.run_round(data_disk_size_gib=80)
        self.assertEqual(self.status()['data_disk_size_gib'], 80)
        self.assertEqual(self.guest.starts[0]['storage_layout'], 'system-tools')
        self.assertEqual(self.guest.starts[0]['data_disk_size_gib'], 80)
        self.run_round()
        with self.assertRaisesRegex(ValueError, 'original attempt'):
            self.run_round(data_disk_size_gib=200)
        self.assertEqual([v['DataDisk'][0]['Size'] for v in self.ecs.calls_for('RunInstances')], [80])
        self.close()
        self.run_round(data_disk_size_gib=200)
        self.assertEqual(self.status()['data_disk_size_gib'], 200)
        original = cloud.open_attempt(self.cfg, self.store, 'old-disk', False, lambda: NOW, ecs=self.ecs)
        for key in ('data_disk_size_gib', 'work_disk', 'storage_layout'):
            original.pop(key)
        path = cloud.attempt_root(self.cfg, original) + '/open.json'
        self.store.values[path] = cloud.encode(original)
        recovered = cloud.open_attempt(self.cfg, self.store, 'old-disk', False, lambda: NOW)
        self.assertEqual(recovered, original)
        self.assertNotIn('DataDisk', cloud.launch_parameters(recovered))
        with self.assertRaisesRegex(ValueError, 'original attempt'):
            cloud.open_attempt(self.cfg, self.store, 'old-disk', False, lambda: NOW, data_disk_size_gib=80)

    def test_unspecified_disk_size_reuses_the_concurrent_winning_size(self):
        def first_writer(oss, key, proposed):
            return {**proposed, 'data_disk_size_gib': 80, 'work_disk': {**proposed['work_disk'], 'Size': 80}}

        with patch.object(cloud, 'elect', side_effect=first_writer):
            opening = cloud.open_attempt(self.cfg, self.store, 'size-race', False, lambda: NOW, ecs=self.ecs)
        self.assertEqual(opening['work_disk']['Size'], 80)

    def test_concurrent_different_disk_sizes_cannot_both_open_the_same_attempt(self):
        rendezvous = threading.Barrier(2, timeout=5)
        describe = self.ecs.call

        def arrive(action, **params):
            if action == 'DescribeLaunchTemplateVersions':
                rendezvous.wait()
            return describe(action, **params)

        def claim(size):
            try:
                opening = cloud.open_attempt(self.cfg, self.store, 'size-race', False, lambda: NOW,
                                             ecs=self.ecs, data_disk_size_gib=size)
                return 'owned', opening['data_disk_size_gib']
            except ValueError as error:
                self.assertIn('original attempt', str(error))
                return 'rejected', size

        with patch.object(self.ecs, 'call', side_effect=arrive), ThreadPoolExecutor(2) as workers:
            results = dict(workers.map(claim, [80, 200]))
        self.assertEqual(set(results), {'owned', 'rejected'})
        winner, closed = cloud.latest(self.cfg, self.store, 'size-race')
        self.assertIsNone(closed)
        self.assertEqual(winner['work_disk']['Size'], results['owned'])
        self.assertNotEqual(results['owned'], results['rejected'])
        self.assertFalse(self.ecs.calls_for('RunInstances'))

    def test_public_key_bound_by_contents_without_a_regional_keypair(self):
        from aliyun_ci.dev_config import read_public_key
        identity = self.root / 'workstation'
        subprocess.run(['ssh-keygen', '-q', '-t', 'ed25519', '-N', '', '-C', 'workstation-comment',
                        '-f', str(identity)], check=True)
        path = identity.with_suffix('.pub')
        self.cfg.data['ssh']['public_key_file'] = str(path)
        self.cfg.data['launch_overrides'].pop('key_pair_name')
        opening = cloud.open_attempt(self.cfg, self.store, 'key-test', False, lambda: NOW, ecs=self.ecs)
        key = opening['ssh']['public_key']
        self.assertTrue(key['fingerprint'].startswith('SHA256:'))
        self.assertNotIn('workstation-comment', json.dumps(key))
        self.assertEqual({'algorithm', 'body', 'fingerprint'}, set(key))
        accepted = cloud.validate_launch(self.cfg, self.ecs, self.store, opening)
        self.assertNotIn('KeyPairName', accepted['overrides'])
        with self.assertRaises(ValueError):
            read_public_key(identity)
        path.write_text(path.read_text() * 2)
        with self.assertRaisesRegex(ValueError, 'exactly one'):
            read_public_key(path)

    def test_close_restores_missing_archive_at_its_original_key_before_deleting(self):
        row = self.run_round()
        key = row['evidence']['key']
        original = self.store.values.pop(key)
        self.assertEqual('verified', self.close()['archive'])
        self.assertEqual(original, self.store.get(key))
        self.assertEqual(1, len(self.ecs.calls_for('DeleteInstance')))

    def test_warm_image_requires_the_qualified_release_for_its_fixed_numeric_template(self):
        self.cfg.data['template'].update(mode='prebaked', image_id='m-qualified', version=8)
        self.ecs.launch_image = 'm-qualified'
        prefix = self.cfg['oss']['prefix']
        key = prefix + '/dev-images/m-qualified/qualified.json'
        record = {'schema': 1, 'region': self.cfg['region'], 'base_image_id': OFFICIAL, 'image_id': 'm-qualified',
                  'preparation_sha': self.cfg['preparation_sha'], 'template_id': 'lt-original', 'template_version': 8}
        self.store.values[key] = cloud.encode(record)
        with self.assertRaisesRegex(ValueError, 'archived SQL, SDK'):
            self.run_round()
        self.assertFalse(self.ecs.calls_for('RunInstances'))
        record['qualification'] = {'instance_id': 'i-qualified', 'candidate_sha': self.sha, 'sql': 'passed',
                                   'sdk_probe':'passed', 'cleanup':'passed', 'compute':'released',
                                   'archive': {'key': prefix + '/dev-tasks/development/qualify/evidence.tar.gz',
                                               'sha256':'6' * 64}}
        self.store.values[key] = cloud.encode(record)
        self.assertTrue(self.run_round()['passed'])
        self.assertNotIn('ImageId', self.ecs.calls_for('RunInstances')[0])

    def test_only_the_checkout_follows_the_work_disk(self):
        opening = cloud.open_attempt(self.cfg, self.store, 'feature-a', False, lambda: NOW, ecs=self.ecs)
        action = dict(slot=1, sha=self.sha, tree='b'*40, test='rust', rust_filter=None, bundle_sha256='3'*64)
        original = make_request(opening, action, 'i-original')
        self.assertNotIn('checkout_layout', original)
        retained = dict(opening, disk_owner=1, work_disk=dict(opening['work_disk'], uuid=VOLUME))
        first, second = [make_request(dict(retained, attempt=n), action, f'i-{n}') for n in (1, 2)]
        self.assertEqual((first['volume_uuid'], second['volume_uuid']), (VOLUME, VOLUME))
        self.assertEqual(first['checkout'], second['checkout'])
        self.assertEqual(first['home'] + '/.novarocks-dev/build/checkout', first['checkout'])
        self.assertEqual(original['round_dir'], first['round_dir'])
        self.assertNotEqual(first['round_dir'], second['round_dir'])
        self.assertNotEqual(first['object_store'], second['object_store'])

    def test_qualification_probe_is_registered_before_guest_dispatch_and_bound_to_original_scope(self):
        self.run_round(qualify=True)
        request = self.guest.starts[0]
        uri = request['qualification_probe_uri']
        self.assertTrue(uri.startswith('s3://' + request['object_store']['bucket'] + '/'
                                      + request['object_store']['root_prefix'] + 'qualification/1-'))
        registered = [json.loads(data) for key, data in self.store.values.items() if key.endswith('/request.json')]
        self.assertEqual([uri], [r['qualification_probe_uri'] for r in registered])
        self.assertEqual(request['home'] + '/.novarocks-dev/feature-a/1/checkout', request['checkout'])

    def test_image_builder_freezes_its_distinct_resource_purpose_and_role(self):
        opening = cloud.open_attempt(self.cfg, self.store, 'bake-image', False, lambda: NOW, builder=True)
        self.assertEqual(('image-builder', 'builder', 'dev-task'),
                         (opening['purpose'], opening['tags']['role'], opening['tags']['execution_kind']))
        with self.assertRaisesRegex(ValueError, 'different development or image purpose'):
            cloud.open_attempt(self.cfg, self.store, 'bake-image', False, lambda: NOW)
        with self.assertRaisesRegex(ValueError, 'image builder'):
            self.close(task='bake-image')
        with self.assertRaisesRegex(ValueError, 'image builder'):
            self.status(task='bake-image')
        self.assertFalse(self.ecs.calls)

    def test_capacity_wait_is_charged_to_the_original_request(self):
        self.ecs.no_stock_once = True
        slept = []
        row = self.run_round(sleep=slept.append)
        self.assertTrue(row['passed'])
        self.assertEqual([15], slept)
        first, repeat = self.ecs.calls_for('RunInstances')
        self.assertEqual(first, repeat)
        self.assertIn('Tapi', row['timing']['marks'])

    def test_follow_after_preemption_preserves_original_success_and_released_compute(self):
        original = self.run_round()
        self.ecs.instances.clear()
        status = self.status(follow=True)
        self.assertEqual('released', status['compute'])
        self.assertEqual(original['sha'], status['rounds'][0]['sha'])
        self.assertTrue(status['rounds'][0]['passed'])
