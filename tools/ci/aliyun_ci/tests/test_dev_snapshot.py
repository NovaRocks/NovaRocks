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

"""ECS is the only index for cross-session build-cache discovery."""
from copy import deepcopy
import json
from pathlib import Path
import unittest

from aliyun_ci import dev_snapshot as snapshots
from aliyun_ci.config import validate_config
from aliyun_ci.instance import dev_build as build
from aliyun_ci.lifecycle import tags_of
from aliyun_ci.ports import APIError
from aliyun_ci.sdk import rpc_parameters


VOLUME = '95d53fd1-9aa5-412a-9d91-725dfe16b9bf'


def example():
    return json.loads((Path(__file__).parents[1] / 'config.dev.example.json').read_text())


def compatibility(channel='1.100.1', home='/home/ubuntu', linker='ld'):
    tools = dict(rust_version=channel, rustc='rustc -vV', cargo='cargo -vV',
                 host='x86_64', target='x86_64', native=dict(linker=linker))
    return build.compatibility(build.layout(home), tools,
                               dict(channel=channel, profile={'incremental': True}, command=build.COMMAND), 'aliyun')


def enable_snapshots(data):
    image = dict(image_id=data['template']['image_id'], preparation_sha=data['preparation_sha'],
                 home=data['ssh']['home'], build_tools=compatibility()['fields']['tools'])
    data['work_disk'].update(snapshots=True, snapshot_image=image)


def native(tags):
    return {'Tag': [dict(TagKey=key, TagValue=value) for key, value in tags.items()]}


class ECS:
    def __init__(self, config):
        self.region = config['region']
        self.rows, self.disks, self.calls = {}, {}, []
        self.page_size = 2
        self.failures = {}
        self.lost = False

    def history(self, action):
        return [params for name, params in self.calls if name == action]

    def call(self, action, **params):
        self.calls.append((action, params))
        if params['RegionId'] != self.region:
            raise AssertionError('wrong deployment region')
        error = self.failures.get((action, params.get('NextToken'), params.get('SnapshotId')))
        if error:
            raise APIError(error, 'sensitive message')
        if action == 'ListTagResources':
            matches = [row for row in self.rows.values() if all(
                tags_of(row).get(tag['Key']) == tag['Value'] for tag in params['Tag'])]
            # Multiple tag bindings for the same resource, including at page boundaries.
            items = [dict(ResourceType='snapshot', ResourceId=row['SnapshotId'], **tag)
                     for row in matches for tag in row['Tags']['Tag'][:2]]
            collection, item = 'TagResources', 'TagResource'
        elif action == 'DescribeSnapshots':
            items = [self.rows[i] for i in reversed(json.loads(params['SnapshotIds'])) if i in self.rows]
            collection, item = 'Snapshots', 'Snapshot'
        elif action == 'DescribeDisks':
            items = self.disks.get(params['SnapshotId'], [])
            collection, item = 'Disks', 'Disk'
        elif action == 'TagResources':
            row = self.rows[params['ResourceId'][0]]
            row['Tags']['Tag'].extend(dict(TagKey=t['Key'], TagValue=t['Value']) for t in params['Tag'])
            if self.lost:
                raise TimeoutError()
            return {}
        elif action == 'DeleteSnapshot':
            del self.rows[params['SnapshotId']]
            return {}
        else:
            raise AssertionError(action)
        offset = int(params.get('NextToken', 0))
        end = offset + min(self.page_size, params.get('MaxResults', self.page_size))
        return {collection: {item: deepcopy(items[offset:end])}, 'TotalCount': 0,
                'NextToken': str(end) if end < len(items) else ''}


class SnapshotTest(unittest.TestCase):
    def setUp(self):
        data = example()
        data['template'].update(mode='prebaked', image_id='m-proven')
        enable_snapshots(data)
        self.cfg = validate_config(data)
        self.ecs = ECS(self.cfg)
        self.first = compatibility()
        self.second = compatibility(channel='1.101.0')

    def add(self, name, second, *, key=None, published=True, changes=None, **fields):
        record = dict(compatibility=key or self.first, source={'sha': build.digest(name)[:40]})
        tags = snapshots.snapshot_tags(self.cfg, 'req-' + name, record, 'f' * 64, VOLUME)
        if published:
            tags.update(Status='published')
        tags.update(changes or {})
        identifier = 's-' + name
        row = dict(SnapshotId=identifier, SnapshotType='user', RegionId=self.cfg['region'],
                   CreationTime=f'2026-12-12T00:00:{second:02}Z', SourceDiskId='d-' + name,
                   SourceDiskSize='150', SourceDiskType='data', Usage='none',
                   Status='accomplished', Available=True, Tags=native(tags))
        row.update(fields)
        self.ecs.rows[identifier] = row
        return row

    def select(self, key=None, size=150, **kwargs):
        return snapshots.select(self.cfg, self.ecs, key or self.first, size, **kwargs)

    def test_disabled_never_requires_a_key_or_cloud_read(self):
        cold = example()
        self.assertFalse(cold['work_disk']['snapshots'])
        for data in (cold, {k: v for k, v in cold.items() if k != 'work_disk'},
                     dict(self.cfg.data, work_disk=cold['work_disk'])):
            cfg = validate_config(data)
            self.assertEqual(snapshots.select(cfg, self.ecs, None, 150), dict(source='empty', reason='disabled'))
            self.assertFalse(snapshots.cleanup(cfg, self.ecs)['deleted'])
        self.assertFalse(self.ecs.calls)
        for invalid in (1, 0, None, 'true'):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, 'boolean'):
                validate_config(dict(self.cfg.data, work_disk=dict(cold['work_disk'], snapshots=invalid)))
        cold['work_disk']['snapshots'] = True
        with self.assertRaisesRegex(ValueError, 'prebaked'):
            validate_config(cold)

    def test_long_identifiers_preserve_scope_without_prefix_collisions(self):
        long = 'a' * 129
        cfg = validate_config(dict(self.cfg.data, deployment_id=long, repository='owner/' + long))
        tags = snapshots.scope_tags(cfg, long)
        self.assertEqual(tags, snapshots.scope_tags(cfg, long))
        self.assertTrue(all(0 < len(v) <= 128 for v in tags.values()))
        self.assertNotEqual(tags['Repository'], tags['Deployment'])
        self.assertNotEqual(tags['RequestId'], snapshots.scope_tags(cfg, tags['RequestId'])['RequestId'])
        with self.assertRaises(ValueError):
            snapshots.scope_tags(cfg, 'invalid request')
        with self.assertRaises(ValueError):
            snapshots.find_request(cfg, self.ecs, None)
        self.assertFalse(self.ecs.calls)

    def test_group_by_build_inputs_across_pages_and_source_commits(self):
        self.add('b', 50, key=self.second)
        c = self.add('c', 40)
        self.add('a', 10)
        self.add('trial', 55, published=False)
        for field in ('Repository', 'Deployment', 'Project', 'Purpose'):
            self.add(field, 58, changes={field: 'unrelated'})
        selected = self.select()
        self.assertEqual(selected, dict(source='snapshot', reason='selected', key=self.first['key'],
                                        snapshot_id='s-c', source_disk_id='d-c', size_gib=150,
                                        manifest_sha256='f' * 64,
                                        layout_sha256=build.digest(build.layout('/home/ubuntu')),
                                        uuid=VOLUME, git_sha=tags_of(c)['GitSha'], request_id='req-c',
                                        rust_version='1.100.1'))
        self.assertEqual(self.select(self.second)['snapshot_id'], 's-b')
        for key in (compatibility(home='/home/other'), compatibility(linker='lld'), compatibility('1.99.0')):
            self.assertEqual(self.select(key), dict(source='empty', reason='no_match', key=key['key']))
        self.assertIn('NextToken', self.ecs.history('DescribeSnapshots')[1])
        report = snapshots.cleanup(self.cfg, self.ecs)
        self.assertEqual(report, dict(baselines={self.first['key']: 's-c', self.second['key']: 's-b'},
                                      deleted=['s-a'], skipped=[], errors=[]))
        self.assertEqual([rpc_parameters(q) for q in self.ecs.history('DeleteSnapshot')],
                         [dict(RegionId='cn-beijing', SnapshotId='s-a', Force='false')])

    def test_exact_ties_and_latest_size_do_not_consult_older_or_other_keys(self):
        self.add('a', 25)
        self.add('z', 25, SourceDiskSize='200')
        self.add('b', 45, key=self.second)
        self.assertEqual(self.select(), dict(source='empty', reason='insufficient_capacity', key=self.first['key'],
                                             candidate_id='s-z', required_gib=200))
        self.assertEqual(self.select(size=210, expandable=False)['reason'], 'cannot_expand')
        self.assertEqual(self.select(size=200, expandable=False)['snapshot_id'], 's-z')
        self.assertEqual(self.select(size=210)['size_gib'], 200)
        self.assertEqual(snapshots.cleanup(self.cfg, self.ecs)['deleted'], ['s-a'])

    def test_unpublished_request_and_late_publication_use_creation_order(self):
        a = self.add('a', 5, published=False)
        self.assertIsNone(snapshots.find_request(self.cfg, self.ecs, 'req-other'))
        self.assertEqual(self.select()['reason'], 'no_match')
        self.add('c', 10)
        original = snapshots.find_request(self.cfg, self.ecs, 'req-a')
        tags = tags_of(a)
        self.assertEqual(snapshots.verify(original, tags, 'd-a', 150), a)
        self.ecs.lost = True
        observed = snapshots.publish(self.cfg, self.ecs, original, tags, 'd-a', 150)
        self.assertEqual(tags_of(observed)['Status'], 'published')
        self.assertEqual(snapshots.publish(self.cfg, self.ecs, original, tags, 'd-a', 150), observed)
        self.assertEqual(self.select()['snapshot_id'], 's-c')
        self.assertEqual([rpc_parameters(p) for p in self.ecs.history('TagResources')],
                         [{'RegionId': 'cn-beijing', 'ResourceType': 'snapshot', 'ResourceId.1': 's-a',
                           'Tag.1.Key': 'Status', 'Tag.1.Value': 'published'}])

    def test_uncertain_publication_does_not_duplicate_or_delete(self):
        row = self.add('a', 5, published=False)
        self.ecs.failures['TagResources', None, None] = 'TransportUnknown'
        with self.assertRaisesRegex(APIError, 'TransportUnknown'):
            snapshots.publish(self.cfg, self.ecs, row, tags_of(row), 'd-a', 150)
        self.assertFalse(self.ecs.history('DeleteSnapshot'))
        self.assertEqual(len(self.ecs.history('TagResources')), 1)
        self.assertEqual(self.select()['reason'], 'no_match')
        self.ecs.failures['TagResources', None, None] = 'Forbidden.RAM'
        with self.assertRaisesRegex(APIError, 'Forbidden.RAM'):
            snapshots.publish(self.cfg, self.ecs, row, tags_of(row), 'd-a', 150)

    def test_publication_requires_original_request_disk_scope_and_tags(self):
        row = self.add('a', 5, published=False)
        tags = tags_of(row)
        for altered in (dict(row, RegionId='other'), dict(row, SourceDiskId='d-other'),
                        dict(row, SourceDiskSize='151'), dict(row, Tags=native(dict(tags, ManifestSha256='3' * 64))),
                        dict(row, Available=False), dict(row, Tags=native(dict(tags, Deployment='other')))):
            with self.assertRaises(ValueError):
                snapshots.publish(self.cfg, self.ecs, altered, tags, 'd-a', 150)
        self.assertFalse(self.ecs.history('TagResources'))
        self.add('x', 10, changes={'RequestId': 'req-a'})
        with self.assertRaisesRegex(ValueError, 'ambiguous'):
            snapshots.find_request(self.cfg, self.ecs, 'req-a')
        with self.assertRaisesRegex(ValueError, 'ambiguous'):
            snapshots.publish(self.cfg, self.ecs, row, tags, 'd-a', 150)
        del self.ecs.rows['s-a']
        with self.assertRaisesRegex(ValueError, 'no longer matches'):
            snapshots.publish(self.cfg, self.ecs, row, tags, 'd-a', 150)
        self.assertFalse(self.ecs.history('TagResources'))

    def test_an_unorderable_key_only_blocks_its_own_retirement(self):
        self.add('a', 1)
        self.add('c', 3)
        self.add('b', 2, key=self.second)
        self.add('d', 4, key=self.second, CreationTime='missing')
        self.assertEqual(self.select()['snapshot_id'], 's-c')
        with self.assertRaises(ValueError):
            self.select(self.second)
        report = snapshots.cleanup(self.cfg, self.ecs)
        self.assertEqual(report['baselines'], {self.first['key']: 's-c'})
        self.assertEqual(report['deleted'], ['s-a'])
        self.assertEqual(report['errors'][0]['key'], self.second['key'])
        self.assertEqual(report['errors'][0]['phase'], 'ordering')

    def test_large_inventory_is_batched_by_tagged_ids_and_rechecked(self):
        self.ecs.page_size = 100
        for i in range(1001):
            self.add(f'{i:04}', 1)
        self.assertEqual(self.select()['snapshot_id'], 's-1000')
        calls = self.ecs.history('DescribeSnapshots')
        self.assertEqual(len(calls), 11)
        self.assertTrue(all(len(json.loads(q['SnapshotIds'])) <= 100 for q in calls))
        self.assertTrue(all(q['SourceDiskType'] == 'data' and q['SnapshotType'] == 'user' for q in calls))
        params = rpc_parameters(self.ecs.history('ListTagResources')[0])
        self.assertEqual(params['ResourceType'], 'snapshot')
        self.assertEqual({params[f'Tag.{i}.Key']: params[f'Tag.{i}.Value'] for i in range(1, 6)},
                         dict(snapshots.scope_tags(self.cfg), Status='published'))

    def test_missing_or_contradictory_tags_block_selection_and_deletion(self):
        self.add('a', 5)
        row = self.add('c', 10)
        tags = tags_of(row)
        for name, value in [('CompatibilityKey', ''), ('LayoutSha256', '0' * 64), ('RustVersion', '1.101.0'),
                            ('VolumeUuid', 'broken'), ('ManifestSha256', None), ('RequestId', 'req-a')]:
            with self.subTest(name=name):
                modified = dict(tags)
                if value is None:
                    del modified[name]
                else:
                    modified[name] = value
                row['Tags'] = native(modified)
                with self.assertRaises(ValueError):
                    self.select()
                self.assertTrue(snapshots.cleanup(self.cfg, self.ecs)['errors'])
        row['Tags'] = native(tags)
        row['Tags']['Tag'].append(dict(TagKey='Status', TagValue='published'))
        with self.assertRaisesRegex(ValueError, 'duplicate'):
            self.select()
        with self.assertRaisesRegex(ValueError, 'digest'):
            self.select(dict(self.first, key='1' * 64))
        self.assertFalse(self.ecs.history('DeleteSnapshot'))

    def test_selected_resource_must_be_available_and_owned(self):
        self.add('a', 1)
        for field, value in (('SourceDiskType', 'system'), ('SnapshotType', 'shared'), ('RegionId', 'other'),
                             ('SourceDiskId', ''), ('SourceSnapshotId', 's-copy'), ('SourceDiskSize', 'bogus'),
                             ('Status', 'progressing'), ('Available', False), ('CreationTime', '2026-12-01')):
            with self.subTest(field=field):
                self.add('c', 10, **{field: value})
                with self.assertRaises(ValueError):
                    self.select()
                self.assertTrue(snapshots.cleanup(self.cfg, self.ecs)['errors'])
        self.assertFalse(self.ecs.history('DeleteSnapshot'))

    def test_query_failure_on_later_pages_never_selects_partial_results(self):
        for i in range(3):
            self.add(str(i), i)
        for action in ('ListTagResources', 'DescribeSnapshots'):
            with self.subTest(action=action):
                self.ecs.failures = {(action, '2', None): 'Forbidden.RAM'}
                with self.assertRaisesRegex(APIError, 'Forbidden.RAM'):
                    self.select()
                report = snapshots.cleanup(self.cfg, self.ecs)
                self.assertEqual(report['errors'], [dict(phase='discovery', error='Forbidden.RAM')])
        self.assertFalse(self.ecs.history('DeleteSnapshot'))

    def test_stale_or_incomplete_inventory_stops_before_deletion(self):
        self.add('a', 1)
        self.add('c', 10)
        call = self.ecs.call

        def corrupt(action, **params):
            reply = call(action, **params)
            if action == 'DescribeSnapshots':
                rows = reply['Snapshots']['Snapshot']
                if mode == 'missing':
                    rows.pop()
                elif mode == 'changed':
                    rows[0]['Tags'] = native(dict(tags_of(rows[0]), Deployment='other'))
                else:
                    reply['NextToken'] = '2'
            return reply

        self.ecs.call = corrupt
        for mode in ('missing', 'changed', 'token_loop'):
            with self.subTest(mode=mode):
                with self.assertRaises(ValueError):
                    self.select()
                self.assertTrue(snapshots.cleanup(self.cfg, self.ecs)['errors'])
        self.assertFalse(self.ecs.history('DeleteSnapshot'))

    def test_history_excludes_busy_trials_system_images_and_unknown_usage(self):
        self.add('busy', 1)
        self.add('trial', 2)
        self.add('image', 3, Usage='image')
        self.add('unknown', 4, Usage=None)
        self.add('system', 5, SourceDiskType='system', changes={'Purpose': 'system-image'})
        self.add('stale', 6, Usage='disk')
        self.add('unrelated', 7, changes={'Deployment': 'someone-else'})
        self.add('pending', 8, published=False)
        self.add('idle', 9)
        self.add('current', 10)
        self.ecs.disks['s-trial'] = [
            dict(SourceSnapshotId='s-trial', DiskId='d-' + str(i), RegionId=self.cfg['region'],
                 Status='Available', DeleteWithInstance=False) for i in range(3)]
        report = snapshots.cleanup(self.cfg, self.ecs, busy={'s-busy'})
        self.assertEqual(report['deleted'], ['s-idle'])
        skipped = {skip['snapshot_id']: skip for skip in report['skipped']}
        self.assertEqual(skipped['s-trial']['disk_ids'], ['d-0', 'd-1', 'd-2'])
        self.assertEqual(skipped['s-busy']['reason'], 'creating_disk')
        self.assertEqual(set(skipped), {'s-busy', 's-trial', 's-image', 's-unknown', 's-stale'})
        self.assertFalse(report['errors'])

    def test_incomplete_disk_relations_and_remote_refusals_do_not_force_or_stop_cleanup(self):
        for i in range(6):
            self.add(str(i), i)
        self.ecs.disks['s-0'] = [dict(SourceSnapshotId='s-other', DiskId='d-other', RegionId=self.cfg['region'])]
        self.ecs.failures = {('DescribeDisks', None, 's-1'): 'Forbidden.RAM',
                             ('DeleteSnapshot', None, 's-2'): 'SnapshotCreatedDisk',
                             ('DeleteSnapshot', None, 's-3'): 'Forbidden.RAM'}
        report = snapshots.cleanup(self.cfg, self.ecs)
        self.assertEqual(report['deleted'], ['s-4'])
        self.assertEqual({e['snapshot_id']: e['error'] for e in report['errors']},
                         {'s-0': 'ValueError', 's-1': 'Forbidden.RAM',
                          's-2': 'SnapshotCreatedDisk', 's-3': 'Forbidden.RAM'})
        self.assertNotIn('sensitive', json.dumps(report))
        self.assertEqual([q['SnapshotId'] for q in self.ecs.history('DeleteSnapshot')], ['s-2', 's-3', 's-4'])
        self.assertTrue(all(q['Force'] is False for q in self.ecs.history('DeleteSnapshot')))
