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

"""Discover and retain build-cache snapshots using only the authenticated ECS API."""
from __future__ import annotations

from collections import defaultdict
import hashlib
import json
import re
from uuid import UUID

from .config import positive
from .instance.dev_build import digest
from .lifecycle import UNKNOWN, tag_query, tags_of
from .plan import parse_time
from .ports import APIError

# DescribeSnapshots accepts up to 100 IDs. Its tag filter cannot enumerate
# more than 1,000 matching resources, so page exact tag matches first.
PAGE = 100
IDENTIFIER = re.compile(r'[a-zA-Z0-9_./-]+')


def _label(value):
    if not isinstance(value, str) or not IDENTIFIER.fullmatch(value):
        raise ValueError('invalid build-cache tag identifier')
    # CreateSnapshot and ListTagResources allow up to 128 characters.
    if len(value) > 128 or value.startswith('sha256-'):
        return 'sha256-' + hashlib.sha256(value.encode()).hexdigest()
    return value


def scope_tags(config, request_id=None):
    tags = dict(Project='NovaRocks', Purpose='build-cache', Deployment=_label(config['deployment_id']),
                Repository=_label(config['repository']))
    if request_id is not None:
        tags['RequestId'] = _label(request_id)
    return tags


def _build_tags(compatibility):
    fields = compatibility['fields']
    if compatibility['key'] != digest(fields):
        raise ValueError('invalid build compatibility digest')
    return dict(CompatibilityKey=compatibility['key'], RustVersion=fields['tools']['rust_version'],
                LayoutSha256=digest(fields['layout']))


def _validate_tags(tags):
    for name in ('CompatibilityKey', 'LayoutSha256', 'ManifestSha256', 'GitSha'):
        length = 40 if name == 'GitSha' else 64
        if not re.fullmatch('[0-9a-f]{%d}' % length, tags.get(name, '')):
            raise ValueError('invalid build snapshot tag: ' + name)
    request = tags.get('RequestId', '')
    if (not IDENTIFIER.fullmatch(request) or len(request) > 128
            or not re.fullmatch(r'[0-9]+\.[0-9]+\.[0-9]+(?:-[\w.-]+)?', tags.get('RustVersion', ''))
            or str(UUID(tags.get('VolumeUuid', ''))) != tags['VolumeUuid']):
        raise ValueError('invalid snapshot request, toolchain or volume identity')


def snapshot_tags(config, request_id, record, manifest_sha256, uuid):
    """The publication marker is deliberately absent until the trial disk is verified."""
    tags = dict(scope_tags(config, request_id), **_build_tags(record['compatibility']),
                GitSha=record['source']['sha'], ManifestSha256=manifest_sha256, VolumeUuid=uuid)
    _validate_tags(tags)
    return tags


def _pages(ecs, action, collection, item, **params):
    # Both Describe APIs document TotalCount as invalid under token pagination.
    seen = set()
    while True:
        response = ecs.call(action, **params)
        rows = response[collection][item]
        if not isinstance(rows, list):
            raise ValueError('invalid ECS resource page for ' + action)
        yield from rows
        token = response.get('NextToken')
        if token in ('', None):
            return
        if not isinstance(token, str) or token in seen:
            raise ValueError('invalid or repeated ECS pagination token for ' + action)
        seen.add(token)
        params['NextToken'] = token


def _tags(row):
    tags = tags_of(row)
    if len(tags) != len(row['Tags']['Tag']) or any(not isinstance(v, str) for v in tags.values()):
        raise ValueError('duplicate or invalid snapshot tag')
    return tags


def _query(config, ecs, filters):
    """Only user snapshots of data disks in the caller's verified account and region qualify."""
    region = config['region']
    identifiers = set()
    for entry in _pages(ecs, 'ListTagResources', 'TagResources', 'TagResource',
                        RegionId=region, ResourceType='snapshot', Tag=tag_query(filters)):
        if entry['ResourceType'] != 'snapshot' or not re.fullmatch('s-[a-zA-Z0-9-]+', entry['ResourceId']):
            raise ValueError('unexpected tagged snapshot identity')
        identifiers.add(entry['ResourceId'])
    order = sorted(identifiers)
    for offset in range(0, len(order), PAGE):
        batch = order[offset:offset + PAGE]
        pending = set(batch)
        for row in _pages(ecs, 'DescribeSnapshots', 'Snapshots', 'Snapshot', RegionId=region,
                          SnapshotType='user', SourceDiskType='data', MaxResults=PAGE,
                          SnapshotIds=json.dumps(batch, separators=(',', ':'))):
            tags = _tags(row)
            if (row['SnapshotId'] not in pending or row['RegionId'] != region
                    or row['SourceDiskType'] != 'data' or row['SnapshotType'] != 'user'
                    or any(tags.get(k) != v for k, v in filters.items())):
                raise ValueError('snapshot query returned an unrelated or changed resource')
            pending.remove(row['SnapshotId'])
            _validate_tags(tags)
            yield row, tags
        if pending:
            raise ValueError('incomplete snapshot inventory for tagged resources')


def _find(config, ecs, filters):
    matches = list(_query(config, ecs, filters))
    if len(matches) > 1:
        raise ValueError('ambiguous build snapshot publication request')
    return matches[0][0] if matches else None


def find_request(config, ecs, request_id):
    """Return the unique native row even if creation or publication is still pending."""
    return _find(config, ecs, dict(scope_tags(config), RequestId=_label(request_id)))


def _capacity(row):
    value = str(row['SourceDiskSize'])
    if not re.fullmatch('[1-9][0-9]*', value):
        raise ValueError('invalid source disk capacity')
    return int(value)


def _available(row):
    if (row['Status'] != 'accomplished' or row.get('Available') is not True
            or row['SourceDiskType'] != 'data' or row['SnapshotType'] != 'user'
            or not re.fullmatch('d-[a-zA-Z0-9-]+', row.get('SourceDiskId', ''))
            or row.get('SourceSnapshotId')):
        raise ValueError('build snapshot origin or availability is unconfirmed')
    return _capacity(row)


def verify(row, tags, disk_id, size_gib, *, published=False):
    """Verify the prepared snapshot before trial, then require the marker on readback."""
    _validate_tags(tags)
    actual = _tags(row)
    if (any(actual.get(k) != v for k, v in tags.items())
            or actual.get('Status') != ('published' if published else None)
            or row['SourceDiskId'] != disk_id or _available(row) != size_gib):
        raise ValueError('snapshot differs from its original publication')
    return row


def publish(config, ecs, row, tags, disk_id, size_gib):
    """Only called after verifying and detaching the freshly restored trial disk."""
    expected = scope_tags(config) | {'RequestId': tags['RequestId']}
    if row['RegionId'] != config['region'] or any(tags.get(k) != v for k, v in expected.items()):
        raise ValueError('snapshot does not belong to the deployment')
    verify(row, tags, disk_id, size_gib, published=_tags(row).get('Status') == 'published')
    # The trial may take time. Recheck the original request before touching its tags.
    observed = _find(config, ecs, expected)
    if not observed or observed['SnapshotId'] != row['SnapshotId']:
        raise ValueError('original snapshot request no longer matches the trial')
    if _tags(observed).get('Status') == 'published':
        return verify(observed, tags, disk_id, size_gib, published=True)
    verify(observed, tags, disk_id, size_gib)
    try:
        ecs.call('TagResources', RegionId=config['region'], ResourceType='snapshot',
                 ResourceId=[row['SnapshotId']], Tag=tag_query({'Status': 'published'}))
    except (TimeoutError, ConnectionError, APIError) as error:
        if isinstance(error, APIError) and error.code not in UNKNOWN:
            raise
        # Read back the original request. Never delete or duplicate an uncertain publication.
    observed = _find(config, ecs, expected)
    if not observed or observed['SnapshotId'] != row['SnapshotId'] or _tags(observed).get('Status') != 'published':
        raise APIError('TransportUnknown', 'snapshot publication remains unconfirmed')
    return verify(observed, tags, disk_id, size_gib, published=True)


def _published(config, ecs):
    groups = defaultdict(list)
    requests = set()
    for row, tags in _query(config, ecs, dict(scope_tags(config), Status='published')):
        if tags['RequestId'] in requests:
            raise ValueError('multiple published snapshots for one build request')
        requests.add(tags['RequestId'])
        groups[tags['CompatibilityKey']].append((row, tags))
    return groups


def _ordered(entries):
    if len({(tags['RustVersion'], tags['LayoutSha256']) for _, tags in entries}) != 1:
        raise ValueError('contradictory toolchain or layout tags for one compatibility key')
    return sorted(entries, key=lambda pair: (parse_time(pair[0]['CreationTime']), pair[0]['SnapshotId']))


def enabled(config):
    return config.data.get('work_disk', {}).get('snapshots') is True


def select(config, ecs, compatibility, size_gib, *, expandable=True):
    """Freeze this result in the original task before CreateDisk. Never retry here."""
    if not enabled(config):
        return dict(source='empty', reason='disabled')
    positive(size_gib, 'requested disk size')
    expected = _build_tags(compatibility)
    key = expected['CompatibilityKey']
    matches = _published(config, ecs).get(key)
    if not matches:
        return dict(source='empty', reason='no_match', key=key)
    row, tags = _ordered(matches)[-1]
    if any(tags[k] != v for k, v in expected.items()):
        raise ValueError('snapshot tags contradict the requested compatibility key')
    required = _available(row)
    if size_gib < required or (size_gib > required and not expandable):
        reason = 'insufficient_capacity' if size_gib < required else 'cannot_expand'
        return dict(source='empty', reason=reason, key=key, candidate_id=row['SnapshotId'], required_gib=required)
    return dict(source='snapshot', reason='selected', key=key, snapshot_id=row['SnapshotId'],
                source_disk_id=row['SourceDiskId'], size_gib=required, manifest_sha256=tags['ManifestSha256'],
                layout_sha256=tags['LayoutSha256'], uuid=tags['VolumeUuid'], git_sha=tags['GitSha'],
                request_id=tags['RequestId'], rust_version=tags['RustVersion'])


def derived_disks(config, ecs, snapshot_id):
    rows = list(_pages(ecs, 'DescribeDisks', 'Disks', 'Disk', RegionId=config['region'],
                       SnapshotId=snapshot_id, MaxResults=PAGE))
    if any(d.get('SourceSnapshotId') != snapshot_id or not re.fullmatch('d-[a-zA-Z0-9-]+', d.get('DiskId', ''))
           or d.get('RegionId') != config['region'] for d in rows):
        raise ValueError('unverified snapshot disk relationship')
    return rows


def _failure(error, **details):
    return dict(**details, error=error.code if isinstance(error, APIError) else type(error).__name__)


def cleanup(config, ecs, *, busy=()):
    """History is best effort. An incomplete inventory can never authorize deletion."""
    report = dict(baselines={}, deleted=[], skipped=[], errors=[])
    if not enabled(config):
        return report
    try:
        groups = _published(config, ecs)
    except Exception as error:
        report['errors'].append(_failure(error, phase='discovery'))
        return report
    for key in sorted(groups):
        try:
            entries = _ordered(groups[key])
        except Exception as error:
            report['errors'].append(_failure(error, phase='ordering', key=key))
            continue
        newest = entries[-1][0]
        try:
            _available(newest)
        except Exception as error:
            report['errors'].append(_failure(error, phase='baseline', key=key, snapshot_id=newest['SnapshotId']))
            continue
        report['baselines'][key] = newest['SnapshotId']
        for row, _ in entries[:-1]:
            snapshot = row['SnapshotId']
            try:
                _available(row)
                if snapshot in busy:
                    report['skipped'].append(dict(snapshot_id=snapshot, reason='creating_disk'))
                    continue
                if row.get('Usage') not in ('none', 'disk'):
                    report['skipped'].append(dict(snapshot_id=snapshot, reason='in_use_or_unknown'))
                    continue
                disks = derived_disks(config, ecs, snapshot)
                if disks or row['Usage'] != 'none':
                    report['skipped'].append(dict(snapshot_id=snapshot, reason='disk_in_use',
                                                  disk_ids=sorted(d['DiskId'] for d in disks)))
                    continue
                ecs.call('DeleteSnapshot', RegionId=config['region'], SnapshotId=snapshot, Force=False)
                report['deleted'].append(snapshot)
            except Exception as error:
                report['errors'].append(_failure(error, phase='retire', snapshot_id=snapshot))
    return report
