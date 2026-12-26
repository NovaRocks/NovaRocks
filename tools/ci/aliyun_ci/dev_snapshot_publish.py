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

"""Publish a verified build without granting deletion rights to any data disk."""
from __future__ import annotations

from decimal import Decimal
import json
from pathlib import Path
import re
import time
import uuid

from . import dev_cloud as cloud, dev_disk, dev_snapshot as snapshots
from .config import fields, positive
from .instance import dev_registry
from .instance.dev_build import digest, write
from .lifecycle import UNKNOWN, tag_query, tags_of
from .plan import parse_time, timestamp
from .ports import APIError

GIB = 1 << 30
ROLES = ('scratch', 'publication', 'trial')
OWNER = ('SourceKey', 'BuildRecord', 'BuildDisk', 'BuildInstance', 'Payer', 'SnapshotUnitCny')


class PublicationError(ValueError):
    """An operator-facing explanation containing no raw guest or API output."""


def source_key(*, task=None, attempt=None, number=None, instance_id=None, build_record=None):
    if task:
        if instance_id or build_record or not attempt or not number:
            raise PublicationError('a managed source needs an attempt and round')
        return digest(dict(task=task, attempt=attempt, round=number))
    if not instance_id or not build_record or attempt is not None or number is not None:
        raise PublicationError('a manual source needs its instance and build record')
    return digest(dict(instance_id=instance_id, build_record=str(build_record)))


def _key(source):
    owner = source['owner']
    if owner['kind'] == 'managed':
        return source_key(task=owner['task'], attempt=owner['attempt'], number=owner['round'])
    return source_key(instance_id=source['instance_id'], build_record=source['build_record'])


def _token(scope, role):
    return digest(dict(scope=scope, operation=role))


def _uuid(scope, role):
    return str(uuid.uuid5(uuid.NAMESPACE_URL, _token(scope, 'publication' if role == 'trial' else role)))


def _disks(config, ecs, **query):
    return list(snapshots._pages(ecs, 'DescribeDisks', 'Disks', 'Disk',
                                 RegionId=config['region'], MaxResults=100, **query))


def _temporary(config, ecs, scope):
    result = {}
    spec = config['work_disk']
    for row in _disks(config, ecs, Tag=tag_query(scope)):
        tags = tags_of(row)
        role = tags.get('DiskUse')
        if (role not in ROLES or role in result or len(tags) != len(row['Tags']['Tag'])
                or any(tags.get(k) != v for k, v in scope.items())
                or not re.fullmatch('d-[A-Za-z0-9-]+', row['DiskId']) or row['DiskId'] == tags['BuildDisk']
                or row['RegionId'] != config['region'] or row['ZoneId'] != spec['zone_id']
                or row['Type'] != 'data' or row['DiskChargeType'] != 'PostPaid'
                or row['Category'] != spec['category'] or row['PerformanceLevel'] != spec['performance_level']
                or row['DeleteWithInstance'] is not False or row.get('MultiAttach') not in (None, 'Disabled')
                or row.get('SourceDiskId') or row.get('ImageId') or str(row['Size']) != tags['SizeGiB']
                or bool(row.get('SourceSnapshotId')) != (role == 'trial')
                or tags['VolumeUuid'] != _uuid(scope, role)
                or row.get('InstanceId') not in (None, '', tags['BuildInstance'])):
            raise PublicationError('ambiguous or unrelated temporary publication disk')
        result[role] = row
    if len({d['DiskId'] for d in result.values()}) != len(result):
        raise PublicationError('temporary disk purposes must be disjoint')
    return result


def _owner(rows):
    if not rows:
        return {}
    owners = [{k: tags[k] for k in OWNER} for tags in map(tags_of, rows)]
    if (any(o != owners[0] for o in owners)
            or any(not re.fullmatch('[0-9a-f]{64}', owners[0][k]) for k in ('BuildRecord', 'SourceKey'))):
        raise PublicationError('request identifies conflicting build sources')
    return owners[0]


def _elapsed(row):
    return (cloud.utcnow() - parse_time(row['CreationTime'])).total_seconds()


def _disk_info(row):
    tags = tags_of(row)
    return dict(disk_id=row['DiskId'], size_gib=row['Size'], instance_id=row.get('InstanceId') or None,
                state=row['Status'], delete_with_instance=row['DeleteWithInstance'],
                source_snapshot_id=row.get('SourceSnapshotId') or None, created_at=row['CreationTime'],
                released_at=None, charge_type=row['DiskChargeType'], elapsed_seconds=_elapsed(row),
                allocated_bytes=int(tags['AllocatedBytes']) if 'AllocatedBytes' in tags else None,
                logical_bytes=int(tags['LogicalBytes']) if 'LogicalBytes' in tags else None,
                quoted_cny_per_hour=tags.get('HourlyCny'), payer=tags.get('Payer'),
                price_source='ECS DescribePrice' if 'HourlyCny' in tags else None)


def _error(phase, exc):
    result = dict(phase=phase, code=exc.code if isinstance(exc, APIError) else type(exc).__name__)
    if isinstance(exc, PublicationError):
        result['reason'] = str(exc)
    return result


def _chain_bytes(config, ecs, disk_id):
    response = ecs.call('DescribeSnapshotLinks', RegionId=config['region'], DiskIds=json.dumps([disk_id]))
    rows = response['SnapshotLinks']['SnapshotLink']
    if not rows and not int(response['TotalCount']):
        return None
    if (len(rows) != 1 or int(response['TotalCount']) != 1 or rows[0]['SourceDiskId'] != disk_id
            or rows[0]['RegionId'] != config['region']):
        raise PublicationError('uncertain snapshot chain ownership')
    return rows[0]['TotalSize']


def status(config, ecs, request_id):
    """Read current ECS facts, even after the source machine has gone away."""
    scope = snapshots.scope_tags(config, request_id)
    report = dict(request_id=request_id, state='unknown', snapshot_id=None, resources={}, errors=[],
                  pending_disk_ids=[], source_key=None, record_sha256=None)
    try:
        disks = _temporary(config, ecs, scope)
        resources = report['resources']
        resources.update({role: _disk_info(row) for role, row in disks.items()})
        report['pending_disk_ids'] = sorted(row['DiskId'] for row in disks.values())
        row = snapshots.find_request(config, ecs, request_id)
        owner = _owner([*disks.values(), *([row] if row else [])])
        if not owner:
            report.update(state='absent')
            return report
        report.update(source_key=owner['SourceKey'], record_sha256=owner['BuildRecord'], payer=owner['Payer'],
                      source_disk_id=owner['BuildDisk'], source_instance_id=owner['BuildInstance'])
        source = _disks(config, ecs, DiskIds=json.dumps([owner['BuildDisk']]))
        if source:
            if len(source) != 1 or source[0]['DiskId'] != owner['BuildDisk']:
                raise PublicationError('uncertain original work disk ownership')
            resources['source'] = _disk_info(source[0])
        if not row:
            report.update(state='pending')
            return report
        tags = tags_of(row)
        snapshot_id, disk_id = row['SnapshotId'], row['SourceDiskId']
        report.update(snapshot_id=snapshot_id)
        publication = disks.get('publication')
        if (disk_id == owner['BuildDisk'] or tags['VolumeUuid'] != _uuid(scope, 'publication')
                or tags.get('Status') not in (None, 'published')
                or (publication and (publication['DiskId'] != disk_id
                    or publication['Size'] != int(row['SourceDiskSize'])
                    or tags_of(publication).get('ManifestSha256') != tags['ManifestSha256']))
                or ('trial' in disks and disks['trial']['SourceSnapshotId'] != snapshot_id)):
            raise PublicationError('snapshot and publication disk identities differ')
        info = dict(snapshot_id=snapshot_id, source_disk_id=disk_id, size_gib=int(row['SourceDiskSize']),
                    state=row['Status'], available=row.get('Available'), created_at=row['CreationTime'],
                    elapsed_seconds=_elapsed(row), released_at=None, manifest_sha256=tags['ManifestSha256'],
                    allocated_bytes=int(tags['AllocatedBytes']), logical_bytes=int(tags['LogicalBytes']),
                    payer=tags['Payer'], quoted_cny_per_gib_month=tags['SnapshotUnitCny'], chain_bytes=None)
        resources['snapshot'] = info
        if 'trial' in resources:
            resources['trial']['blocks_snapshot_deletion'] = snapshot_id
        try:
            info['derived_disk_ids'] = sorted(d['DiskId'] for d in snapshots.derived_disks(config, ecs, snapshot_id))
        except Exception as exc:
            report['errors'].append(_error('derived_disks', exc))
        if tags.get('Status') == 'published':
            snapshots.verify(row, tags, disk_id, info['size_gib'], published=True)
            report.update(state='published')
        else:
            report.update(state='pending')
        try:
            info['chain_bytes'] = _chain_bytes(config, ecs, disk_id)
        except Exception as exc:
            report['errors'].append(_error('snapshot_chain', exc))
    except Exception as exc:
        report['errors'].append(_error('inventory', exc))
    return report


def _money(value):
    if type(value) not in (float, int):
        raise PublicationError('expected a numeric CNY rate')
    number = Decimal(str(value))
    if not number.is_finite() or number <= 0:
        raise PublicationError('expected a positive finite CNY rate')
    return number


def _authorize(auth, source, request_id):
    fields(auth, ('request_id', 'record_sha256', 'payer', 'max_total_gib', 'max_disk_cny_per_hour',
                  'snapshot_cny_per_gib_month', 'snapshot_price_source', 'max_snapshot_cny_per_month',
                  'regional_essd_quota_gib', 'quota_source'), 'publication authorization')
    if (auth['request_id'] != request_id or auth['record_sha256'] != source['record_sha256']
            or not re.fullmatch('[0-9a-f]{64}', auth['record_sha256'])
            or not re.fullmatch(r'[A-Za-z0-9_.-]{1,128}', auth['payer'])
            or any(not isinstance(auth[k], str) or not auth[k].strip()
                   for k in ('quota_source', 'snapshot_price_source'))):
        raise PublicationError('authorization must name this request, source, payer and price and quota evidence')
    for key in ('regional_essd_quota_gib', 'max_total_gib'):
        positive(auth[key], key)
    for key in ('max_disk_cny_per_hour', 'snapshot_cny_per_gib_month', 'max_snapshot_cny_per_month'):
        _money(auth[key])


def _quote(config, ecs, required, existing, auth):
    region, spec = config['region'], config['work_disk']
    zone, category = spec['zone_id'], spec['category']
    stock = ecs.call('DescribeAvailableResource', RegionId=region, ZoneId=zone, ResourceType='disk',
                     DestinationResource='DataDisk', DataDiskCategory=category)
    matches = [s for z in stock['AvailableZones']['AvailableZone']
               if z['ZoneId'] == zone and z['RegionId'] == region and z['Status'] == 'Available'
               for r in z['AvailableResources']['AvailableResource'] if r['Type'] == 'DataDisk'
               for s in r['SupportedResources']['SupportedResource'] if s['Value'] == category]
    if len(matches) != 1 or matches[0]['Status'] != 'Available' or matches[0]['Unit'] != 'GiB':
        raise PublicationError('data disks unavailable in the publication zone')
    support = matches[0]
    # The Quota Center limit is explicit. Re-measure all regional postpaid usage,
    # including previously retained disks, before each additional allocation.
    current = _disks(config, ecs, DiskType='data', Category=category, DiskChargeType='PostPaid')
    sizes = {d['DiskId']: d['Size'] for d in current}
    if (len(sizes) != len(current) or any(sizes.get(d['DiskId']) != d['Size'] for d in existing.values())
            or any(d['RegionId'] != region or d['Type'] != 'data' or d['Category'] != category
                   or d['DiskChargeType'] != 'PostPaid' for d in current)):
        raise PublicationError('incomplete regional volume inventory')
    rates, plan, gaps = {}, {}, {}
    for role in ROLES:
        value = required['scratch' if role == 'scratch' else 'publication']
        positive(value, 'required bytes')
        minimum = max((value + GIB - 1) // GIB, support['Min'])
        size = existing[role]['Size'] if role in existing else minimum
        if role == 'trial':
            size = plan['publication']['size_gib']
        if size < minimum or size > support['Max'] or (role in existing and size != existing[role]['Size']):
            gaps[role] = dict(requested_gib=size, minimum_gib=minimum, maximum_gib=support['Max'])
        plan[role] = dict(size_gib=size, required_bytes=value)
        if not gaps and size not in rates:
            price = ecs.call('DescribePrice', RegionId=region, ZoneId=zone, ResourceType='disk', PriceUnit='Hour',
                             DataDisk=[dict(Category=category, PerformanceLevel=spec['performance_level'],
                                            Size=size)])['PriceInfo']['Price']
            if price['Currency'] != 'CNY':
                raise PublicationError('disk price must be in CNY')
            rates[size] = _money(price['TradePrice'])
        if not gaps:
            plan[role]['quoted_cny_per_hour'] = str(rates[size])
    total = sum(d['size_gib'] for d in plan.values())
    additional = sum(d['size_gib'] for r, d in plan.items() if r not in existing)
    quote = dict(disks=plan, region=region, zone_id=zone, stock=support['Status'], regional_disks=len(sizes),
                 regional_gib=sum(sizes.values()), additional_gib=additional, total_gib=total, gaps=gaps,
                 disk_price_source='ECS DescribePrice', quoted_at=timestamp(cloud.utcnow()))
    if gaps:
        return quote
    hourly = sum(Decimal(d['quoted_cny_per_hour']) for d in plan.values())
    quote.update(disk_cny_per_hour=str(hourly))
    if auth is not None:
        monthly = plan['publication']['size_gib'] * _money(auth['snapshot_cny_per_gib_month'])
        quote.update(snapshot_full_cny_per_month=str(monthly))
        for limit, needed in (('max_total_gib', total), ('regional_essd_quota_gib', quote['regional_gib'] + additional),
                              ('max_disk_cny_per_hour', hourly), ('max_snapshot_cny_per_month', monthly)):
            if needed > Decimal(str(auth[limit])):
                gaps[limit] = dict(required=str(needed), authorized=str(auth[limit]))
    return quote


class Publication:
    def __init__(self, config, ecs, request_id, source, guest, auth, directory):
        self.config, self.ecs, self.request_id = config, ecs, request_id
        self.source, self.guest, self.auth = source, guest, auth
        self.directory = Path(directory)
        self.scope = snapshots.scope_tags(config, request_id)
        self.instance, self.region = source['instance_id'], config['region']
        self.deadline = parse_time(source['deadline'])
        self.cleanup_deadline = parse_time(source.get('cleanup_deadline', source['deadline']))
        self.owner = dict(SourceKey=_key(source), BuildRecord=source['record_sha256'],
                          BuildDisk=source['source_disk']['DiskId'], BuildInstance=self.instance)
        self.disks = {}
        self.held = False
        self.phase = 'inventory'
        self.result = dict(request_id=request_id, errors=[], steps={}, intents={}, acknowledged={})

    def event(self, phase, **details):
        self.phase = phase
        event = dict(phase=phase, time=timestamp(cloud.utcnow()), request_id=self.request_id, **details)
        with (self.directory / 'publication.jsonl').open('a') as log:
            log.write(json.dumps(event, sort_keys=True) + '\n')

    def observe(self):
        disks = _temporary(self.config, self.ecs, self.scope)
        if any(role not in disks or disks[role]['DiskId'] != old['DiskId'] for role, old in self.disks.items()):
            raise PublicationError('previously observed publication disk changed or disappeared')
        owner = _owner(list(disks.values()))
        if disks and any(owner[k] != v for k, v in self.owner.items()):
            raise PublicationError('temporary disks belong to a different build request')
        self.disks = disks
        return disks

    def check_attached(self):
        rows = _disks(self.config, self.ecs, InstanceId=self.instance)
        original = self.source['source_disk']
        source = [d for d in rows if d['DiskId'] == original['DiskId']]
        expected = {original['DiskId']} | {d['DiskId'] for d in self.disks.values() if d['Status'] == 'In_use'}
        if (len(source) != 1 or any(source[0].get(k) != v for k, v in original.items())
                or len([d for d in rows if d['Type'] == 'system']) != 1
                or len(rows) != len(expected) + 1 or {d['DiskId'] for d in rows if d['Type'] == 'data'} != expected
                or any(d['InstanceId'] != self.instance or d['Status'] != 'In_use' for d in rows)):
            raise PublicationError('source disk changed or there are unidentified attached devices')
        self.source_info = _disk_info(source[0])

    def call(self, operation, **args):
        self.event(operation, role=args.get('role'))
        value = self.guest(operation, **args)
        self.result['steps'][operation if operation != 'unmount' else operation + '-' + args['role']] = value
        self.event(operation, completed=True)
        return value

    def admit(self, required):
        self.event('quote')
        quote = _quote(self.config, self.ecs, required, self.observe(), self.auth)
        self.result['quote'] = quote
        self.event('quote', **quote)
        if quote['gaps']:
            raise PublicationError('insufficient space, regional quota or authorization for this publication')
        return quote['disks']

    def pause(self, *, cleanup=False):
        limit = self.cleanup_deadline if cleanup else self.deadline
        remaining = (limit - cloud.utcnow()).total_seconds()
        if remaining <= 0:
            raise TimeoutError('publication outcome is unconfirmed at the original deadline')
        time.sleep(min(2, remaining))

    def send(self, action, role, **params):
        if cloud.utcnow() >= (self.cleanup_deadline if action == 'DetachDisk' else self.deadline):
            raise TimeoutError('publication work deadline expired')
        self.event(action, role=role, parameters=params)
        try:
            reply = self.ecs.call(action, **params)
        except (ConnectionError, TimeoutError, APIError) as exc:
            if isinstance(exc, APIError) and exc.code not in UNKNOWN:
                raise
            # Reconcile by request, disk and source. Never issue a second mutation here.
            self.event(action, role=role, unconfirmed=True)
            return None
        if action in ('CreateDisk', 'CreateSnapshot'):
            identifier = reply['DiskId' if action == 'CreateDisk' else 'SnapshotId']
            self.result['acknowledged'][role] = identifier
            self.event(action, role=role, acknowledged=identifier)
        return reply

    def wait_disk(self, role, desired, expected_id=None, *, previous=None, cleanup=False):
        while True:
            row = self.observe().get(role)
            if not row:
                raise APIError('TransportUnknown', 'publication disk is not yet visible')
            if expected_id and row['DiskId'] != expected_id:
                raise PublicationError('unexpected CreateDisk response identity')
            if (desired == 'Available' and dev_disk.available(row)) or (
                    desired == 'In_use' and row['Status'] == desired and row.get('InstanceId') == self.instance):
                info = _disk_info(row)
                self.event('disk_observed', role=role, disk=info)
                return row
            if row['Status'] not in ('Creating', 'Attaching', 'Detaching', previous):
                raise APIError('TransportUnknown', 'disk transition is unconfirmed')
            self.pause(cleanup=cleanup)

    def volume(self, role):
        row = self.disks[role]
        volume = {k: row[k] for k in ('DiskId', 'Size', 'InstanceId', 'Type', 'DeleteWithInstance')}
        return dict(volume, uuid=_uuid(self.scope, role), SourceSnapshotId=row.get('SourceSnapshotId') or None)

    def attach(self, role, required, snapshot_id=None):
        plan = self.admit(required)[role]
        self.check_attached()
        row = self.disks.get(role)
        if not row:
            spec = self.config['work_disk']
            tags = dict(self.scope, **self.owner, DiskUse=role, SizeGiB=str(plan['size_gib']),
                        VolumeUuid=_uuid(self.scope, role), HourlyCny=plan['quoted_cny_per_hour'])
            request = dict(RegionId=self.region, ZoneId=spec['zone_id'], Size=plan['size_gib'],
                           DiskCategory=spec['category'], PerformanceLevel=spec['performance_level'],
                           ClientToken=_token(self.scope, role), Tag=tag_query(tags))
            if snapshot_id:
                request['SnapshotId'] = snapshot_id
            self.result['intents'][role] = request
            reply = self.send('CreateDisk', role, **request)
            row = self.wait_disk(role, 'Available', reply['DiskId'] if reply is not None else None)
        if row['Size'] != plan['size_gib'] or (row.get('SourceSnapshotId') or None) != snapshot_id:
            raise PublicationError('temporary disk does not match the requested size or origin')
        if row['Status'] in ('Creating', 'Detaching'):
            row = self.wait_disk(role, 'Available')
        reply = None
        if dev_disk.available(row):
            reply = self.send('AttachDisk', role, InstanceId=self.instance,
                              DiskId=row['DiskId'], DeleteWithInstance=False)
        self.wait_disk(role, 'In_use', previous='Available' if reply is not None else None)
        self.check_attached()
        return self.volume(role)

    def detach(self, role):
        row = self.observe().get(role)
        if not row or dev_disk.available(row):
            return
        if row['Status'] in ('Detaching', 'Creating'):
            self.wait_disk(role, 'Available', cleanup=True)
            return
        row = self.wait_disk(role, 'In_use', cleanup=True)
        receipt = self.call('unmount', role=role, disk=self.volume(role))
        if receipt.get('unmounted') is not True or receipt.get('disk_id') != row['DiskId']:
            raise PublicationError('publication volume unmount is unconfirmed')
        reply = self.send('DetachDisk', role, InstanceId=self.instance,
                          DiskId=row['DiskId'], DeleteWithInstance=False)
        self.wait_disk(role, 'Available', cleanup=True, previous='In_use' if reply is not None else None)

    def mark(self, role, **tags):
        row = self.disks[role]
        if not dev_disk.available(row):
            raise PublicationError('cannot mark a temporary disk before confirmed detachment')
        tags = {k: str(v) for k, v in tags.items()}
        self.send('TagResources', role, RegionId=self.region, ResourceType='disk',
                  ResourceId=[row['DiskId']], Tag=tag_query(tags))
        observed = tags_of(self.observe()[role])
        if any(observed.get(k) != v for k, v in tags.items()):
            raise APIError('TransportUnknown', 'temporary volume evidence is not yet confirmed')

    def marker(self, result, manifest):
        marker = dict(schema=1, manifest_sha256=manifest, key=self.record['compatibility']['key'],
                      request_id=self.request_id, disk_id=self.disks['publication']['DiskId'])
        if any(result.get(k) != v for k, v in marker.items()):
            raise PublicationError('guest verified another publication marker')

    def prepare(self, required):
        scratch = self.attach('scratch', required)
        self.call('stage', volumes={'scratch': scratch})
        replay = self.call('replay', volumes={'scratch': scratch})
        required['publication'] = replay['publication_required_bytes']
        publication = self.attach('publication', required)
        sealed = self.call('seal', volumes=dict(scratch=scratch, publication=publication))
        self.marker(sealed, replay['manifest_sha256'])
        self.detach('publication')
        self.detach('scratch')
        self.mark('scratch', LogicalBytes=replay['logical_bytes'], AllocatedBytes=replay['allocated_bytes'])
        self.mark('publication', ManifestSha256=sealed['manifest_sha256'],
                  LogicalBytes=sealed['logical_bytes'], AllocatedBytes=sealed['allocated_bytes'])

    def capture(self, required):
        self.admit(required)
        publication = self.disks['publication']
        if not dev_disk.available(publication):
            raise PublicationError('publication disk must be detached before capture')
        disk_tags = tags_of(publication)
        tags = snapshots.snapshot_tags(self.config, self.request_id, self.record, disk_tags['ManifestSha256'],
                                        disk_tags['VolumeUuid'])
        tags.update(self.owner, LogicalBytes=disk_tags['LogicalBytes'], AllocatedBytes=disk_tags['AllocatedBytes'])
        row = snapshots.find_request(self.config, self.ecs, self.request_id)
        identifier = None
        if not row:
            if 'trial' in self.disks:
                raise PublicationError('trial disk remains without the original snapshot')
            params = dict(DiskId=publication['DiskId'],
                          ClientToken=_token(self.scope, 'snapshot'), Tag=tag_query(tags))
            self.result['intents']['snapshot'] = params
            reply = self.send('CreateSnapshot', 'snapshot', **params)
            identifier = reply['SnapshotId'] if reply is not None else None
            row = snapshots.find_request(self.config, self.ecs, self.request_id)
        while True:
            if not row:
                raise APIError('TransportUnknown', 'snapshot creation remains unconfirmed')
            if (identifier and row['SnapshotId'] != identifier) or row['SourceDiskId'] != publication['DiskId']:
                raise PublicationError('snapshot creation returned a different capture')
            identifier = row['SnapshotId']
            if row['Status'] not in ('progressing', 'accomplished'):
                raise PublicationError('snapshot creation failed')
            if row['Status'] == 'accomplished' and row.get('Available') is True:
                break
            self.pause()
            row = snapshots.find_request(self.config, self.ecs, self.request_id)
        snapshots.verify(row, tags, publication['DiskId'], publication['Size'])
        self.event('captured', snapshot_id=identifier, source_disk_id=publication['DiskId'])
        return row, tags

    def finish(self):
        if self.call('finish').get('released') is not True:
            raise PublicationError('source workspace release is unconfirmed')
        self.held = False

    def run(self):
        config, ecs, request = self.config, self.ecs, self.request_id
        if self.source['request_id'] != request:
            raise PublicationError('source reservation belongs to a different request')
        state = status(config, ecs, request)
        if state['state'] == 'unknown':
            raise APIError('TransportUnknown', 'incomplete request inventory')
        if state['state'] != 'absent':
            if (state['source_key'] != self.owner['SourceKey'] or state['record_sha256'] != self.owner['BuildRecord']
                    or state['source_disk_id'] != self.owner['BuildDisk']
                    or state['source_instance_id'] != self.instance):
                raise PublicationError('request belongs to another build')
            if state['state'] == 'published':
                return 'published'
        if self.auth is not None:
            _authorize(self.auth, self.source, request)
            self.owner.update(Payer=self.auth['payer'], SnapshotUnitCny=str(self.auth['snapshot_cny_per_gib_month']))
            self.result['authorization'] = self.auth
        self.observe()
        if self.source.get('cleanup_only') or cloud.utcnow() >= self.deadline:
            if cloud.utcnow() >= self.cleanup_deadline:
                raise TimeoutError('the publication cleanup window has expired')
            if self.disks and self.auth is None:
                raise PublicationError('recover the original publication authorization for disk cleanup')
            # An expired attempt can only unmount and detach its original temporary
            # volumes. The guest checks the exact source even after reconnect.
            if self.source.get('cleanup_only'):
                if self.call('recover').get('cleanup_only') is not True:
                    raise PublicationError('original publication reservation is unconfirmed')
                self.held = True
                return 'superseded'
            self.result['work_deadline_expired'] = True
            self.held = True
            return 'expired'
        self.check_attached()
        self.record = self.call('begin')
        self.held = True
        if (self.record['record_sha256'] != self.source['record_sha256']
                or any(self.record['owner'].get(k) != v for k, v in self.source['owner'].items())):
            raise PublicationError('build record changed before reservation')
        if self.record['compatibility']['fields'].get('registry') not in dev_registry.CHOICES:
            raise PublicationError('build record lacks a reproducible public Cargo source')
        estimate = self.call('estimate')
        required = dict(scratch=estimate['scratch_required_bytes'], publication=estimate['publication_required_bytes'])
        if self.auth is None:
            self.admit(required)
            self.finish()
            return 'estimated'
        # A detached, sealed volume can be used again without writing one more
        # block. Never rerun staging into an old disk after the workspace changed.
        publication = self.disks.get('publication')
        if publication and tags_of(publication).get('ManifestSha256'):
            required['publication'] = publication['Size'] * GIB
        elif state['snapshot_id'] or 'trial' in self.disks:
            raise PublicationError('publication evidence is missing for the existing snapshot')
        else:
            self.prepare(required)
        row, tags = self.capture(required)
        trial = self.attach('trial', required, row['SnapshotId'])
        publication = self.disks['publication']
        result = self.call('verify', volumes=dict(trial=trial), manifest_sha256=tags['ManifestSha256'],
                           publication_disk_id=publication['DiskId'])
        self.marker(result, tags['ManifestSha256'])
        if (str(result['logical_bytes']) != tags['LogicalBytes']
                or str(result['allocated_bytes']) != tags['AllocatedBytes']):
            raise PublicationError('trial disk contents differ from the sealed volume')
        self.detach('trial')
        self.mark('trial', LogicalBytes=result['logical_bytes'], AllocatedBytes=result['allocated_bytes'])
        self.finish()
        self.event('publish', snapshot_id=row['SnapshotId'])
        if cloud.utcnow() >= self.deadline:
            raise TimeoutError('publication work deadline expired')
        snapshots.publish(config, ecs, row, tags, publication['DiskId'], publication['Size'])
        return 'published'


def publish(config, ecs, request_id, source, guest, authorization, directory):
    """Return an evidence report for success, refusal and interrupted operations."""
    session = Publication(config, ecs, request_id, source, guest, authorization, directory)
    result = session.result
    outcome = 'unknown'
    try:
        outcome = session.run()
    except Exception as exc:
        result['errors'].append(_error(session.phase, exc))
        uncertain = (isinstance(exc, (TimeoutError, ConnectionError))
                     or (isinstance(exc, APIError) and exc.code in UNKNOWN))
        outcome = 'unknown' if uncertain else 'failed'
    finally:
        if session.held:
            if authorization is not None:
                for role in reversed(ROLES):
                    try:
                        session.detach(role)
                    except Exception as exc:
                        result['errors'].append(_error('release-' + role, exc))
            try:
                session.finish()
            except Exception as exc:
                result['errors'].append(_error('finish', exc))
            if outcome in ('expired', 'superseded') and result['errors']:
                outcome = 'unknown'
        facts = status(config, ecs, request_id)
        if facts['state'] == 'unknown' or (outcome == 'published' and facts['state'] != 'published'):
            outcome = 'unknown'
        result['errors'].extend(facts.pop('errors'))
        result.update(facts)
        result['inventory_state'] = facts['state']
        result['state'] = outcome
        if facts['source_key'] is None:
            result.update(source_disk_id=session.owner['BuildDisk'], record_sha256=session.owner['BuildRecord'],
                          source_key=session.owner['SourceKey'])
        original = dict(disk_id=session.owner['BuildDisk'], size_gib=source['source_disk']['Size'],
                        instance_id=session.instance)
        info = result['resources'].setdefault('source', getattr(session, 'source_info', original))
        if 'estimate' in result['steps']:
            info['candidate_allocated_bytes'] = result['steps']['estimate'].get('allocated_bytes')
        if facts['state'] == 'unknown':
            result['last_observed_disks'] = {r: d['DiskId'] for r, d in session.disks.items()}
        write(session.directory / 'resources.json', result)
    return result
