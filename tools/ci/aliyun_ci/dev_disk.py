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

"""Retain one independently billed work disk across compute attempts."""
from __future__ import annotations

import hashlib
import json
import re
import uuid

from . import dev_cloud as cloud
from .lifecycle import UNKNOWN, tag_query, tags_of
from .plan import parse_time
from .ports import APIError


class SnapshotGone(APIError):
    """Only an unambiguous CreateDisk refusal can end an attempt without a disk."""


def select(opening, settings, size, *, selection=None):
    # Both the initialization UUID and the create token are elected in open.json.
    token = hashlib.sha256(('work-disk-' + opening['token']).encode()).hexdigest()
    tags = {k: opening['tags'][k] for k in ('deployment', 'repository', 'dev_task')}
    tags.update(purpose='development-work', disk_request=token)
    request = {'ZoneId': settings['zone_id'], 'Size': size or settings['size_gib'],
               'Category': settings['category'], 'PerformanceLevel': settings['performance_level'],
               'ClientToken': token, 'tags': tags, 'source': 'empty'}
    if selection is not None:
        request.update(selection=selection, source=selection['source'])
    if request['source'] == 'snapshot':
        request.update(SnapshotId=selection['snapshot_id'], uuid=selection['uuid'])
    else:
        request['uuid'] = str(uuid.uuid4())
    return request


def root(config, opening):
    return cloud.attempt_root(config, dict(opening, attempt=opening['disk_owner']))


def validate_template(launch, opening):
    required = {'ZoneId': opening['compute_zone'], 'InstanceType': 'ecs.c9i.2xlarge',
                'SpotStrategy': 'SpotAsPriceGo', 'SpotDuration': 1, 'InstanceChargeType': 'PostPaid',
                'RamRoleName': opening['role_name'], 'SystemDisk.DeleteWithInstance': True,
                'SystemDisk.Size': 40, 'SystemDisk.Category': 'cloud_essd', 'SystemDisk.PerformanceLevel': 'PL0'}
    if (launch.get('DataDisks') or {}).get('DataDisk') or not launch.get('VSwitchId'):
        raise ValueError('independent work disks require a compute-only template in the selected vSwitch')
    for key, value in required.items():
        if launch.get(key) != value:
            raise ValueError('unexpected compute template field: ' + key)


def validate_instance(instance, opening, launch):
    strategy = opening['launch_overrides'].get('spot_strategy', launch['SpotStrategy'])
    if instance.get('SpotStrategy') != strategy:
        raise ValueError('unexpected running compute field: SpotStrategy')
    for key in ('ZoneId', 'InstanceType', 'InstanceChargeType'):
        if instance.get(key) != launch[key]:
            raise ValueError('unexpected running compute field: ' + key)
    groups = (launch.get('SecurityGroupIds') or {}).get('SecurityGroupId') or [launch['SecurityGroupId']]
    if (instance.get('VpcAttributes', {}).get('VSwitchId') != launch['VSwitchId']
            or set(instance['SecurityGroupIds']['SecurityGroupId']) != set(groups)):
        raise ValueError('running network differs from the authorized compute template')
    if instance['ZoneId'] != opening['compute_zone']:
        raise ValueError('compute and original disk must remain in the same zone')


def inventory(ecs, opening, disk_id=None):
    desired = opening['work_disk']
    query = ({'DiskIds': json.dumps([disk_id])} if disk_id else
             {'Tag': tag_query({'disk_request': desired['ClientToken']})})
    result = ecs.call('DescribeDisks', RegionId=opening['region'], PageSize=100, **query)
    rows = result['Disks']['Disk']
    if int(result['TotalCount']) != len(rows) or len(rows) > 1:
        raise ValueError('ambiguous work disk ownership or incomplete inventory')
    if not rows:
        return None
    disk = rows[0]
    actual = tags_of(disk)
    if (not re.fullmatch('d-[A-Za-z0-9-]+', disk.get('DiskId', ''))
            or (disk_id and disk['DiskId'] != disk_id)
            or any(actual.get(k) != v for k, v in desired['tags'].items())
            or disk.get('RegionId') != opening['region'] or disk.get('Type') != 'data'
            or any(disk.get(k) != desired[k] for k in ('ZoneId', 'Category', 'PerformanceLevel', 'Size'))
            or disk.get('DeleteWithInstance') is not False
            or (disk.get('SourceSnapshotId') or None) != desired.get('SnapshotId')
            or disk.get('SourceDiskId') or disk.get('ImageId')):
        raise ValueError('work disk identity, source, capacity or retention mismatch')
    return disk


def original(config, oss, opening):
    saved = cloud.optional(oss, root(config, opening) + '/disk.json')
    if saved and (saved['request'] != opening['work_disk'] or not re.fullmatch('d-[A-Za-z0-9-]+', saved['disk_id'])):
        raise ValueError('disk receipt belongs to another request')
    if not saved and opening['disk_owner'] != opening['attempt']:
        raise ValueError('replacement requires the original disk receipt')
    return saved


def available(disk):
    return bool(disk and disk['Status'] == 'Available' and not disk.get('InstanceId')
                and not (disk.get('Attachments') or {}).get('Attachment'))


def snapshot_refusal(config, ecs, oss, opening):
    """Reconcile a refusal with the single disk submission and current inventory."""
    request = opening['work_disk']
    if 'SnapshotId' not in request or opening['attempt'] != opening['disk_owner']:
        return None
    prefix = root(config, opening)
    refusal = cloud.optional(oss, prefix + '/disk-refusal.json')
    if refusal is None:
        return None
    issued = cloud.optional(oss, prefix + '/disk-issued.json')
    if (not issued or not issued.get('submission') or issued['token'] != request['ClientToken']
            or refusal != dict(issued, snapshot_id=request['SnapshotId'], code='InvalidSnapshotId.NotFound')):
        raise ValueError('snapshot refusal differs from the original disk submission')
    fence = cloud.optional(oss, prefix + '/allocation.json')
    if ((fence and (fence['state'] != 'cancelled' or fence['token'] != opening['token']))
            or any(cloud.optional(oss, prefix + '/' + name + '.json') is not None
                   for name in ('disk-created', 'disk', 'instance'))
            or inventory(ecs, opening) or cloud.find_claim(config, ecs, opening)):
        raise ValueError('cannot replace a snapshot request with outstanding resources')
    return dict(state='snapshot_gone', request=issued['token'], snapshot_id=request['SnapshotId'], code=refusal['code'])


def ensure(config, ecs, oss, opening, observer, now, sleep):
    saved = original(config, oss, opening)
    if saved:
        disk = inventory(ecs, opening, saved['disk_id'])
        if not disk:
            raise ValueError('original work disk is missing')
        return saved['disk_id']
    prefix = root(config, opening)
    request = opening['work_disk']
    key = prefix + '/disk-issued.json'
    # A reconnect (even by the same observer) may only reconcile an unknown outcome.
    submission = dict(observer=observer, token=request['ClientToken'], submission=uuid.uuid4().hex)
    owner = cloud.elect(oss, key, submission)
    if owner['token'] != request['ClientToken']:
        raise ValueError('competing work disk request')
    if owner == submission and not inventory(ecs, opening):
        params = {k: request[k] for k in ('ZoneId', 'Size', 'PerformanceLevel', 'ClientToken', 'SnapshotId')
                  if k in request}
        params['DiskCategory'] = request['Category']
        try:
            result = ecs.call('CreateDisk', RegionId=opening['region'], Tag=tag_query(request['tags']), **params)
        except (ConnectionError, TimeoutError):
            pass
        except APIError as exc:
            if exc.code == 'InvalidSnapshotId.NotFound' and 'SnapshotId' in request:
                refused = dict(submission, snapshot_id=request['SnapshotId'], code=exc.code)
                oss.put(prefix + '/disk-refusal.json', cloud.encode(refused), write_once=True)
            elif exc.code not in UNKNOWN:
                raise
        else:
            oss.put(prefix + '/disk-created.json', cloud.encode({'disk_id': result['DiskId']}), write_once=True)
    # A lost response or competing controller can only adopt the original tagged volume.
    while now() < parse_time(opening['deadline']):
        if refusal := snapshot_refusal(config, ecs, oss, opening):
            cloud.close_snapshot_refusal(config, oss, opening, refusal, now)
            raise SnapshotGone(refusal['code'], 'the selected build snapshot disappeared before disk creation')
        disk = inventory(ecs, opening)
        created = cloud.optional(oss, prefix + '/disk-created.json')
        if disk and created and created['disk_id'] != disk['DiskId']:
            raise ValueError('tagged work disk differs from original CreateDisk result')
        if disk and disk['Status'] != 'Creating':
            saved = {'disk_id': disk['DiskId'], 'request': request}
            if not available(disk) and original(config, oss, opening) != saved:
                raise ValueError('new work disk is already in use')
            if cloud.elect(oss, prefix + '/disk.json', saved) != saved:
                raise ValueError('another disk ID owns this task')
            return saved['disk_id']
        sleep(2)
    raise TimeoutError('work disk creation is unconfirmed; recover the original request')


def attach(config, ecs, oss, opening, identifier, now, sleep):
    disk_id = original(config, oss, opening)['disk_id']
    submitted = False
    while now() < parse_time(opening['deadline']):
        disk = inventory(ecs, opening, disk_id)
        if not disk or disk.get('InstanceId') not in (None, '', identifier):
            raise ValueError('work disk is missing or attached elsewhere')
        if disk['Status'] == 'In_use' and disk.get('InstanceId') == identifier:
            return disk_id
        if available(disk) and not submitted:
            submitted = True
            try:
                ecs.call('AttachDisk', RegionId=opening['region'], InstanceId=identifier,
                         DiskId=disk_id, DeleteWithInstance=False)
            except (ConnectionError, TimeoutError):
                pass
            except APIError as exc:
                if exc.code not in UNKNOWN | {'IncorrectDiskStatus', 'DiskInUse'}:
                    raise
        elif disk['Status'] not in ('Attaching', 'Available'):
            raise ValueError('work disk is not available for the original compute request')
        sleep(2)
    raise TimeoutError('work disk attachment has not been confirmed')


def verify_attached(opening, disks, disk_id):
    system = [d for d in disks if d['Type'] == 'system']
    if (len(system) != 1 or system[0]['DeleteWithInstance'] is not True
            or (system[0]['Size'], system[0]['Category'], system[0]['PerformanceLevel']) != (40, 'cloud_essd', 'PL0')):
        raise ValueError('unexpected system disk class or release policy')
    if bound := opening.get('image_binding'):
        from .dev_image_binding import verify_attached as verify_image
        verify_image(bound, system)
    if disk_id is None:
        if len(disks) != 1:
            raise ValueError('image builder must have only its system disk')
        return
    desired = opening['work_disk']
    data = [d for d in disks if d['Type'] == 'data']
    if (len(disks) != 2 or len(data) != 1 or data[0]['DiskId'] != disk_id
            or data[0]['DeleteWithInstance'] is not False or data[0].get('SourceDiskId') or data[0].get('ImageId')
            or (data[0].get('SourceSnapshotId') or None) != desired.get('SnapshotId')
            or any(data[0][k] != desired[k] for k in ('Size', 'Category', 'PerformanceLevel'))):
        raise ValueError('attached volume is not the requested retained work disk')
    return data[0]


def disposition(config, ecs, oss, opening):
    saved = original(config, oss, opening)
    if not saved:
        if refusal := snapshot_refusal(config, ecs, oss, opening):
            return refusal
        return {'state': 'unconfirmed', 'request': opening['work_disk']['ClientToken']}
    disk = inventory(ecs, opening, saved['disk_id'])
    facts = {'disk_id': saved['disk_id'], 'zone_id': opening['work_disk']['ZoneId']}
    if not disk:
        return {**facts, 'state': 'missing'}
    state = ('retained' if available(disk) else 'attached'
             if disk.get('InstanceId') and disk['Status'] == 'In_use' else 'unconfirmed')
    return {**facts, 'state': state, 'delete_with_instance': disk['DeleteWithInstance'],
            'status': disk['Status'], 'instance_id': disk.get('InstanceId') or None}


def release_compute(config, ecs, oss, opening, identifier, instance, timeline, now, sleep):
    from datetime import timedelta
    from . import cloud_command, dev_storage
    from .lifecycle import delete_exact
    from .plan import timestamp

    deadline = now() + timedelta(minutes=config['deadline']['teardown_reserve_minutes'])
    attempt = cloud.attempt_root(config, opening)
    saved = original(config, oss, opening)
    if not saved:
        if not instance and not identifier and (refusal := snapshot_refusal(config, ecs, oss, opening)):
            return refusal
        if cloud.optional(oss, root(config, opening) + '/disk-issued.json'):
            raise ValueError('resolve original disk issuance before closing')
        raise ValueError('cannot close without a disk receipt; resolve the original request')
    disk = disposition(config, ecs, oss, opening)
    if instance:
        if disk['state'] == 'attached' and disk['instance_id'] == identifier:
            volume = cloud.optional(oss, root(config, opening) + '/volume.json')
            if instance['Status'] == 'Running' and volume and not cloud.optional(oss, attempt + '/unmounted.json'):
                def execute(script, name):
                    command = cloud_command.dispatch(config, ecs, identifier, script, timestamp(deadline),
                        persist=lambda data: (timeline.directory / (name + '.json')).write_bytes(cloud.encode(data)),
                        now=now, sleep=sleep)
                    result = cloud_command.wait(config, ecs, command, now=now, sleep=sleep)
                    if result['status'] != 'Success' or result['exit_code'] != 0 or result.get('dropped'):
                        raise ValueError('clean work disk unmount has not been confirmed')
                    return result['output']
                context = dict(opening, original_disk_id=disk['disk_id'], volume=volume)
                observation = dev_storage.prepare_guest(config, ecs, context, identifier, execute, unmount=True)['layout']
                if (observation.get('unmounted') is not True or observation['disk_id'] != disk['disk_id']
                        or observation['uuid'] != volume['uuid'] or observation['ext4']['needs_recovery']):
                    raise ValueError('work disk unmount proof differs from original identity')
                cloud.elect(oss, attempt + '/unmounted.json', observation)
        elif disk['state'] != 'retained' or cloud.optional(oss, attempt + '/running-disks.json'):
            raise ValueError('work disk is missing, detached unexpectedly or owned by a different instance')
        cloud.elect(oss, attempt + '/pre-release-disk.json', disk)
        if instance['Status'] == 'Running':
            ecs.call('StopInstance', RegionId=opening['region'], InstanceId=identifier, ForceStop=False)
        while now() < deadline:
            current = cloud.exact(config, ecs, opening, identifier, ownership_only=True)
            if not current:
                break
            if current['Status'] == 'Stopped':
                before = disposition(config, ecs, oss, opening)
                if before != disk:
                    raise ValueError('work disk changed before instance release')
                delete_exact(config, ecs, identifier, opening['tags'], now=now, sleep=sleep, force=False)
                break
            sleep(3)
        else:
            raise TimeoutError('original compute has not stopped')
    while now() < deadline:
        disk = disposition(config, ecs, oss, opening)
        if disk['state'] in ('retained', 'missing') or disk.get('instance_id') not in (None, identifier):
            break
        sleep(3)
    return disk
