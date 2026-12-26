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


def select(opening, settings, size):
    # Both the initialization UUID and the create token are elected in open.json.
    token = hashlib.sha256(('work-disk-' + opening['token']).encode()).hexdigest()
    tags = {k: opening['tags'][k] for k in ('deployment', 'repository', 'dev_task')}
    tags.update(purpose='development-work', disk_request=token)
    return {'ZoneId': settings['zone_id'], 'Size': size or settings['size_gib'],
            'Category': settings['category'], 'PerformanceLevel': settings['performance_level'],
            'ClientToken': token, 'tags': tags, 'uuid': str(uuid.uuid4()), 'source': 'empty'}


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
    for key in ('ZoneId', 'InstanceType', 'SpotStrategy', 'InstanceChargeType'):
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
    owner = cloud.elect(oss, key, {'observer': observer, 'token': request['ClientToken']})
    if owner['token'] != request['ClientToken']:
        raise ValueError('competing work disk request')
    issued_id = None
    if owner['observer'] == observer and not inventory(ecs, opening):
        params = {k: request[k] for k in ('ZoneId', 'Size', 'Category', 'PerformanceLevel', 'ClientToken', 'SnapshotId')
                  if k in request}
        try:
            result = ecs.call('CreateDisk', RegionId=opening['region'], Tag=tag_query(request['tags']), **params)
            issued_id = result['DiskId']
            oss.put(prefix + '/disk-created.json', cloud.encode({'disk_id': issued_id}), write_once=True)
        except (ConnectionError, TimeoutError):
            pass
        except APIError as exc:
            if exc.code not in UNKNOWN:
                raise
    # A lost response or competing controller can only adopt the original tagged volume.
    while now() < parse_time(opening['deadline']):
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
