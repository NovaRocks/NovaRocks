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
            'ClientToken': token, 'tags': tags, 'uuid': str(uuid.uuid4())}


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


def describe(ecs, region, **query):
    result = ecs.call('DescribeDisks', RegionId=region, PageSize=100, **query)
    rows = result['Disks']['Disk']
    if int(result['TotalCount']) != len(rows) or len(rows) > 1:
        raise ValueError('ambiguous work disk ownership or incomplete inventory')
    return rows[0] if rows else None


def inventory(ecs, opening, disk_id=None):
    desired = opening['work_disk']
    query = ({'DiskIds': json.dumps([disk_id])} if disk_id else
             {'Tag': tag_query({'disk_request': desired['ClientToken']})})
    disk = describe(ecs, opening['region'], **query)
    if not disk:
        return None
    actual = tags_of(disk)
    if (not re.fullmatch('d-[A-Za-z0-9-]+', disk.get('DiskId', ''))
            or (disk_id and disk['DiskId'] != disk_id)
            or any(actual.get(k) != v for k, v in desired['tags'].items())
            or disk.get('RegionId') != opening['region'] or disk.get('Type') != 'data'
            or any(disk.get(k) != desired[k] for k in ('ZoneId', 'Category', 'PerformanceLevel'))
            or disk.get('DeleteWithInstance') is not False
            or disk.get('SourceSnapshotId')
            or disk.get('SourceDiskId') or disk.get('ImageId')):
        raise ValueError('work disk identity, source or retention mismatch')
    return disk


def original(config, oss, opening):
    saved = cloud.optional(oss, root(config, opening) + '/disk.json')
    if saved and (saved['request'] != opening['work_disk'] or not re.fullmatch('d-[A-Za-z0-9-]+', saved['disk_id'])
                  or saved['request'].get('DiskId', saved['disk_id']) != saved['disk_id']):
        raise ValueError('disk receipt belongs to another request')
    if not saved and opening['disk_owner'] != opening['attempt']:
        raise ValueError('replacement requires the original disk receipt')
    return saved


def available(disk):
    return bool(disk and disk['Status'] == 'Available' and not disk.get('InstanceId')
                and not (disk.get('Attachments') or {}).get('Attachment'))


def successor(config, oss, opening):
    return cloud.optional(oss, cloud.attempt_root(config, opening) + '/successor.json')


def decision_for(opening, disk_id):
    return dict(task=opening['task'], attempt=opening['attempt'], disk_id=disk_id)


def claim(config, oss, previous, opening, disk_id):
    """Resume and handoff compete for the same single successor of a closed attempt."""
    key = cloud.attempt_root(config, previous) + '/successor.json'
    decision = decision_for(opening, disk_id)
    try:
        winner = cloud.elect(oss, key, decision)
    except (ConnectionError, TimeoutError, APIError) as error:
        if isinstance(error, APIError) and error.code not in UNKNOWN:
            raise
        winner = cloud.optional(oss, key)
        if not winner:
            raise
    if winner != decision:
        raise ValueError('another successor owns the retained work disk')


def previous_user(config, ecs, oss, opening, disk_id):
    """Follow the immutable creation tags and only this disk's task journals."""
    disk = describe(ecs, opening['region'], DiskIds=json.dumps([disk_id]))
    if not available(disk) or disk['DiskId'] != disk_id or disk['ZoneId'] != opening['compute_zone']:
        raise ValueError('specified disk is missing, busy or in another zone')
    tags = tags_of(disk)
    if (tags.get('purpose') != 'development-work'
            or any(tags.get(k) != opening['tags'][k] for k in ('deployment', 'repository'))):
        raise ValueError('specified disk is outside this development deployment')
    task = tags.get('dev_task')
    visited = {opening['task']}
    predecessor = None
    while task not in visited:
        visited.add(task)
        previous, closed = cloud.latest(config, oss, task)
        if (not previous or 'disk_owner' not in previous or previous['purpose'] != 'development'
                or previous.get('handoff_from') != predecessor):
            raise ValueError('cannot confirm the previous development task')
        saved = original(config, oss, previous)
        if not saved or saved['disk_id'] != disk_id:
            raise ValueError('specified disk differs from the previous task receipt')
        next_user = successor(config, oss, previous)
        if not next_user:
            break
        if next_user['disk_id'] != disk_id or next_user['task'] == task:
            raise ValueError('work disk replacement is pending or inconsistent')
        predecessor = dict(task=task, attempt=previous['attempt'])
        task = next_user['task']
    else:
        raise ValueError('conflicting work disk successor')
    if (not closed or closed.get('state') != 'closed' or closed['compute'] != 'released'
            or (closed['task'], closed['attempt']) != (task, previous['attempt'])
            or closed['disk'].get('disk_id') != disk_id or closed['disk']['state'] != 'retained'
            or any(not r['writers_exited'] or r['cleanup'] not in ('passed', 'not_run')
                   or r['archive'] not in ('verified', 'not_run') for r in closed['rounds'])):
        raise ValueError('previous task must finish and close cleanly before disk handoff')
    cloud.confirm_released(config, ecs, previous, closed)
    detached = inventory(ecs, previous, disk_id)
    if not available(detached):
        raise ValueError('work disk is no longer detached')
    volume = cloud.optional(oss, root(config, previous) + '/volume.json')
    request = previous['work_disk']
    if (not volume or volume['disk_id'] != disk_id or volume['uuid'] != request['uuid']
            or any(volume[k] != opening['ssh'][k] for k in ('user', 'home'))):
        raise ValueError('original volume or development account cannot be confirmed')
    if unmounted := closed.get('unmount'):
        if (unmounted.get('unmounted') is not True or unmounted['disk_id'] != disk_id
                or unmounted['uuid'] != volume['uuid']):
            raise ValueError('previous unmount receipt differs from the original volume')
    elif closed['instance_id']:
        # The elected successor can close before it ever attaches the inherited disk.
        # A disk found detached only after the instance disappeared is not such proof.
        attempt = cloud.attempt_root(config, previous)
        before = cloud.optional(oss, attempt + '/pre-release-disk.json')
        if (previous.get('original_volume') != volume or previous['attempt'] != previous['disk_owner']
                or not before or before['state'] != 'retained' or before['disk_id'] != disk_id
                or cloud.optional(oss, attempt + '/running-disks.json')):
            raise ValueError('previous task must finish and close cleanly before disk handoff')
    # Preserve the creator tags as provenance. An existing disk has no creation token here.
    opening.update(handoff_from=dict(task=task, attempt=previous['attempt']), original_volume=volume)
    fields = ('ZoneId', 'Category', 'PerformanceLevel', 'tags', 'uuid')
    return dict(DiskId=disk_id, Size=detached['Size'], **{k: request[k] for k in fields})


def accept_handoff(config, oss, opening):
    if ('handoff_from' not in opening or opening['attempt'] != opening['disk_owner']
            or original(config, oss, opening)):
        return
    request = opening['work_disk']
    saved = dict(disk_id=request['DiskId'], request=request)
    claim(config, oss, opening['handoff_from'], opening, saved['disk_id'])
    prefix = root(config, opening)
    for name, value in (('volume', opening['original_volume']), ('disk', saved)):
        if cloud.elect(oss, prefix + '/' + name + '.json', value) != value:
            raise ValueError('work disk handoff differs from the original volume')


def require_current(config, oss, opening):
    if successor(config, oss, opening) or cloud.optional(oss, cloud.attempt_root(config, opening) + '/closed.json'):
        raise ValueError('work disk attempt has closed or handed off its disk')


def ensure(config, ecs, oss, opening, observer, now, sleep):
    saved = original(config, oss, opening)
    if saved:
        disk = inventory(ecs, opening, saved['disk_id'])
        if not disk:
            raise ValueError('original work disk is missing')
        return saved['disk_id']
    prefix = root(config, opening)
    request = opening['work_disk']
    if 'DiskId' in request:
        raise ValueError('work disk handoff has not been confirmed')
    key = prefix + '/disk-issued.json'
    # A reconnect (even by the same observer) may only reconcile an unknown outcome.
    submission = dict(observer=observer, token=request['ClientToken'], submission=uuid.uuid4().hex)
    owner = cloud.elect(oss, key, submission)
    if owner['token'] != request['ClientToken']:
        raise ValueError('competing work disk request')
    if owner == submission and not inventory(ecs, opening):
        params = {k: request[k] for k in ('ZoneId', 'Size', 'PerformanceLevel', 'ClientToken')
                  if k in request}
        params['DiskCategory'] = request['Category']
        try:
            result = ecs.call('CreateDisk', RegionId=opening['region'], Tag=tag_query(request['tags']), **params)
        except (ConnectionError, TimeoutError):
            pass
        except APIError as exc:
            if exc.code not in UNKNOWN:
                raise
        else:
            oss.put(prefix + '/disk-created.json', cloud.encode({'disk_id': result['DiskId']}), write_once=True)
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
    require_current(config, oss, opening)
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
            or data[0].get('SourceSnapshotId')
            or any(data[0][k] != desired[k] for k in ('Category', 'PerformanceLevel'))):
        raise ValueError('attached volume is not the requested retained work disk')
    return data[0]


def attachment_identity(receipt):
    # Keep the initial observation immutable across online growth. Only the
    # independent work disk can change size, never the template system disk.
    work = receipt['disk_id']
    disks = [dict(row, Size=None) if work and row['DiskId'] == work else row for row in receipt['disks']]
    return dict(receipt, disks=disks)


def name_verified(config, ecs, oss, opening, request, source):
    """Name only the live attachment for this verified source, independently of the test exit."""
    report = dict(state='unconfirmed', expected=None, observed=None)
    try:
        if (not isinstance(source, dict) or source.get('sha') != request['sha']
                or source.get('tree') != request['tree'] or type(source.get('members_verified')) is not int
                or source['members_verified'] <= 0 or not re.fullmatch('[0-9a-f]{40}', source['sha'])):
            return dict(report, error='invalid_source_receipt')
        name = f"nr-dev-{opening['task']}-{source['sha'][:12]}"
        report.update(expected=name, sha=source['sha'], tree=source['tree'])
        attempt = cloud.attempt_root(config, opening)
        slot = request['round']
        action = cloud.optional(oss, f'{attempt}/actions/{slot}/action.json')
        instance = cloud.optional(oss, attempt + '/instance.json')
        if (not action or action['kind'] != 'round' or not instance
                or (request['task'], request['attempt'], request['instance_id'], source['sha'], source['tree']) !=
                   (opening['task'], opening['attempt'], instance['instance_id'], action['sha'], action['tree'])):
            return dict(report, error='wrong_round')
        disk_id = original(config, oss, opening)['disk_id']
        report['disk_id'] = disk_id

        def read_name():
            disk = inventory(ecs, opening, disk_id)
            if not disk or disk['Status'] != 'In_use' or disk.get('InstanceId') != instance['instance_id']:
                raise ValueError('work disk is no longer on the original instance')
            report['observed'] = disk.get('DiskName') or ''
            return report['observed'] == name

        if not read_name():
            # Recheck after the inventory read. Closing may recover this very round.
            following = cloud.optional(oss, f'{attempt}/actions/{slot + 1}/action.json')
            if following and following['kind'] != 'close':
                return dict(report, error='superseded_round')
            require_current(config, oss, opening)
            try:
                ecs.call('ModifyDiskAttribute', DiskId=disk_id, DiskName=name)
            except (APIError, TimeoutError, ConnectionError) as error:
                report['error'] = getattr(error, 'code', type(error).__name__)
            if not read_name():
                report.setdefault('error', 'disk_name_mismatch')
                return report
        if 'error' in report:
            report['response_error'] = report.pop('error')
        return dict(report, state='confirmed')
    except Exception as error:
        # Disk naming must never replace the native outcome or block release.
        return dict(report, error=getattr(error, 'code', type(error).__name__))


def disposition(config, ecs, oss, opening):
    saved = original(config, oss, opening)
    if not saved:
        if 'handoff_from' in opening:
            requested = opening['work_disk']['DiskId']
            winner = successor(config, oss, opening['handoff_from'])
            if winner and winner != decision_for(opening, requested):
                return dict(state='not_acquired', requested_disk_id=requested)
            return dict(state='unconfirmed', requested_disk_id=requested)
        return {'state': 'unconfirmed', 'request': opening['work_disk']['ClientToken']}
    if following := successor(config, oss, opening):
        return dict(state='superseded', successor=following, disk_id=saved['disk_id'])
    disk = inventory(ecs, opening, saved['disk_id'])
    facts = {'disk_id': saved['disk_id'], 'zone_id': opening['work_disk']['ZoneId']}
    if not disk:
        return {**facts, 'state': 'missing'}
    state = ('retained' if available(disk) else 'attached'
             if disk.get('InstanceId') and disk['Status'] == 'In_use' else 'unconfirmed')
    return {**facts, 'size_gib': disk['Size'], 'state': state, 'delete_with_instance': disk['DeleteWithInstance'],
            'status': disk['Status'], 'instance_id': disk.get('InstanceId') or None}


def release_compute(config, ecs, oss, opening, identifier, instance, timeline, now, sleep):
    from datetime import timedelta
    from . import cloud_command, dev_storage
    from .lifecycle import delete_exact
    from .plan import timestamp

    deadline = now() + timedelta(minutes=config['deadline']['teardown_reserve_minutes'])
    attempt = cloud.attempt_root(config, opening)
    saved = original(config, oss, opening)
    if not saved and 'handoff_from' in opening and not identifier:
        # A close may reconcile a won decision, but must never acquire a disk on its own.
        winner = successor(config, oss, opening['handoff_from'])
        if winner and winner != decision_for(opening, opening['work_disk']['DiskId']):
            return disposition(config, ecs, oss, opening)
        if winner:
            accept_handoff(config, oss, opening)
            saved = original(config, oss, opening)
    if not saved:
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
                if dict(before, size_gib=None) != dict(disk, size_gib=None):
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
