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


"""Cloud-side ownership of a development attempt and its fixed launch request."""
from __future__ import annotations
from datetime import datetime, timedelta, timezone
import hashlib
import json
import re
from types import SimpleNamespace

from . import dev_image_binding as image_binding
from . import dev_disk
from .config import positive
from .dev_config import read_public_key
from .lifecycle import NO_STOCK, UNKNOWN, describe_instances, owned, tag_query, verify_instance, wait_running
from .plan import identity_tags, parse_time, timestamp
from .ports import APIError


def utcnow():
    return datetime.now(timezone.utc)


def encode(value):
    return (json.dumps(value, sort_keys=True, separators=(',', ':')) + '\n').encode()


def optional(oss, key):
    try:
        return json.loads(oss.get(key))
    except APIError as error:
        if error.code != 'NoSuchKey':
            raise
        return None


def elect(oss, key, value):
    """Choose a single append-only record, including across independent stations."""
    try:
        oss.put(key, encode(value), write_once=True)
    except APIError as error:
        if error.code != 'ImmutableObjectConflict':
            raise
    return json.loads(oss.get(key))


def task_root(config, task):
    if not isinstance(task, str) or not re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9_-]{0,95}', task):
        raise ValueError('task must be a simple stable identifier of at most 96 characters')
    return f"{config['oss']['prefix']}/dev-tasks/{config['deployment_id']}/{task}"


def attempt_root(config, opening):
    return f"{task_root(config, opening['task'])}/attempts/{opening['attempt']}"


def latest(config, oss, task):
    root = task_root(config, task)
    attempts = [int(match[1]) for key in oss.list(root + '/attempts/')
                if (match := re.fullmatch(re.escape(root) + r'/attempts/([1-9][0-9]*)/open.json', key))]
    if not attempts:
        return None, None
    prefix = f'{root}/attempts/{max(attempts)}'
    opening = json.loads(oss.get(prefix + '/open.json'))
    if opening['task'] != task or opening['attempt'] != max(attempts):
        raise ValueError('attempt record identity mismatch')
    if (str(opening['account_id']), opening['region'], opening['repository']) != (
            str(config['account_id']), config['region'], config['repository']):
        raise ValueError('attempt belongs to a different account, region or repository')
    return opening, optional(oss, prefix + '/closed.json')


def template_data(ecs, region, template):
    versions = ecs.call('DescribeLaunchTemplateVersions', RegionId=region, LaunchTemplateId=template['id'],
                        LaunchTemplateVersion=[template['version']])['LaunchTemplateVersionSets']['LaunchTemplateVersionSet']
    if len(versions) != 1 or versions[0].get('LaunchTemplateId') != template['id'] or (
            int(versions[0].get('VersionNumber', -1)) != template['version']):
        raise ValueError('could not confirm the fixed numeric launch template')
    return versions[0]['LaunchTemplateData']


def check_size_choice(opening, requested):
    if requested is not None and requested != opening.get('data_disk_size_gib'):
        raise ValueError('requested data disk size differs from the original attempt; use a new task or close this attempt')


def close_snapshot_refusal(config, oss, opening, refusal, now):
    """Close only this original attempt, even if another station has already moved on."""
    from .dev_task import Actions, missing_result
    actions = Actions(config, oss, opening)
    issued = optional(oss, actions.root + '/disk-issued.json')
    fence = elect(oss, actions.root + '/allocation.json',
                  dict(state='cancelled', controller=issued['observer'], token=opening['token']))
    if fence['state'] != 'cancelled' or fence['token'] != opening['token']:
        raise ValueError('a compute request already owns the original attempt')
    rounds = []
    for action in actions.reserve_close(released=True)[:-1]:
        base = actions.base(action['slot'])
        dispatch = elect(oss, base + '/dispatch.json', dict(state='cancelled', observer=action['observer']))
        if dispatch['state'] != 'cancelled':
            raise ValueError('snapshot refusal conflicts with an issued round')
        result = missing_result(actions, action, opening, None, 'not_started')
        if result['state'] != 'not_started' or not result['writers_exited']:
            raise ValueError('snapshot refusal conflicts with an active round')
        facts = {k: result[k] for k in ('round', 'sha', 'sql', 'archive', 'cleanup', 'writers_exited')}
        rounds.append(dict(facts, result_key=base + '/result.json'))
    receipt = dict(schema=1, task=opening['task'], attempt=opening['attempt'], instance_id=None, state='closed',
                   compute='released', allocation='not_requested', archive='not_run', rounds=rounds,
                   released_at=timestamp(now()), disk=refusal)
    closed = elect(oss, actions.root + '/closed.json', receipt)
    if closed.get('disk') != refusal or closed['compute'] != 'released' or closed['instance_id'] is not None:
        raise ValueError('original snapshot attempt was not closed with its refusal')


def open_attempt(config, oss, task, qualifier, now, *, builder=False, ecs=None, data_disk_size_gib=None,
                 source=None, sha=None):
    if data_disk_size_gib is not None:
        positive(data_disk_size_gib, 'data disk size in GiB')
    purpose = 'image-builder' if builder else 'development'
    opening, closed = latest(config, oss, task)
    if opening and not closed and 'disk_owner' in opening:
        if refusal := dev_disk.snapshot_refusal(config, ecs, oss, opening):
            close_snapshot_refusal(config, oss, opening, refusal, now)
            closed = optional(oss, attempt_root(config, opening) + '/closed.json')
    if opening and not closed:
        if opening['purpose'] != purpose or bool(qualifier) != opening['qualify']:
            raise ValueError('open attempt has a different development or image purpose')
        check_size_choice(opening, data_disk_size_gib)
        if opening.get('previous_attempt') and not optional(oss, attempt_root(config, opening) + '/restored.json'):
            raise ValueError('finish dev-resume before submitting a new round')
        return opening
    if opening and 'disk_owner' in opening:
        if (builder or opening['qualify'] != bool(qualifier) or closed.get('instance_id') is not None
                or closed.get('disk', {}).get('state') != 'snapshot_gone'
                or closed['disk'] != dev_disk.snapshot_refusal(config, ecs, oss, opening)):
            raise ValueError('retained task already exists; use dev-resume with the original disk')
        check_size_choice(opening, data_disk_size_gib)
        data_disk_size_gib = opening['data_disk_size_gib']
    if closed and closed.get('compute') != 'released':
        raise ValueError('previous ECS release is unconfirmed')
    number = opening['attempt'] + 1 if opening else 1
    work_start = now()
    end = work_start + timedelta(minutes=sum(config['deadline'].values()))
    end = end.replace(second=0, microsecond=0) + timedelta(minutes=int(bool(end.second or end.microsecond)))
    deadline = end - timedelta(minutes=config['deadline']['teardown_reserve_minutes']
                               + config['deadline']['upload_reserve_minutes'])
    token = hashlib.sha256(encode([config['account_id'], config['region'], config['deployment_id'],
                                   config['repository'], task, number])).hexdigest()
    tags = identity_tags(config, 'local-' + token[:24], number, role='builder' if builder else 'worker')
    tags.update(dev_task=task, execution_kind='dev-task', deadline=timestamp(end))
    opening = {'schema': 1, 'task': task, 'attempt': number, 'token': token, 'tags': tags, 'purpose': purpose,
               'repository': config['repository'], 'account_id': str(config['account_id']),
               'region': config['region'], 'opened': timestamp(work_start), 'deadline': timestamp(deadline),
               'auto_release': timestamp(end), 'qualify': bool(qualifier),
               'template': config['template'], 'launch_overrides': config['launch_overrides'], 'base_image_id': config['base_image_id'],
               'preparation_sha': config['preparation_sha'], 'role_name': config['instance_ram_role'],
               'data': config['data'], 'ssh': {k: v for k, v in config['ssh'].items() if k in ('user', 'home', 'bootstrap_from')}}
    if config['ssh'].get('transport') == 'workbench':
        from .dev_workbench import cli_path
        cli_path(config['ssh'])
        opening['ssh']['transport'] = 'workbench'
    if key_file := config['ssh'].get('public_key_file'):
        opening['ssh']['public_key'] = read_public_key(key_file)
    disk = None
    settings = config.data.get('work_disk')
    if settings:
        opening['compute_zone'] = settings['zone_id']
    if builder:
        opening['storage_layout'] = image_binding.SYSTEM_TOOLS
    elif settings:
        if qualifier:
            key = image_binding.target_root(config, opening['template']) + '/binding.json'
            bound = optional(oss, key)
            if not bound or bound.get('data_disks') != [] or bound.get('storage_layout') != image_binding.SYSTEM_TOOLS:
                raise ValueError('qualification requires a system-only image binding')
            opening['image_binding'] = bound
        opening['disk_owner'] = number
        opening['cargo_registry'] = config['cargo_registry']
        opening['record_build'] = True
        selection = None
        if settings.get('snapshots'):
            from . import dev_snapshot
            from .instance import dev_build
            if not source or not re.fullmatch('[0-9a-f]{40}', sha or '') or ecs is None:
                raise ValueError('snapshot selection requires the committed candidate and ECS inventory')
            image = settings['snapshot_image']
            compatibility = dev_build.candidate(source, sha, image, opening['ssh']['home'], opening['cargo_registry'])
            selection = dev_snapshot.select(config, ecs, compatibility, data_disk_size_gib or settings['size_gib'])
            if (closed and selection['source'] == 'snapshot'
                    and closed.get('disk', {}).get('snapshot_id') == selection['snapshot_id']):
                raise ValueError('snapshot inventory still advertises the rejected snapshot')
        disk = dev_disk.select(opening, settings, data_disk_size_gib, selection=selection)
    elif opening['template']['mode'] == 'cold':
        if ecs is None:
            raise ValueError('opening a cold development attempt requires its numeric template disk configuration')
        launch = template_data(ecs, opening['region'], opening['template'])
        disk = image_binding.work_disk((launch.get('DataDisks') or {}).get('DataDisk', []), data_disk_size_gib)
    else:
        bound = optional(oss, image_binding.target_root(config, opening['template']) + '/binding.json')
        if bound is not None:
            opening['image_binding'] = bound
            if bound.get('storage_layout') == image_binding.SYSTEM_TOOLS:
                disk = image_binding.work_disk(bound['data_disks'], data_disk_size_gib)
    if disk:
        opening.update(storage_layout=image_binding.SYSTEM_TOOLS, data_disk_size_gib=disk['Size'], work_disk=disk)
    elif data_disk_size_gib is not None:
        raise ValueError('configurable work disk size requires a system-tools worker or a new cold task')
    if settings and not builder:
        validate_launch(config, ecs, oss, opening)
    actual = elect(oss, attempt_root(config, opening) + '/open.json', opening)
    if actual['purpose'] != purpose or actual['qualify'] != bool(qualifier):
        raise ValueError('another controller opened this task with a different purpose')
    check_size_choice(actual, data_disk_size_gib)
    return actual


def replacement(config, ecs, oss, previous, closed, now, *, use_template_spot=False):
    if ('disk_owner' not in previous or previous['purpose'] != 'development' or not closed
            or closed.get('compute') != 'released' or closed.get('attempt') != previous['attempt']):
        raise ValueError('replacement requires confirmed release of the original retained task')
    if closed['instance_id'] and exact(config, ecs, previous, closed['instance_id'], ownership_only=True):
        raise ValueError('the previous compute instance still exists')
    if find_claim(config, ecs, previous):
        raise ValueError('a previous compute claim is still active')
    number = previous['attempt'] + 1
    key = attempt_root(config, dict(previous, attempt=number)) + '/open.json'
    existing = optional(oss, key)
    if not existing:
        disk = dev_disk.disposition(config, ecs, oss, previous)
        if disk['state'] != 'retained' or disk['disk_id'] != closed.get('disk', {}).get('disk_id'):
            raise ValueError('original work disk is missing or not available')
        start = now()
        end = start + timedelta(minutes=sum(config['deadline'].values()))
        end = end.replace(second=0, microsecond=0) + timedelta(minutes=int(bool(end.second or end.microsecond)))
        deadline = end - timedelta(minutes=config['deadline']['teardown_reserve_minutes']
                                   + config['deadline']['upload_reserve_minutes'])
        token = hashlib.sha256(encode([previous['token'], number, disk['disk_id']])).hexdigest()
        tags = dict(previous['tags'], run_id='local-' + token[:24], run_attempt=str(number), deadline=timestamp(end))
        proposal = dict(previous, attempt=number, token=token, tags=tags, previous_attempt=previous['attempt'],
                        previous_instance_id=closed['instance_id'], opened=timestamp(start),
                        deadline=timestamp(deadline), auto_release=timestamp(end))
        if use_template_spot:
            # Only a new attempt can return to the original template's purchase option.
            proposal['launch_overrides'] = dict(previous['launch_overrides'])
            proposal['launch_overrides'].pop('spot_strategy', None)
        validate_launch(config, ecs, oss, proposal)
        existing = elect(oss, key, proposal)
    if (existing['attempt'] != number or existing.get('previous_attempt') != previous['attempt']
            or any(existing.get(k) != previous[k] for k in ('task', 'disk_owner', 'work_disk', 'preparation_sha', 'template'))):
        raise ValueError('concurrent replacement selected a different original task')
    return existing


def validate_launch(config, ecs, oss, opening):
    region, template = opening['region'], opening['template']
    launch = template_data(ecs, region, template)
    bound = opening.get('image_binding')
    direct = 'disk_owner' in opening and template['mode'] == 'prebaked' and not opening['qualify']
    if 'compute_zone' in opening:
        dev_disk.validate_template(launch, opening)
    elif 'work_disk' in opening:
        expected_disk = image_binding.work_disk((launch.get('DataDisks') or {}).get('DataDisk', []), opening['data_disk_size_gib'])
        if expected_disk != opening['work_disk']:
            raise ValueError('work disk no longer matches the original fixed template selection')
    allowed_images = ((None, '', bound['template_image_id']) if bound else
                      (None, '', opening['base_image_id']) if template['mode'] == 'cold' else (template['image_id'],))
    if ((not direct and launch.get('ImageId') not in allowed_images)
            or launch.get('RamRoleName') not in (None, '', opening['role_name'])):
        raise ValueError('launch template image or instance role differs')
    overrides = launch_parameters(opening)
    # A temporary on-demand request keeps the original numeric spot template intact.
    if any(launch.get(key) not in (None, '', value) for key, value in overrides.items()
           if not (direct and key == 'ImageId')
           and not (bound and key in ('ImageId','DataDisk'))
           and not (key == 'SpotStrategy' and value == 'NoSpot' and 'compute_zone' in opening)):
        raise ValueError('explicit development bindings conflict with the fixed template')
    groups = launch.get('SecurityGroupIds', {})
    groups = groups.get('SecurityGroupId', []) if isinstance(groups, dict) else groups
    if not (launch.get('SecurityGroupId') or groups or overrides.get('SecurityGroupId')):
        raise ValueError('no development security group is bound to this template request')
    if groups and 'SecurityGroupId' in overrides and set(groups) != {overrides['SecurityGroupId']}:
        raise ValueError('explicit security group differs from fixed template groups')
    if not (opening['ssh'].get('transport') == 'workbench' or opening['ssh'].get('public_key')
            or overrides.get('KeyPairName') or launch.get('KeyPairName') or launch.get('UserData')):
        raise ValueError('bind an SSH public_key_file, regional key pair or trusted SSH bootstrap before allocation')
    if direct:
        image_binding.system_image(ecs, region, template['image_id'], launch['SystemDisk.Size'])
    else:
        validate_template_image(config, ecs, oss, opening, launch)
    fields = ('ImageId', 'InstanceType', 'ZoneId', 'VSwitchId', 'SecurityGroupId', 'RamRoleName',
              'SystemDisk', 'SystemDisk.Size', 'SystemDisk.Category', 'SystemDisk.PerformanceLevel',
              'SystemDisk.DeleteWithInstance', 'DataDisks', 'VpcId', 'SpotStrategy', 'SpotDuration', 'InstanceChargeType', 'InternetMaxBandwidthOut')
    if 'compute_zone' in opening:
        fields += ('SecurityGroupIds',)
    return {'template_id': template['id'], 'template_version': template['version'],
            'launch': {k: launch[k] for k in fields if k in launch}, 'overrides': overrides, 'base_image_id': opening['base_image_id']}


def validate_template_image(config, ecs, oss, opening, launch):
    """Validate cold installs, explicit qualification and template-attached storage."""
    region, template = opening['region'], opening['template']
    bound = opening.get('image_binding')
    official = {opening['base_image_id']} - {None}
    if bound:
        root = image_binding.target_root(config, template)
        candidate = optional(oss, image_binding.image_root(config, template['image_id']) + '/candidate.json')
        if (not candidate or template['mode'] != 'prebaked' or candidate.get('image_id') != template['image_id']
                or candidate.get('base_image_id') != opening['base_image_id'] or candidate.get('region') != region
                or candidate.get('preparation_sha') != opening['preparation_sha']
                or bound != optional(oss, root + '/binding.json')
                or bound != image_binding.make_binding(launch, candidate, template, independent='disk_owner' in opening)):
            raise ValueError('warm launch differs from its immutable capture or numeric target binding')
        image_binding.captured_image(ecs, region, candidate)
        if bound['template_image_id'] and bound['template_image_id'] != template['image_id']:
            official.add(bound['template_image_id'])
    elif template['mode'] == 'prebaked' and (opening['qualify'] or not opening['base_image_id']):
        raise ValueError('fresh qualification and imported images require an immutable numeric target binding')
    for image_id in sorted(official):
        images = ecs.call('DescribeImages', RegionId=region, ImageId=image_id, ImageOwnerAlias='system')['Images']['Image']
        if len(images) != 1 or images[0].get('ImageId') != image_id or (
                images[0].get('ImageOwnerAlias') != 'system' or images[0].get('Architecture') != 'x86_64'
                or images[0].get('ImageFamily') != 'acs:ubuntu_24_04_x64'):
            raise ValueError('base image is not the official Ubuntu 24.04 x86_64 release')
    if template['mode'] == 'prebaked' and not opening['qualify']:
        # Legacy templates restore their own attached data disks.
        root = image_binding.target_root(config, template) if bound else image_binding.image_root(config, template['image_id'])
        key = root + '/qualified.json'
        release = optional(oss, key)
        image_binding.verify_release(config, release, template, opening['base_image_id'], opening['preparation_sha'], bound)


def launch_parameters(opening):
    fields = {'security_group_id': 'SecurityGroupId', 'vswitch_id': 'VSwitchId', 'key_pair_name': 'KeyPairName',
              'spot_strategy': 'SpotStrategy'}
    overrides = {'RamRoleName': opening['role_name'], **{fields[k]: v for k, v in opening['launch_overrides'].items()}}
    if opening['template']['mode'] == 'cold':
        overrides['ImageId'] = opening['base_image_id']
    elif 'disk_owner' in opening:
        overrides['ImageId'] = opening['template']['image_id']
    elif bound := opening.get('image_binding'):
        overrides['ImageId'] = bound['image_id']
        if bound['data_disks']:
            overrides['DataDisk'] = bound['data_disks']
    if 'compute_zone' in opening:
        if 'DataDisk' in overrides:
            raise ValueError('independent disk cannot be injected into RunInstances')
    elif 'work_disk' in opening:
        overrides['DataDisk'] = [opening['work_disk']]
    return overrides


def instance_plan(opening):
    return SimpleNamespace(tags=opening['tags'], auto_release=opening['auto_release'], deadline=opening['deadline'])


def find_claim(config, ecs, opening):
    # Include the deployment and task but omit optional/mutable fields from the
    # search so a duplicate or mismatched deadline cannot silently fork an attempt.
    tags = opening['tags']
    matches = describe_instances(config, ecs, tags={k: tags[k] for k in ('deployment', 'dev_task', 'run_attempt')})
    if len(matches) > 1:
        raise ValueError('multiple instances claim the same development attempt')
    if matches:
        owned(config, matches[0], tags)
        return matches[0]['InstanceId']
    return None


def exact(config, ecs, opening, instance_id, *, ownership_only=False):
    instances = describe_instances(config, ecs, instance_id=instance_id)
    if not instances:
        return None
    if len(instances) != 1 or instances[0].get('InstanceId') != instance_id:
        raise ValueError('unexpected ECS identity')
    if ownership_only:
        owned(config, instances[0], opening['tags'])
        return instances[0]
    return verify_instance(config, instance_plan(opening), instances[0], opening['template']['image_id'])


def check_role(ecs, opening, instance_id):
    names = ecs.call('DescribeInstanceRamRole', RegionId=opening['region'], InstanceIds=json.dumps([instance_id]))
    rows = names.get('InstanceRamRoleSets', {}).get('InstanceRamRoleSet', [])
    if len(rows) != 1 or (rows[0].get('InstanceId'), rows[0].get('RamRoleName')) != (instance_id, opening['role_name']):
        raise ValueError('the running instance does not have the expected data role')


def submit_original(config, ecs, oss, opening, params, claimant, timeline, now, sleep):
    root = attempt_root(config, opening)
    if claimant['controller'] == timeline.observer:
        timeline.mark('Tapi')
    else:
        # The two stations cannot compare monotonic clocks. Preserve the
        # ambiguity before either could use a duplicate reply as a first call.
        elect(oss, root + '/allocation-peer.json', {'controller': timeline.observer})
    stop = min(parse_time(opening['deadline']), parse_time(opening['auto_release']) - timedelta(minutes=30))
    unknown = 0
    while True:
        try:
            response = ecs.call('RunInstances', **params)
            ids = response.get('InstanceIdSets', {}).get('InstanceIdSet', [])
            if len(ids) != 1 or not isinstance(ids[0], str) or not ids[0]:
                raise ValueError('RunInstances response did not identify exactly one instance')
            timeline.mark('instance_id_returned')
            return ids[0]
        except (APIError, TimeoutError, ConnectionError) as error:
            if isinstance(error, APIError) and error.code in NO_STOCK:
                remaining = (stop - now()).total_seconds()
                timeline.append('capacity', {'code': error.code, 'utc': timestamp(now())})
                if remaining > 0:
                    sleep(min(15, remaining))
                    continue
                if not unknown:
                    oss.put(root + '/refusal.json', encode({'code': error.code}), write_once=True)
                raise
            if isinstance(error, APIError) and error.code not in UNKNOWN:
                if not unknown and error.code in ('Forbidden', 'Forbidden.RAM', 'InvalidAutoReleaseTime.Malformed',
                                                  'InvalidLaunchTemplateId.NotFound'):
                    oss.put(root + '/refusal.json', encode({'code': error.code}), write_once=True)
                raise
            identifier = find_claim(config, ecs, opening)
            if identifier:
                return identifier
            unknown += 1
            if unknown >= 2 or now() >= stop:
                raise APIError('CreateOutcomeUnknown', 'recover the existing attempt using its original token') from error



def allocate(config, ecs, oss, opening, timeline, now, sleep):
    root = attempt_root(config, opening)
    saved = optional(oss, root + '/instance.json')
    if not saved:
        refusal = optional(oss, root + '/refusal.json')
        if refusal:
            raise APIError(refusal['code'], 'fixed launch request was refused')
        launch = validate_launch(config, ecs, oss, opening)
        oss.put(root + '/template.json', encode(launch), write_once=True)
        if 'disk_owner' in opening:
            if parse_time(opening['auto_release']) < now() + timedelta(minutes=30) and not dev_disk.original(config, oss, opening):
                raise ValueError('insufficient time to create a work disk before auto release')
            dev_disk.ensure(config, ecs, oss, opening, timeline.observer, now, sleep)
        identifier = find_claim(config, ecs, opening)
        if not identifier:
            if 'disk_owner' in opening and dev_disk.disposition(config, ecs, oss, opening)['state'] != 'retained':
                identifier = find_claim(config, ecs, opening)
                if not identifier:
                    raise ValueError('original disk is not available for new compute')
        if not identifier:
            if parse_time(opening['auto_release']) < now() + timedelta(minutes=30):
                raise ValueError('insufficient time for a new allocation before the immutable auto release')
            template = opening['template']
            params = {'RegionId': opening['region'], 'LaunchTemplateId': template['id'],
                      'LaunchTemplateVersion': str(template['version']), 'InstanceChargeType': 'PostPaid',
                      **launch_parameters(opening), 'Amount': 1, 'ClientToken': opening['token'], 'Tag': tag_query(opening['tags']),
                      'AutoReleaseTime': opening['auto_release']}
            claimant = elect(oss, root + '/allocation.json', {'state': 'issued', 'controller': timeline.observer, 'token': opening['token']})
            if claimant['state'] != 'issued':
                raise ValueError('allocation was closed before submission')
            identifier = submit_original(config, ecs, oss, opening, params, claimant, timeline, now, sleep)
        saved = elect(oss, root + '/instance.json', {'instance_id': identifier})
        if saved['instance_id'] != identifier:
            raise ValueError('competing allocation returned a different instance ID')
    identifier = saved['instance_id']
    instance = wait_running(config, instance_plan(opening), ecs, identifier, opening['template']['image_id'],
                            now=now, sleep=sleep)
    if instance.get('InstanceId') != identifier:
        raise ValueError('running instance identity mismatch')
    oss.put(root + '/seen.json', encode({'instance_id': identifier}), write_once=True)
    timeline.mark('running')
    if 'Tapi' in timeline.marks and optional(oss, root + '/allocation-peer.json'):
        timeline.allocation_observation = 'concurrent_submission'
    check_role(ecs, opening, identifier)
    bound = opening.get('image_binding')
    if 'compute_zone' in opening:
        from .dev_storage import original_disks
        launch = optional(oss, root + '/template.json')['launch']
        dev_disk.validate_instance(instance, opening, launch)
        disk_id = (dev_disk.attach(config, ecs, oss, opening, identifier, now, sleep)
                   if 'disk_owner' in opening else None)
        disks = original_disks(config, ecs, identifier, work_disk=True)
        dev_disk.verify_attached(opening, disks, disk_id)
        receipt = {'instance_id': identifier, 'disks': disks, 'disk_id': disk_id}
        if bound:
            receipt['binding_sha256'] = image_binding.digest(bound)
        oss.put(root + '/running-disks.json', encode(receipt), write_once=True)
    elif bound or 'work_disk' in opening:
        if bound and instance.get('InstanceType') != bound['instance_type']:
            raise ValueError('actual instance type differs from its qualified numeric hardware template')
        from .dev_storage import original_disks
        disks = original_disks(config, ecs, identifier, work_disk='work_disk' in opening)
        disk_receipt = {'instance_id': identifier, 'disks': disks}
        if bound:
            image_binding.verify_attached(bound, disks, selected_work_disk=opening.get('work_disk'))
            disk_receipt['binding_sha256'] = image_binding.digest(bound)
        else:
            image_binding.verify_work_disk(opening['work_disk'], disks)
        if 'work_disk' in opening:
            disk_receipt['work_disk'] = opening['work_disk']
        oss.put(root + '/running-disks.json', encode(disk_receipt), write_once=True)
    overrides = opening['launch_overrides']
    if 'security_group_id' in overrides and overrides['security_group_id'] not in instance.get('SecurityGroupIds', {}).get('SecurityGroupId', []):
        raise ValueError('running instance security group differs from its explicit binding')
    if 'vswitch_id' in overrides and instance.get('VpcAttributes', {}).get('VSwitchId') != overrides['vswitch_id']:
        raise ValueError('running instance vSwitch differs from its explicit binding')
    if 'key_pair_name' in overrides and instance.get('KeyPairName') != overrides['key_pair_name']:
        raise ValueError('running instance SSH key pair differs from its explicit binding')
    fields = ('InstanceId', 'ImageId', 'InstanceType', 'Cpu', 'Memory', 'RegionId', 'ZoneId',
              'InstanceChargeType', 'SpotStrategy', 'AutoReleaseTime', 'SecurityGroupIds', 'VpcAttributes', 'KeyPairName')
    facts = {k: instance[k] for k in fields if k in instance}
    elect(oss, root + '/running.json', {**facts, 'RamRoleName': opening['role_name']})
    return instance
