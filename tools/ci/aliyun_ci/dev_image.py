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

"""Capture a dedicated Ubuntu development image, then qualify it on a fresh instance."""
from __future__ import annotations

import hashlib
import io
import json
from pathlib import Path
import re
import shlex
import subprocess
import tarfile
import time

from . import dev_cloud as cloud
from .config import validate_config
from .dev_task import close_dev, run_dev
from .dev_timing import Timeline
from .dev_transport import SSHGuest, preparation_archive
from .image import run_command, wait_stopped
from .lifecycle import UNKNOWN, delete_exact, tag_query
from .plan import parse_time
from .ports import APIError


def add_commands(sub):
    image = sub.add_parser('dev-image', help='Maintain a qualified Ubuntu 24.04 development image')
    commands = image.add_subparsers(dest='image_action', required=True)
    bake = commands.add_parser('build', help='Capture a clean image using the pinned cold template')
    bake.add_argument('--build-id', required=True, help='Stable name used to recover this one image capture')
    qualify = commands.add_parser('qualify', help='Publish a captured image after a fresh native OSS SQL run')
    qualify.add_argument('--image-id', required=True)
    qualify.add_argument('--source', required=True, type=Path)
    qualify.add_argument('--sha', required=True)
    for cmd in (bake, qualify):
        cmd.add_argument('--evidence-root', type=Path)


def execute(config, args):
    from .sdk import adapters
    services = adapters(config)
    if config['template']['mode'] != 'cold':
        raise ValueError('image maintenance requires the fixed original cold deployment')
    options = {'evidence_root': args.evidence_root}
    if args.image_action == 'build':
        value = build(config, services['ecs'], services['oss'], build_id=args.build_id, **options)
    else:
        value = qualify(config, services['ecs'], services['oss'], image_id=args.image_id,
                        source=args.source, sha=args.sha, **options)
    return value, 0


def image_root(config, image_id):
    if not re.fullmatch(r'm-[a-zA-Z0-9-]+', image_id):
        raise ValueError('expected an exact custom ECS image ID')
    return f"{config['oss']['prefix']}/dev-images/{image_id}"


def get_version(ecs, region, template, version):
    reply = ecs.call('DescribeLaunchTemplateVersions', RegionId=region, LaunchTemplateId=template,
                     LaunchTemplateVersion=[version])
    rows = reply['LaunchTemplateVersionSets']['LaunchTemplateVersionSet']
    if len(rows) != 1 or rows[0]['LaunchTemplateId'] != template or rows[0]['VersionNumber'] != version:
        raise ValueError('unexpected development launch template version')
    return rows[0]['LaunchTemplateData']


def guest_bake(guest, archive, opening, timeline, oss, key):
    work = '/run/novarocks-dev-bake-' + opening['token'][:24]
    user, home = opening['ssh']['user'], opening['ssh']['home']
    guest._cloud(shlex.join(['bash', '-ec', '''
test "$(findmnt -n -o FSTYPE -T /run)" = tmpfs
install -d -m 0755 -o root -g root "$1"
install -d -m 0700 -o "$2" "$1/upload"
''', 'builder', work, user]), 'builder-tmpfs')
    digest = guest._upload(work + '/upload', 'preparation.tar.gz', archive)
    prepare = r'''set -eu
base=$1
exec 9>"$base/bake.lock"
flock -x 9
if test -f /opt/novarocks-dev/image.json; then exit 0; fi
if test ! -d "$base/source"; then
  archive=$(mktemp "$base/.source-archive.XXXXXXXX")
  root=$(mktemp -d "$base/.source-tree.XXXXXXXX")
  trap 'rm -f "$archive"; rm -rf "$root"' EXIT
  runuser -u "$2" -- cat "$base/upload/preparation.tar.gz" > "$archive"
  test "$(sha256sum "$archive" | cut -d" " -f1)" = "$3"
  tar --no-same-owner --no-same-permissions -xzf "$archive" -C "$root"
  chmod -R a+rX,go-w "$root"
  chmod 0755 "$root"
  mv -T "$root" "$base/source"
fi
touch "$base/bake.log"
chmod 0644 "$base/bake.log"
/usr/bin/python3 -I "$base/source/tools/ci/aliyun_ci/image/dev-bake.py" prepare --source "$base/source" \
  --user "$2" --sha "$4" --home "$5" >> "$base/bake.log" 2>&1
'''
    try:
        guest._cloud(shlex.join(['bash', '-ec', prepare, 'builder', work, user, digest,
                                 opening['preparation_sha'], home]), 'builder-prepare')
    finally:
        log = guest._run(['bash', '-ec', 'if test -r "$1"; then cat "$1"; fi', 'read-log', work + '/bake.log'])
        (timeline.directory / 'bake.log').write_bytes(log)
        digest_log = hashlib.sha256(log).hexdigest()
        log_key = key + '/logs/' + digest_log + '.log'
        oss.put(log_key, log, write_once=True)
    result = json.loads(guest._run(['cat', '/opt/novarocks-dev/image.json']))
    if (result['preparation_sha'] != opening['preparation_sha'] or result['user'] != user or result['home'] != home
            or result['architecture'] != 'x86_64' or result['os'] != 'ubuntu-24.04'):
        raise ValueError('builder returned inconsistent preparation facts')
    return {**result, 'log': {'key': log_key, 'sha256': digest_log}}


def capture_disks(mappings, attached):
    if len(attached) != len(mappings) or not attached:
        raise ValueError('custom image does not include every expected cloud disk')
    facts = []
    for disk in attached:
        matches = [m for m in mappings if m.get('Device') == disk['Device']]
        if len(matches) != 1 or not matches[0].get('SnapshotId') or int(matches[0]['Size']) != disk['Size']:
            raise ValueError('captured snapshot device or size differs from its original disk')
        facts.append({**disk, 'SnapshotId': matches[0]['SnapshotId']})
    return facts


def identify_capture(ecs, opening, name):
    response = ecs.call('DescribeImages', RegionId=opening['region'], ImageOwnerAlias='self',
                        ImageName=name, Tag=tag_query(opening['tags']), Status='ALL')
    rows = response['Images']['Image']
    if not rows:
        return None
    if (len(rows) != 1 or rows[0]['ImageName'] != name or rows[0]['ImageOwnerAlias'] != 'self'
            or not re.fullmatch(r'm-[a-zA-Z0-9-]+', rows[0]['ImageId'])):
        raise ValueError('custom image lookup did not identify one original capture')
    return rows[0]['ImageId']


def create_capture(config, ecs, oss, opening, instance_id, key, now, sleep):
    """Resume one original token and keep its builder while a create response is uncertain."""
    region = config['region']
    token = hashlib.sha256(('capture-' + opening['token']).encode()).hexdigest()
    name = 'novarocks-dev-' + opening['token'][:24]
    intent = {'instance_id': instance_id, 'image_name': name, 'token': token}
    oss.put(key + '/capture-intent.json', cloud.encode(intent), write_once=True)
    image = identify_capture(ecs, opening, name)
    if not image:
        instance = cloud.exact(config, ecs, opening, instance_id)
        if not instance:
            raise ValueError('original builder is absent and its capture is unconfirmed')
        state = instance['Status']
        if state == 'Running':
            try:
                ecs.call('StopInstance', RegionId=region, InstanceId=instance_id, ForceStop=False)
            except APIError as error:
                if error.code not in UNKNOWN | {'IncorrectInstanceStatus'}:
                    raise
        elif state not in ('Stopping', 'Stopped'):
            raise ValueError('unexpected original builder status before capture: ' + state)
        if state != 'Stopped':
            wait_stopped(config, cloud.instance_plan(opening), ecs, instance_id, now=now, sleep=sleep)
        if now() >= parse_time(opening['deadline']):
            raise TimeoutError('original deadline passed before image creation')
        try:
            response = ecs.call('CreateImage', RegionId=region, InstanceId=instance_id, ClientToken=token,
                                ImageName=name, Tag=tag_query(opening['tags']))
            image = response.get('ImageId')
            if not isinstance(image, str) or not re.fullmatch(r'm-[a-zA-Z0-9-]+', image):
                raise APIError('TransportUnknown', 'CreateImage returned no identifiable custom image')
        except (APIError, ConnectionError, TimeoutError) as error:
            if isinstance(error, APIError) and error.code not in UNKNOWN:
                raise
            image = identify_capture(ecs, opening, name)
            if not image:
                raise APIError('ImageCreationOutcomeUnknown', 'retry the original image build ID') from error
    receipt = {**intent, 'image_id': image}
    oss.put(key + '/create-image.json', cloud.encode(receipt), write_once=True)
    return receipt


def capture(config, ecs, oss, opening, instance_id, disks, key, now, sleep):
    creation = cloud.optional(oss, key + '/create-image.json')
    if not creation:
        creation = create_capture(config, ecs, oss, opening, instance_id, key, now, sleep)
    if creation['instance_id'] != instance_id:
        raise ValueError('recorded capture refers to a different builder')
    image = creation['image_id']
    while now() < parse_time(opening['deadline']):
        reply = ecs.call('DescribeImages', RegionId=config['region'], ImageId=image,
                         ImageOwnerAlias='self', Tag=tag_query(opening['tags']), Status='ALL')
        rows = reply['Images']['Image']
        if rows:
            if len(rows) != 1 or rows[0]['ImageId'] != image:
                raise ValueError('custom image readback identity differs')
            if rows[0]['Status'] == 'Available':
                if rows[0]['Architecture'] != 'x86_64' or rows[0]['ImageOwnerAlias'] != 'self':
                    raise ValueError('custom image architecture or owner differs')
                mappings = rows[0]['DiskDeviceMappings']['DiskDeviceMapping']
                return image, capture_disks(mappings, disks)
            if rows[0]['Status'] not in ('Creating', 'Waiting'):
                raise RuntimeError('image capture ended in ' + rows[0]['Status'])
        sleep(4)
    raise TimeoutError('image capture had not settled before the original deadline')


def build(config, ecs, oss, *, build_id, evidence_root=None, now=cloud.utcnow, sleep=time.sleep):
    from .dev_storage import original_disks
    if not re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9_-]{0,79}', build_id):
        raise ValueError('invalid stable image build ID')
    key = f"{config['oss']['prefix']}/dev-image-builds/{config['deployment_id']}/{build_id}"
    # A retry of a captured or failed attempt never starts a second paid builder.
    published = cloud.optional(oss, key + '/captured.json')
    if published:
        if (published['region'] != config['region'] or published['source_template'] != config['template']
                or published['preparation_sha'] != config['preparation_sha']
                or published['base_image_id'] != config['base_image_id']):
            raise ValueError('build ID already names another original capture')
        return published
    task = 'bake-' + build_id
    existing, closed = cloud.latest(config, oss, task)
    timeline = Timeline(evidence_root or Path.cwd() / 'logs/experiments/dev-images' / build_id)
    opening = existing or cloud.open_attempt(config, oss, task, False, now, builder=True)
    if (opening['purpose'] != 'image-builder' or opening['template'] != config['template']
            or opening['preparation_sha'] != config['preparation_sha'] or opening['template']['mode'] != 'cold'
            or opening['role_name'] != config['instance_ram_role'] or opening['base_image_id'] != config['base_image_id']):
        raise ValueError('original image builder has a different immutable selection')
    attempt = cloud.attempt_root(config, opening)
    original = cloud.elect(oss, key + '/build-observer.json', {'observer': timeline.observer})
    saved = cloud.optional(oss, attempt + '/instance.json')
    identifier = saved['instance_id'] if saved else None
    creation = cloud.optional(oss, key + '/create-image.json')
    receipt = (cloud.optional(oss, image_root(config, creation['image_id']) + '/candidate.json')
               if creation else None)
    if closed and not receipt:
        raise ValueError('original builder was released without a capture; use a fresh build ID')

    def release_builder():
        delete_exact(config, ecs, identifier, opening['tags'], deadline=opening['auto_release'], now=now, sleep=sleep)
        oss.put(attempt + '/closed.json', cloud.encode({
            'task': task, 'instance_id': identifier, 'compute': 'released'}), write_once=True)

    if not receipt:
        try:
            prepared = cloud.optional(oss, key + '/prepared.json')
            if not prepared:
                archive = preparation_archive(config['preparation_sha'], timeline.directory)
                instance = cloud.allocate(config, ecs, oss, opening, timeline, now, sleep)
                identifier = instance['InstanceId']
                guest = SSHGuest(config, ecs, opening, instance, timeline.directory, timeline, now, sleep)
                facts = guest_bake(guest, archive, opening, timeline, oss, key)
                disks = original_disks(config, ecs, identifier)
                prepared = cloud.elect(oss, key + '/prepared.json', {
                    'instance_id': identifier, 'facts': facts, 'disks': disks})
            if not identifier or prepared['instance_id'] != identifier:
                raise ValueError('prepared image inputs belong to a different builder')
            seal = {'instance_id': identifier, 'preparation_sha': opening['preparation_sha']}
            sealed = cloud.optional(oss, key + '/sealed.json')
            if sealed is None:
                instance = cloud.exact(config, ecs, opening, identifier)
                if not instance or instance['Status'] != 'Running':
                    raise ValueError('original builder must be running to confirm its final seal')
                work = '/run/novarocks-dev-bake-' + opening['token'][:24]
                script = shlex.join(['flock', '-x', work + '/bake.lock', '/usr/bin/python3', '-I',
                                     work + '/source/tools/ci/aliyun_ci/image/dev-bake.py',
                                     'seal', '--user', opening['ssh']['user']])
                run_command(config, cloud.instance_plan(opening), ecs, identifier, script, now=now, sleep=sleep)
                oss.put(key + '/sealed.json', cloud.encode(seal), write_once=True)
            elif sealed != seal:
                raise ValueError('original image seal belongs to a different builder')
            image, mapping = capture(config, ecs, oss, opening, identifier, prepared['disks'], key, now, sleep)
            receipt = {**prepared['facts'], 'schema': 1, 'image_id': image, 'region': config['region'],
                       'base_image_id': opening['base_image_id'], 'source_template': opening['template'],
                       'builder_instance_id': identifier, 'disks': mapping, 'build_id': build_id}
            oss.put(image_root(config, image) + '/candidate.json', cloud.encode(receipt), write_once=True)
        except Exception as error:
            cause = error.code if isinstance(error, APIError) else type(error).__name__
            oss.put(key + '/failures/' + timeline.observer + '.json',
                    cloud.encode({'instance_id': identifier, 'error': cause}), write_once=True)
            # Neither a disconnected observer nor an unresolved asynchronous capture
            # establishes failure. Its original token, disk set and auto-release remain valid.
            if (identifier and isinstance(error, (ValueError, subprocess.CalledProcessError))
                    and not cloud.optional(oss, key + '/capture-intent.json')):
                release_builder()
            raise
    if (receipt['builder_instance_id'] != identifier or receipt['build_id'] != build_id
            or receipt['preparation_sha'] != opening['preparation_sha']):
        raise ValueError('recorded image candidate belongs to a different original build')
    if not closed:
        release_builder()
    elif closed['instance_id'] != identifier or closed['compute'] != 'released':
        raise ValueError('release of the recorded image builder is unconfirmed')
    timeline.mark('builder_released')
    seconds = ((timeline.marks['builder_released']['monotonic_ns'] - timeline.marks['T0']['monotonic_ns']) / 1e9
               if original['observer'] == timeline.observer else 'NOT_MEASURED')
    value = {**receipt, 'compute': 'released', 'builder_seconds': seconds}
    return cloud.elect(oss, key + '/captured.json', value)


def warm_parameters(source, candidate):
    """Copy the operator's instance configuration and bind the exact captured data snapshots."""
    nested = {'DataDisks': ('DataDisk','DataDisk'), 'Tags': ('Tag','Tag'),
              'NetworkInterfaces': ('NetworkInterface','NetworkInterface'),
              'SecurityGroupIds': ('SecurityGroupIds','SecurityGroupId')}
    parameters = {}
    for key, value in source.items():
        if value in ('', None, [], {}):
            continue
        if key in nested:
            field, item = nested[key]
            value = value.get(item, []) if isinstance(value, dict) else value
            if value:
                parameters[field] = [dict(v) if isinstance(v,dict) else v for v in value]
        else:
            parameters[key] = value
    disks = [d for d in candidate['disks'] if d['Type'] == 'data']
    chosen = parameters.get('DataDisk', [])
    if len(chosen) != len(disks):
        raise ValueError('captured data disk count differs from the original template')
    for requested in chosen:
        matches = [d for d in disks if (not requested.get('Device') or requested['Device'] == d['Device'])
                   and requested['Size'] == d['Size'] and requested['Category'] == d['Category']]
        if len(matches) != 1 or not matches[0].get('SnapshotId'):
            raise ValueError('data snapshot could not be bound to its original template disk')
        original = matches[0]
        requested.update(Device=original['Device'], SnapshotId=original['SnapshotId'])
        disks.remove(original)
    parameters.update(ImageId=candidate['image_id'], ImageOwnerAlias='self')
    return parameters


def template_version_by_description(ecs, region, identifier, description):
    version = None
    page = 1
    seen = 0
    while True:
        reply = ecs.call('DescribeLaunchTemplateVersions', RegionId=region, LaunchTemplateId=identifier,
                         PageSize=50, PageNumber=page, DetailFlag=False)
        rows = reply['LaunchTemplateVersionSets']['LaunchTemplateVersionSet']
        for row in rows:
            if row['LaunchTemplateId'] != identifier:
                raise ValueError('version search returned a different launch template')
            if row.get('VersionDescription') == description:
                if version is not None:
                    raise ValueError('multiple template versions claim this custom image capture')
                version = row['VersionNumber']
        seen += len(rows)
        if seen >= int(reply['TotalCount']):
            return version
        if not rows:
            raise ValueError('incomplete launch template version inventory')
        page += 1


def target_version(config, ecs, oss, candidate, observer):
    template = candidate['source_template']
    region, identifier = config['region'], template['id']
    key = image_root(config, candidate['image_id']) + '/template'
    source = get_version(ecs, region, identifier, template['version'])
    desired = warm_parameters(source, candidate)
    marker = 'novarocks-dev-' + hashlib.sha256(cloud.encode([template, candidate['image_id']])).hexdigest()[:32]
    recorded = cloud.optional(oss, key + '.json')
    if recorded:
        version = recorded['version']
    else:
        intent = cloud.elect(oss, key + '-intent.json', {'observer': observer, 'description': marker})
        if intent['description'] != marker:
            raise ValueError('warm template publication differs from its original intent')
        version = template_version_by_description(ecs, region, identifier, marker)
        if version is None and intent['observer'] == observer:
            result = ecs.call('CreateLaunchTemplateVersion', RegionId=region, LaunchTemplateId=identifier,
                              VersionDescription=marker, **desired)
            version = result['LaunchTemplateVersionNumber']
        elif version is None:
            raise RuntimeError('original warm template creation is unresolved; inspect its version description')
    if type(version) is not int or version < 1:
        raise ValueError('cloud did not return a numeric development template version')
    reloaded = get_version(ecs,region,identifier,version)
    comparisons = ('ImageId','InstanceType','ZoneId','VSwitchId','SystemDisk.Size','SystemDisk.Category',
                   'SystemDisk.PerformanceLevel','SpotStrategy','SpotDuration','InternetMaxBandwidthOut')
    if any(reloaded.get(k) != desired.get(k) for k in comparisons):
        raise ValueError('published template hardware, disk or image differs from the original selection')
    actual_disks = (reloaded.get('DataDisks') or {}).get('DataDisk',[])
    if len(actual_disks) != len(desired.get('DataDisk', [])):
        raise ValueError('published template has an unexpected number of data disks')
    for active, expected in zip(actual_disks, desired.get('DataDisk',[])):
        if any(active.get(k) != v for k,v in expected.items()):
            raise ValueError('published template would not restore the original cloud disk')
    selected = {'id': identifier,'version': version,'image_id': candidate['image_id'],'mode':'prebaked'}
    return cloud.elect(oss, key + '.json', selected)


def qualification_proof(archive, candidate, run):
    if hashlib.sha256(archive).hexdigest() != run['evidence']['sha256']:
        raise ValueError('qualification archive no longer matches its original readback')
    with tarfile.open(fileobj=io.BytesIO(archive),mode='r:gz') as source:
        def obj(member):
            return json.load(source.extractfile(member))
        request, end, reuse, probe = map(obj, ('request.json','end.json','image-reuse.json','sdk-probe.json'))
        if (request['qualify'] is not True or request['image_id'] != candidate['image_id']
                or request['sha'] != run['sha'] or request['preparation_sha'] != candidate['preparation_sha']
                or request['instance_id'] != run['instance_id'] or request['image_mode'] != 'prebaked'
                or run['instance_id'] == candidate['builder_instance_id'] or run.get('passed') is not True
                or end['exit_code'] != 0 or end['sdk_probe'] != 'passed' or end['sql'] != 'passed'
                or end['cleanup'] != 'passed' or end['writers_exited'] is not True
                or run['archive'] != 'verified'):
            raise ValueError('fresh-instance qualification lacks its original terminal evidence')
        if (reuse['images'] != {name: ref['id'] for name,ref in candidate['images'].items()}
                or any(reuse.get(k) != candidate.get(k) for k in ('sdk_python','uid','gid','home'))):
            raise ValueError('the qualification instance did not reuse the captured image inputs')
        if (probe['uri'] != request['qualification_probe_uri'] or not re.fullmatch('[0-9a-f]{64}', probe['sha256'])
                or not all(probe[k].get('ok') is True for k in ('put','get','delete','stat'))
                or probe['stat']['status'] != 404 or probe['stat']['exists'] is not False):
            raise ValueError('qualified SDK did not complete the original object round trip and deletion')
        with source.extractfile('workload.log') as logs:
            if any(line.startswith(b'NOVA_FIXTURE_INPUT ') for line in logs):
                raise ValueError('qualification performed input repairs on a fresh prebaked image')
    return {'instance_id': run['instance_id'],'candidate_sha': run['sha'],'archive': run['evidence'],
            'sql': end['sql'],'sdk_probe': end['sdk_probe'],'cleanup': end['cleanup']}


def qualify(config, ecs, oss, *, image_id, source, sha, evidence_root=None):
    local = evidence_root or Path.cwd() / 'logs/experiments/dev-images' / image_id
    timeline = Timeline(local)
    root = image_root(config, image_id)
    candidate = cloud.optional(oss,root + '/candidate.json')
    if (not candidate or candidate.get('region') != config['region'] or candidate.get('image_id') != image_id
            or candidate.get('base_image_id') != config['base_image_id']
            or candidate.get('source_template') != config['template']
            or candidate.get('preparation_sha') != config['preparation_sha']):
        raise ValueError('image has no matching original capture in the trusted control bucket')
    captured = cloud.optional(oss, f"{config['oss']['prefix']}/dev-image-builds/{config['deployment_id']}/{candidate['build_id']}/captured.json")
    if not captured or captured['image_id'] != image_id or captured.get('compute') != 'released':
        raise ValueError('original image builder release is unconfirmed')
    release = cloud.optional(oss,root + '/qualified.json')
    if release:
        if release['qualification']['candidate_sha'] != sha:
            raise ValueError('image already has a qualified release for a different verification commit')
        return release
    selected = target_version(config,ecs,oss,candidate,timeline.observer)
    warm = validate_config({**config.data,'template':selected})
    task = 'qualify-' + image_id
    previous = cloud.optional(oss,root + '/qualification-proof.json')
    if previous and previous['candidate_sha'] != sha:
        raise ValueError('original image qualification targets a different commit')
    if not previous:
        try:
            run = run_dev(warm,ecs,oss,task=task,source=source,sha=sha,test='oss-smoke',
                          qualify=True,evidence_root=local)
            proof = qualification_proof(oss.get(run['evidence']['key']),candidate,run)
            previous = cloud.elect(oss,root + '/qualification-proof.json',proof)
        finally:
            closed = close_dev(warm,ecs,oss,task=task,evidence_root=local)
    else:
        closed = close_dev(warm,ecs,oss,task=task,evidence_root=local)
    if (closed.get('compute') != 'released' or closed.get('instance_id') != previous['instance_id']
            or closed.get('archive') != 'verified'):
        raise ValueError('fresh qualification instance release or archived round is unconfirmed')
    release = {'schema':1,'region':config['region'],'image_id':image_id,'base_image_id':candidate['base_image_id'],
               'preparation_sha':candidate['preparation_sha'],'template_id':selected['id'],
               'template_version':selected['version'],'qualification':{**previous,'compute':'released'}}
    # This is the first record accepted by normal warm dev-run.
    return cloud.elect(oss,root + '/qualified.json',release)
