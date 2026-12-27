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
from . import dev_image_binding as binding
from .dev_image_binding import image_root
from .config import validate_config
from .dev_task import close_dev, run_dev
from .dev_timing import Timeline, check_identity, first_query
from .dev_transport import AssistantRestarted, SSHGuest, guest_connection, preparation_archive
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
    imported = commands.add_parser('register-import', help='Register an existing self-owned Canonical image import')
    imported.add_argument('--candidate', type=Path, required=True)
    for cmd in (bake, qualify):
        cmd.add_argument('--evidence-root', type=Path)


def execute(config, args):
    from .sdk import adapters
    services = adapters(config)
    if args.image_action == 'register-import':
        value = register_import(config, services['ecs'], services['oss'], json.loads(args.candidate.read_text()))
        return value, 0
    if config['template']['mode'] != 'cold':
        raise ValueError('image build and qualification select a fixed numeric target from a cold deployment')
    options = {'evidence_root': args.evidence_root}
    if args.image_action == 'build':
        value = build(config, services['ecs'], services['oss'], build_id=args.build_id, **options)
    else:
        value = qualify(config, services['ecs'], services['oss'], image_id=args.image_id,
                        source=args.source, sha=args.sha, **options)
    return value, 0


def get_version(ecs, region, template, version):
    reply = ecs.call('DescribeLaunchTemplateVersions', RegionId=region, LaunchTemplateId=template,
                     LaunchTemplateVersion=[version])
    rows = reply['LaunchTemplateVersionSets']['LaunchTemplateVersionSet']
    if len(rows) != 1 or rows[0]['LaunchTemplateId'] != template or rows[0]['VersionNumber'] != version:
        raise ValueError('unexpected development launch template version')
    return rows[0]['LaunchTemplateData']


class BakeFailed(ValueError):
    """The original systemd unit itself reported failure."""


def observe_bake(guest, unit, deadline):
    # Only systemd owns the long-running job. Reconnecting must never restart it.
    while guest.now() < parse_time(deadline):
        try:
            raw = guest._run(['systemctl', 'show', '--property=LoadState,ActiveState,SubState,Result,ExecMainStatus',
                              unit])
        except subprocess.CalledProcessError as error:
            raise RuntimeError('original bake unit could not be observed') from error
        fields = dict(line.split('=', 1) for line in raw.decode().splitlines() if '=' in line)
        if fields.get('LoadState') != 'loaded':
            raise RuntimeError('original bake unit status is unknown')
        if fields.get('ActiveState') == 'failed':
            raise BakeFailed('image preparation failed: ' + fields.get('Result', 'unknown'))
        if (fields.get('ActiveState') == 'active' and fields.get('SubState') == 'exited'
                and fields.get('Result') == 'success' and fields.get('ExecMainStatus') == '0'):
            return
        guest.sleep(5)
    raise TimeoutError('original image preparation exceeded its work deadline')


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
if test "$(systemctl show --value -p LoadState "$6")" = loaded; then exit 0; fi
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
systemd-run --unit="$6" --property=Type=exec --property=RemainAfterExit=yes \
  --property="RuntimeMaxSec=$7" --property="StandardOutput=append:$base/bake.log" \
  --property=StandardError=inherit -- /usr/bin/flock -x "$base/bake.lock" \
  /usr/bin/python3 -I "$base/source/tools/ci/aliyun_ci/image/dev-bake.py" prepare --source "$base/source" \
  --user "$2" --sha "$4" --home "$5"
'''
    unit = Path(work).name + '.service'
    seconds = int((parse_time(opening['deadline']) - guest.now()).total_seconds())
    if seconds <= 0:
        raise TimeoutError('original builder work deadline expired')
    try:
        try:
            guest._cloud(shlex.join(['bash', '-ec', prepare, 'builder', work, user, digest,
                                     opening['preparation_sha'], home, unit, str(seconds)]), 'builder-prepare')
        except AssistantRestarted:
            timeline.mark('builder_dispatch_interrupted')
        observe_bake(guest, unit, opening['deadline'])
    finally:
        path = work + '/bake.log'
        try:
            readable = guest._run(['sh', '-c', 'if test -r "$1"; then printf yes; fi', 'read-log', path])
            log = guest.read_file(path) if readable == b'yes' else b''
        except subprocess.CalledProcessError as error:
            raise RuntimeError('builder log observation interrupted') from error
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


def system_snapshot(ecs, oss, opening, disk, key, name, now, sleep):
    """Resume the snapshot of the sealed builder's system disk before creating the image."""
    region = opening['region']
    snapshot_name = name + '-system'
    params = dict(DiskId=disk['DiskId'], SnapshotName=snapshot_name, Tag=tag_query(opening['tags']))
    saved_key = key + '/system-snapshot.json'
    saved = cloud.optional(oss, saved_key)
    snapshot_id = saved['snapshot_id'] if saved else None
    if saved and saved['disk_id'] != disk['DiskId']:
        raise ValueError('original snapshot belongs to another builder disk')
    while now() < parse_time(opening['deadline']):
        reply = ecs.call('DescribeSnapshots', RegionId=region, **params)
        rows = reply['Snapshots']['Snapshot']
        if len(rows) != int(reply['TotalCount']) or len(rows) > 1:
            raise ValueError('could not identify one original system snapshot')
        if rows:
            row = rows[0]
            if (row['SourceDiskId'] != disk['DiskId'] or row['SourceDiskType'] != 'system'
                    or int(row['SourceDiskSize']) != disk['Size'] or row['SnapshotName'] != snapshot_name
                    or (snapshot_id and row['SnapshotId'] != snapshot_id)):
                raise ValueError('system snapshot differs from the sealed builder disk')
            snapshot_id = row['SnapshotId']
        elif not snapshot_id:
            token = hashlib.sha256(('system-snapshot-' + opening['token']).encode()).hexdigest()
            snapshot_id = ecs.call('CreateSnapshot', RegionId=region, ClientToken=token, **params).get('SnapshotId')
        if not re.fullmatch(r's-[a-zA-Z0-9-]+', str(snapshot_id)):
            raise ValueError('snapshot service did not identify the original system snapshot')
        if saved is None:
            saved = {'disk_id': disk['DiskId'], 'snapshot_id': snapshot_id}
            oss.put(saved_key, cloud.encode(saved), write_once=True)
        if rows:
            if row['Status'] == 'accomplished':
                return snapshot_id
            if row['Status'] != 'progressing':
                raise RuntimeError('system snapshot ended in ' + row['Status'])
        sleep(4)
    raise TimeoutError('system snapshot did not finish before the original deadline')


def create_capture(config, ecs, oss, opening, instance_id, disks, key, now, sleep):
    """Resume one original token and keep its builder while a create response is uncertain."""
    region = config['region']
    token = hashlib.sha256(('capture-' + opening['token']).encode()).hexdigest()
    name = 'novarocks-dev-' + opening['token'][:24]
    intent = {'instance_id': instance_id, 'image_name': name, 'token': token}
    system_only = opening.get('storage_layout') == 'system-tools'
    if system_only:
        if len(disks) != 1 or disks[0]['Type'] != 'system':
            raise ValueError('the development image must capture exactly its prepared system disk')
        intent['system_disk_id'] = disks[0]['DiskId']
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
        source = {'InstanceId': instance_id}
        if system_only:
            source = {'SnapshotId': system_snapshot(ecs, oss, opening, disks[0], key, name, now, sleep)}
        try:
            response = ecs.call('CreateImage', RegionId=region, **source, ClientToken=token,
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
        creation = create_capture(config, ecs, oss, opening, instance_id, disks, key, now, sleep)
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
                if opening.get('storage_layout') == 'system-tools':
                    original = cloud.optional(oss, key + '/system-snapshot.json')
                    if (not original or original['disk_id'] != disks[0]['DiskId'] or len(mappings) != 1
                            or mappings[0].get('SnapshotId') != original['snapshot_id']):
                        raise ValueError('custom image does not reference the sealed system snapshot')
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
        instance = cloud.exact(config, ecs, opening, identifier, ownership_only=True)
        if instance and instance['Status'] != 'Stopped':
            if instance['Status'] == 'Running':
                ecs.call('StopInstance', RegionId=opening['region'], InstanceId=identifier, ForceStop=False)
            elif instance['Status'] != 'Stopping':
                raise ValueError('builder cannot be released before normal shutdown')
            wait_stopped(config, cloud.instance_plan(opening), ecs, identifier, now=now, sleep=sleep)
        delete_exact(config, ecs, identifier, opening['tags'], deadline=opening['auto_release'],
                     now=now, sleep=sleep, force=False)
        oss.put(attempt + '/closed.json', cloud.encode({
            'task': task, 'instance_id': identifier, 'compute': 'released'}), write_once=True)

    if not receipt:
        try:
            prepared = cloud.optional(oss, key + '/prepared.json')
            if not prepared:
                archive = preparation_archive(config['preparation_sha'], timeline.directory)
                instance = cloud.allocate(config, ecs, oss, opening, timeline, now, sleep)
                identifier = instance['InstanceId']
                with guest_connection(SSHGuest, config, ecs, opening, instance,
                                      timeline.directory, timeline, now, sleep) as guest:
                    facts = guest_bake(guest, archive, opening, timeline, oss, key)
                disks = original_disks(config, ecs, identifier)
                if opening.get('storage_layout') == 'system-tools':
                    if facts.get('storage_layout') != 'system-tools':
                        raise ValueError('builder did not install its reusable inputs on the system volume')
                    disks = [disk for disk in disks if disk['Type'] == 'system']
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
            if (identifier and isinstance(error, BakeFailed)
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


def check_build_profile(candidate):
    repo = Path(__file__).resolve().parents[3]
    source = subprocess.check_output(['git', '-C', repo, 'show',
                                      candidate['preparation_sha'] + ':tools/dev/profiles/aliyun-ubuntu24-amd64.json'])
    profile = json.loads(source)
    if type(candidate.get('cargo_build_jobs')) is not int or candidate['cargo_build_jobs'] != profile['cargo_build_jobs']:
        raise ValueError('image build parallelism differs from the pinned preparation profile')


def register_import(config, ecs, oss, candidate):
    """Register existing import evidence without taking ownership of its retained source instance."""
    root = image_root(config, candidate['image_id'])
    if (candidate.get('schema') != 1 or candidate['region'] != config['region']
            or candidate.get('preparation_sha') != config['preparation_sha']
            or candidate.get('os') != 'ubuntu-24.04' or candidate.get('architecture') != 'x86_64'
            or (candidate.get('user'), candidate.get('home')) != (config['ssh']['user'], config['ssh']['home'])
            or not re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9_-]{0,79}', candidate.get('build_id', ''))
            or any(type(candidate.get(k)) is not int or candidate[k] <= 0 for k in ('uid','gid','cargo_build_jobs'))
            or not all(candidate.get(k) for k in ('images','worker_swap','sdk_python','source_manual'))):
        raise ValueError('import candidate differs from the declared Ubuntu development environment')
    check_build_profile(candidate)
    mappings = binding.captured_image(ecs, config['region'], candidate)
    binding.verify_import(ecs, candidate, mappings)
    oss.put(root + '/candidate.json', cloud.encode(candidate), write_once=True)
    receipt = {'schema': 1, 'region': config['region'], 'image_id': candidate['image_id'],
               'candidate_sha256': binding.digest(candidate), 'import_task': candidate['source_manual']['task_id'],
               'source_instance_id': candidate['builder_instance_id'], 'compute': 'retained'}
    oss.put(root + '/imported.json', cloud.encode(receipt), write_once=True)
    return receipt


def target_version(config, ecs, oss, candidate):
    """Keep the selected numeric hardware template and publish only the image and disk binding."""
    target = config['template']
    if target['mode'] != 'cold':
        raise ValueError('choose the numeric hardware template in a cold deployment')
    source = get_version(ecs, config['region'], target['id'], target['version'])
    if source.get('ImageId') not in (None, '', config['base_image_id'], candidate['image_id']):
        raise ValueError('target template has an unrelated base image')
    check_build_profile(candidate)
    selected = {**target, 'image_id': candidate['image_id'], 'mode': 'prebaked'}
    binding.captured_image(ecs, config['region'], candidate)
    value = binding.make_binding(source, candidate, selected, independent='work_disk' in config.data)
    oss.put(binding.target_root(config, selected) + '/binding.json', cloud.encode(value), write_once=True)
    return selected, value


def qualification_proof(archive, candidate, run, runtime_sha, target=None):
    if hashlib.sha256(archive).hexdigest() != run['evidence']['sha256']:
        raise ValueError('qualification archive no longer matches its original readback')
    with tarfile.open(fileobj=io.BytesIO(archive),mode='r:gz') as source:
        def obj(member):
            return json.load(source.extractfile(member))
        request, end, reuse, probe = map(obj, ('request.json','end.json','image-reuse.json','sdk-probe.json'))
        if candidate.get('storage_layout') == 'system-tools' and (
                request.get('storage_layout') != 'system-tools' or reuse.get('storage_layout') != 'system-tools'):
            raise ValueError('qualification did not observe the system tools and separate work volume')
        if target is not None:
            if request.get('image_binding_sha256') != binding.digest(target) or request.get('test') != 'oss-smoke':
                raise ValueError('qualification archive belongs to another numeric target binding or test')
            # The SQL runner writes the step separately. Only live delivery adds
            # the round identity, so bind the immutable archive to its run here.
            check_identity(run, request)
            check_identity(end, request)
            verified = []
            if 'verified-steps.jsonl' in source.getnames():
                with source.extractfile('verified-steps.jsonl') as steps:
                    verified = [json.loads(line) for line in steps]
            if (len(verified) != 1 or not isinstance(verified[0], dict)
                    or verified[0].get('kind') != 'verified_step' or not first_query(verified[0])):
                raise ValueError('qualification archive lacks the original verified OSS query result')
        if (request['qualify'] is not True or request['image_id'] != candidate['image_id']
                or request['sha'] != run['sha'] or request['preparation_sha'] != runtime_sha
                or request.get('image_preparation_sha') != candidate['preparation_sha']
                or request['instance_id'] != run['instance_id'] or request['image_mode'] != 'prebaked'
                or run['instance_id'] == candidate['builder_instance_id'] or run.get('passed') is not True
                or end['exit_code'] != 0 or end['sdk_probe'] != 'passed' or end['sql'] != 'passed'
                or end['cleanup'] != 'passed' or end['writers_exited'] is not True
                or run['archive'] != 'verified'):
            raise ValueError('fresh-instance qualification lacks its original terminal evidence')
        if (reuse['images'] != {name: ref['id'] for name,ref in candidate['images'].items()}
                or any(reuse.get(k) != candidate.get(k) for k in ('sdk_python','uid','gid','home','preparation_sha'))):
            raise ValueError('the qualification instance did not reuse the captured image inputs')
        fixture = obj('fixture.json')
        expected_swap = candidate['worker_swap']
        actual_swap = fixture['worker_swap']
        if (expected_swap['active'] is not False or expected_swap['activate_on_boot'] is not True
                or actual_swap['active'] is not True
                or any(actual_swap[k] != expected_swap[k] for k in ('path', 'file_bytes', 'swappiness'))
                or fixture['cargo_build_jobs'] != str(candidate['cargo_build_jobs'])):
            raise ValueError('active worker resources differ from the captured development profile')
        if (probe['uri'] != request['qualification_probe_uri'] or not re.fullmatch('[0-9a-f]{64}', probe['sha256'])
                or not all(probe[k].get('ok') is True for k in ('put','get','delete','stat'))
                or probe['stat']['status'] != 404 or probe['stat']['exists'] is not False):
            raise ValueError('qualified SDK did not complete the original object round trip and deletion')
        with source.extractfile('workload.log') as logs:
            if any(line.startswith(b'NOVA_FIXTURE_INPUT ') for line in logs):
                raise ValueError('qualification performed input repairs on a fresh prebaked image')
    proof = {'instance_id': run['instance_id'],'candidate_sha': run['sha'],'archive': run['evidence'],
             'preparation_sha': runtime_sha, 'image_preparation_sha': candidate['preparation_sha'],
             'sql': end['sql'],'sdk_probe': end['sdk_probe'],'cleanup': end['cleanup']}
    if target is not None:
        proof['binding_sha256'] = binding.digest(target)
    return proof


def qualify(config, ecs, oss, *, image_id, source, sha, evidence_root=None):
    local = evidence_root or Path.cwd() / 'logs/experiments/dev-images' / image_id
    timeline = Timeline(local)
    root = image_root(config, image_id)
    candidate = cloud.optional(oss,root + '/candidate.json')
    runtime_sha = config['preparation_sha']
    if (not candidate or candidate.get('region') != config['region'] or candidate.get('image_id') != image_id
            or not re.fullmatch(r'[a-f0-9]{40}', candidate.get('preparation_sha', ''))):
        raise ValueError('image has no matching original capture in the trusted control bucket')
    if candidate.get('source_manual'):
        imported = cloud.optional(oss, root + '/imported.json')
        if (candidate.get('base_image_id') is not None or not imported or imported.get('compute') != 'retained'
                or imported.get('source_instance_id') != candidate['builder_instance_id']
                or imported.get('candidate_sha256') != binding.digest(candidate)):
            raise ValueError('manual import has no matching retained source and captured evidence')
    else:
        captured = cloud.optional(oss, f"{config['oss']['prefix']}/dev-image-builds/{config['deployment_id']}/{candidate['build_id']}/captured.json")
        if (not candidate.get('base_image_id') or not captured or captured.get('compute') != 'released'
                or any(captured.get(k) != v for k, v in candidate.items())):
            raise ValueError('original image builder release is unconfirmed')
    selected, target = target_version(config,ecs,oss,candidate)
    root = binding.qualification_root(config, selected, runtime_sha)
    release = cloud.optional(oss,root + '/qualified.json')
    if release:
        binding.verify_release(config, release, selected, candidate.get('base_image_id'), config['preparation_sha'], target)
        if release['qualification']['candidate_sha'] != sha:
            raise ValueError('target already has a qualified release for another verification input')
        return release
    warm = validate_config({**config.data,'base_image_id':candidate.get('base_image_id'),'template':selected})
    task = 'qualify-' + binding.digest([target, runtime_sha])[:40]
    previous = cloud.optional(oss,root + '/qualification-proof.json')
    if previous and (previous['candidate_sha'] != sha or previous.get('binding_sha256') != binding.digest(target)
                     or previous.get('preparation_sha') != runtime_sha
                     or previous.get('image_preparation_sha') != candidate['preparation_sha']):
        raise ValueError('original qualification proof targets a different commit or numeric template')
    if not previous:
        try:
            run = run_dev(warm,ecs,oss,task=task,source=source,sha=sha,test='oss-smoke',
                          qualify=True,evidence_root=local)
            proof = qualification_proof(oss.get(run['evidence']['key']), candidate, run, runtime_sha, target)
            previous = cloud.elect(oss,root + '/qualification-proof.json',proof)
            if previous != proof:
                raise ValueError('concurrent qualification proof has different original evidence')
        finally:
            closed = close_dev(warm,ecs,oss,task=task,evidence_root=local)
    else:
        closed = close_dev(warm,ecs,oss,task=task,evidence_root=local)
    if (closed.get('compute') != 'released' or closed.get('instance_id') != previous['instance_id']
            or closed.get('archive') != 'verified'):
        raise ValueError('fresh qualification instance release or archived round is unconfirmed')
    if 'work_disk' in config.data and closed.get('disk', {}).get('state') != 'retained':
        raise ValueError('qualification work disk retention is unconfirmed')
    release = {'schema':2,'region':config['region'],'image_id':image_id,'base_image_id':candidate.get('base_image_id'),
               'preparation_sha':runtime_sha,'template_id':selected['id'],
               'template_version':selected['version'],'binding_sha256':binding.digest(target),
               'qualification':{**previous,'compute':'released'}}
    # Independent workers never consult this optional verification record.
    if 'work_disk' in config.data:
        release['qualification']['disk'] = closed['disk']
    oss.put(root + '/qualified.json', cloud.encode(release), write_once=True)
    return release
