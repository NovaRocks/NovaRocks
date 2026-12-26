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

"""Connect an explicit publication to one original build, guest and resource scope."""
from __future__ import annotations

import base64
from datetime import timedelta
import hashlib
import io
import json
from pathlib import Path
import re
import shlex
import tarfile
import uuid

from . import cloud_command, dev_cloud as cloud, dev_disk, dev_task, dev_transport
from .dev_timing import Timeline
from .dev_workbench import WorkbenchSSH
from .instance.dev_build import digest
from .lifecycle import describe_instances
from .plan import parse_time, timestamp


def add_commands(sub):
    status = sub.add_parser('dev-snapshot-status', help='List resources of one build-cache publication')
    publish = sub.add_parser('dev-snapshot-publish', help='Publish a verified workspace build to its own disk snapshot')
    for cmd in (status, publish):
        cmd.add_argument('--request-id', required=True)
        cmd.add_argument('--evidence-root', type=Path)
    choice = publish.add_mutually_exclusive_group(required=True)
    choice.add_argument('--task')
    choice.add_argument('--instance-id')
    publish.add_argument('--attempt', type=int)
    publish.add_argument('--round', type=int)
    publish.add_argument('--build-record', type=Path)
    publish.add_argument('--authorization', type=Path, help='Explicit limits for this request. Omit for an estimate only.')


def managed(config, ecs, oss, task, attempt, number):
    opening, closed = cloud.latest(config, oss, task)
    if (not opening or closed or 'disk_owner' not in opening or opening['attempt'] != attempt
            or not number or number < 1 or not opening.get('record_build')):
        raise ValueError('publication requires a current retained build attempt')
    actions = dev_task.Actions(config, oss, opening)
    rows = list(actions.rows())
    if number > len(rows) or rows[number - 1]['kind'] != 'round' or rows[number - 1]['slot'] != number:
        raise ValueError('original build is absent')
    action = rows[number - 1]
    # Another client may have reserved a new slot while this request was
    # acquiring the guest. Only its outstanding mounts can be recovered.
    superseded = number != len(rows)
    result = actions.result(action)
    if (action['test'] not in ('rust', 'oss-smoke') or not result or result['state'] != 'terminal'
            or not result['writers_exited'] or result['archive'] != 'verified' or result['cleanup'] != 'passed'):
        raise ValueError('source round has not finished or still has cleanup obligations')
    instance_id, machine = dev_task.existing_instance(config, ecs, oss, opening)
    if not machine or machine['Status'] != 'Running' or instance_id != result['instance_id']:
        raise ValueError('original source machine is not running')
    request = dev_task.make_request(opening, action, instance_id)
    proof = result['evidence']
    raw = oss.get(proof['key'])
    if hashlib.sha256(raw).hexdigest() != proof['sha256']:
        raise ValueError('source archive digest mismatch')
    dev_task.validate_archive(raw, request, result['end'])
    with tarfile.open(fileobj=io.BytesIO(raw), mode='r:gz') as archive:
        if 'build.json' not in archive.getnames():
            raise ValueError('the original round has no completed workspace build receipt')
        record = json.load(archive.extractfile('build.json'))
    disk = dev_disk.disposition(config, ecs, oss, opening)
    if disk['state'] != 'attached' or disk['instance_id'] != instance_id:
        raise ValueError('original work disk is absent')
    owner = dict(request['build_owner'], kind='managed', instance_id=instance_id, disk_id=disk['disk_id'],
                 task=task, attempt=attempt, round=number)
    if (record['build']['exit_code'] != 0 or any(record['owner'].get(k) != v for k,v in owner.items())
            or record['source'] != {k: request[k] for k in ('sha','tree')}):
        raise ValueError('build receipt differs from the selected round')
    return dict(instance_id=instance_id, build_record=request['round_dir'] + '/build.json',
                owner=owner, record_sha256=digest(record), deadline=opening['deadline'], cleanup_only=superseded,
                preparation_sha=opening['preparation_sha'], user=opening['ssh']['user'], home=opening['ssh']['home'])


def manual(config, instance, path):
    home = Path(config['ssh']['home'])
    if (not path or not path.is_absolute() or '..' in path.parts or not path.is_relative_to(home)
            or path.name != 'build.json' or config['ssh'].get('transport') != 'workbench'):
        raise ValueError('manual publication requires the original Workbench home and build.json')
    deadline = cloud.utcnow() + timedelta(minutes=config['deadline']['work_minutes'])
    if instance.get('AutoReleaseTime'):
        reserved = config['deadline']['upload_reserve_minutes'] + config['deadline']['teardown_reserve_minutes']
        deadline = min(deadline, parse_time(instance['AutoReleaseTime']) - timedelta(minutes=reserved))
    return dict(instance_id=instance['InstanceId'], build_record=str(path), user=config['ssh']['user'],
                owner=dict(kind='manual', instance_id=instance['InstanceId']), home=str(home),
                preparation_sha=config['preparation_sha'], deadline=timestamp(deadline))


def machine_for(config, ecs, identifier):
    rows = describe_instances(config, ecs, instance_id=identifier)
    if (len(rows) != 1 or rows[0]['InstanceId'] != identifier or rows[0]['Status'] != 'Running'
            or rows[0]['ZoneId'] != config['work_disk']['zone_id']):
        raise ValueError('source machine is not running in its original zone')
    return rows[0]


class PublicationGuest:
    """Cloud Assistant can invoke only the installed preparation and an exact source record."""
    def __init__(self, config, ecs, source, directory, *, oss=None):
        self.oss = oss
        self.config, self.ecs, self.source, self.directory = config, ecs, source, directory
        self.observer = uuid.uuid4().hex
        self.identifier = source['instance_id']

    def _run(self, script, *, cleanup=False, operation='install'):
        deadline = self.source['cleanup_deadline' if cleanup else 'deadline']
        def persist(record):
            with (self.directory / 'commands.jsonl').open('a') as stream:
                stream.write(json.dumps(dict(record, operation=operation, observer=self.observer)) + '\n')

        command = cloud_command.dispatch(self.config, self.ecs, self.identifier, script, deadline, persist=persist)
        result = cloud_command.wait(self.config, self.ecs, command)
        persist({k: v for k, v in result.items() if k != 'output'})
        if result['status'] != 'Success' or result['exit_code'] != 0 or result.get('dropped'):
            raise RuntimeError(f'publication step {operation} did not return a complete result')
        return result['output']

    def bind_manual(self, machine):
        source = self.source
        archive = dev_transport.preparation_archive(source['preparation_sha'], self.directory)
        connection = WorkbenchSSH(self.config['ssh'], self.config['region'], self.identifier,
                source['user'], source['home'], machine['VpcAttributes']['PrivateIpAddress']['IpAddress'],
                lambda: (parse_time(source['deadline']) - cloud.utcnow()).total_seconds())
        try:
            connection.open()
            base = source['home'] + '/.cache/novarocks/publication/' + source['preparation_sha']
            name = 'preparation.tar.gz'
            checksum = connection.upload(base, name, archive)
            self._run(shlex.join(['sh','-c',dev_transport.INSTALL,'install-preparation',
                                  source['preparation_sha'],checksum,source['user'],base + '/' + name]))
            raw = connection.read_file(source['build_record'], self.directory)
            record = json.loads(raw)
            if record['owner'].get('instance_id') != self.identifier or record['owner']['kind'] != 'manual':
                raise ValueError('manual build record belongs to another source')
            source['owner']['disk_id'] = record['owner']['disk_id']
            source['record_sha256'] = digest(record)
        finally:
            connection.close()

    def __call__(self, operation, **args):
        if operation not in ('begin', 'estimate', 'stage', 'replay', 'seal', 'verify', 'unmount', 'finish', 'recover'):
            raise ValueError('unknown publication step')
        argument = dict(args, **self.source, operation=operation, observer=self.observer)
        if operation in ('finish', 'unmount') and parse_time(self.source['deadline']) <= cloud.utcnow():
            argument['expired'] = True
        payload = base64.b64encode(cloud.encode(argument)).decode()
        root = '/opt/novarocks-dev/preparations/' + self.source['preparation_sha']
        path = root + '/tools/ci/aliyun_ci/instance/dev_snapshot_guest.py'
        script = 'set -eu\ntest "$(stat -c %u ' + shlex.quote(root) + ')" = 0\n'
        try:
            result = json.loads(self._run(script + shlex.join(['/usr/bin/python3', '-IB', path, payload]),
                                          cleanup=operation in ('unmount', 'finish', 'recover'), operation=operation))
            owner = self.source['owner']
            if operation == 'begin' and owner['kind'] == 'managed':
                # Recheck after reserving the guest in case a submission or close took the next slot.
                opening, closed = cloud.latest(self.config, self.oss, owner['task'])
                if not opening or closed or opening['attempt'] != owner['attempt']:
                    raise ValueError('publication lost the original attempt')
                rows = list(dev_task.Actions(self.config, self.oss, opening).rows())
                if not rows or rows[-1]['kind'] != 'round' or rows[-1]['slot'] != owner['round']:
                    raise ValueError('a new round or close has taken the workspace')
        except Exception:
            if operation == 'begin':
                # The response can be lost after the guest has persisted the reservation.
                # A delayed compensation must not unlock a newer observer of this request.
                try:
                    self('finish')
                except Exception as error:
                    raise ConnectionError('publication reservation is unconfirmed; reconcile the same request') from error
            raise
        return result


def source_disk(config, ecs, source):
    identifier = source['owner']['disk_id']
    response = ecs.call('DescribeDisks', RegionId=config['region'], DiskIds=json.dumps([identifier]))
    rows = response['Disks']['Disk']
    if (len(rows) != 1 or rows[0]['DiskId'] != identifier or rows[0]['Type'] != 'data'
            or rows[0]['InstanceId'] != source['instance_id'] or rows[0]['Status'] != 'In_use'
            or rows[0]['ZoneId'] != config['work_disk']['zone_id']):
        raise ValueError('build source is not on the identified data volume')
    return {k:rows[0][k] for k in ('DiskId','Size','DeleteWithInstance')}


def execute(config, args):
    from . import dev_snapshot_publish as publisher, sdk
    if 'work_disk' not in config.data:
        raise ValueError('build snapshot operations need an independent work disk deployment')
    request_id = args.request_id
    if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,127}', request_id) or request_id.startswith('sha256-'):
        raise ValueError('invalid snapshot request id')
    timeline = Timeline(args.evidence_root or Path.cwd() / 'logs/experiments/build-snapshots' / request_id)
    services = sdk.adapters(config)
    ecs = services['ecs']
    state = publisher.status(config, ecs, request_id)
    dev_task.put_local(timeline.directory, 'resources.json', state)
    if args.command == 'dev-snapshot-status' or state['state'] == 'unknown':
        return state, int(state['state'] == 'unknown')
    authorization = json.loads(args.authorization.read_bytes()) if args.authorization else None
    if state['state'] == 'published':
        key = publisher.source_key(task=args.task, attempt=args.attempt, number=args.round,
                                   instance_id=args.instance_id, build_record=args.build_record)
        if (state['source_key'] != key or (authorization is not None and
                (authorization['request_id'] != request_id or authorization['record_sha256'] != state['record_sha256']))):
            raise ValueError('published request belongs to another build')
        return state, 0
    if args.task:
        if args.build_record:
            raise ValueError('managed publication uses its original round record only')
        source = managed(config, ecs, services['oss'], args.task, args.attempt, args.round)
        machine = machine_for(config, ecs, source['instance_id'])
    else:
        if args.attempt is not None or args.round is not None:
            raise ValueError('manual publication cannot select a managed round')
        machine = machine_for(config, ecs, args.instance_id)
        source = manual(config, machine, args.build_record)
    source['request_id'] = request_id
    cleanup = parse_time(source['deadline']) + timedelta(minutes=config['deadline']['upload_reserve_minutes'])
    if machine.get('AutoReleaseTime'):
        cleanup = min(cleanup, parse_time(machine['AutoReleaseTime']))
    source['cleanup_deadline'] = timestamp(cleanup)
    expired = parse_time(source['deadline']) <= cloud.utcnow()
    if expired and (not args.task or cleanup <= cloud.utcnow()):
        raise ValueError('original publication window expired')
    guest = PublicationGuest(config, ecs, source, timeline.directory, oss=services['oss'])
    if not args.task:
        guest.bind_manual(machine)
    source['source_disk'] = source_disk(config, ecs, source)
    dev_task.put_local(timeline.directory, 'source.json', source)
    result = publisher.publish(config, ecs, request_id, source, guest, authorization, timeline.directory)
    return result, int(result['state'] not in ('estimated', 'published'))
