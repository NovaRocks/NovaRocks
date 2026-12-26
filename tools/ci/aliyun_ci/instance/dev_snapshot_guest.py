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

"""Trusted, task-local device operations for one explicit build publication."""
from __future__ import annotations

import base64
from datetime import datetime, timezone
import importlib.util
import json
import os
from pathlib import Path
import pwd
import subprocess
import sys
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from aliyun_ci.instance import dev_build, dev_snapshot_cache as cache


def storage_helper():
    path = Path(__file__).resolve().parents[1] / 'image/dev-storage.py'
    spec = importlib.util.spec_from_file_location('storage', path)
    storage = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(storage)
    return storage


def call(*args):
    return subprocess.check_output([str(v) for v in args], text=True).strip()


def ordinary(account, operation, request):
    payload = json.dumps(request, sort_keys=True)
    result = subprocess.run(['/usr/bin/python3', '-IB', __file__, operation], input=payload,
                            stdout=subprocess.PIPE, text=True, check=True, cwd='/',
                            env={'PATH':'/usr/local/bin:/usr/bin:/bin', 'HOME':account.pw_dir,
                                 'USER':account.pw_name, 'LANG':'C.UTF-8'},
                            user=account.pw_uid, group=account.pw_gid, extra_groups=[])
    return json.loads(result.stdout)


def unprivileged(operation, request):
    if os.geteuid() == 0:
        raise ValueError('build operations require the ordinary development account')
    if operation == 'record':
        path = Path(request['build_record'])
        if not path.is_relative_to(Path.home()) or path.resolve(strict=True) != path or not path.is_file():
            raise ValueError('source record is outside the workspace')
        record = json.loads(path.read_bytes())
        if record['build']['directory'] == '' or record['compatibility']['fields']['layout'] != dev_build.layout(Path.home()):
            raise ValueError('source does not use an approved build layout')
        dev_build.verify_source(record)
        return record
    record = request['record']
    if operation == 'estimate':
        return cache.estimate(record)
    if operation == 'stage':
        return cache.stage(record, request['scratch'])
    if operation == 'seal':
        return cache.seal(record, request['scratch'], request['publication'],
                          request_id=request['request_id'], disk_id=request['disk_id'])
    if operation == 'verify':
        return cache.verify(request['trial'], manifest_sha256=request['manifest_sha256'],
                            key=record['compatibility']['key'], disk_id=request['publication_disk_id'],
                            request_id=request['request_id'])
    raise ValueError('unsupported account action')


class Session:
    def __init__(self, request, account, storage):
        self.request = request
        self.account = account
        self.storage = storage
        self.identity = {k: request[k] for k in ('request_id', 'instance_id', 'build_record', 'source_disk', 'record_sha256')}
        self.path = dev_build.reservation(account.pw_uid)
        self.steps = self.path.with_name('novarocks-dev-steps-' + dev_build.digest(self.identity) + '.json')
        self.mounts = {role: Path('/mnt') / ('novarocks-dev-' + dev_build.digest(self.identity) + '-' + role)
                       for role in ('scratch', 'publication', 'trial')}

    def verify_owner(self, record):
        if dev_build.digest(record) != self.request['record_sha256']:
            raise ValueError('loaded build record differs from the selected source')
        owner = record['owner']
        if any(owner.get(k) != v for k, v in self.request['owner'].items()):
            raise ValueError('publication source does not match its registered owner')
        paths = dev_build.layout(self.account.pw_dir)
        if (owner['instance_id'] != self.request['instance_id']
                or owner['disk_id'] != self.request['source_disk']['DiskId']
                or (owner['uid'], owner['gid']) != (self.account.pw_uid, self.account.pw_gid)
                or record['compatibility']['fields']['layout'] != paths
                or record['build']['exit_code'] != 0):
            raise ValueError('unverified source disk, compilation or developer identity')
        source = self.storage.select_device(self.request['source_disk'], require_serial=True)
        for root in [paths['checkout'], paths['target'], paths['cargo_home'] + '/registry', paths['cargo_home'] + '/git']:
            if (Path(root).resolve(strict=True) != Path(root)
                    or call('findmnt', '-n', '-o', 'MAJ:MIN', '-T', root) != source['maj:min']):
                raise ValueError('source data is not entirely on the verified work disk')

    def mount(self, role, disk):
        target = self.mounts[role]
        storage = self.storage
        if (disk['DiskId'] == self.identity['source_disk']['DiskId'] or disk['DeleteWithInstance'] is not False
                or disk['InstanceId'] != self.identity['instance_id'] or disk['Type'] != 'data'):
            raise ValueError('invalid temporary volume ownership')
        device = storage.select_device(disk, require_serial=True)
        path = device['path']
        volume = str(uuid.UUID(disk['uuid']))
        serial = [volume, '/', device['maj:min']]
        target.mkdir(exist_ok=True)
        if target.resolve() != target:
            raise ValueError('redirected snapshot mountpoint')
        mounted = storage.mountpoint(target)
        if mounted:
            if mounted != serial:
                raise ValueError('snapshot mount already belongs to another volume')
        else:
            if any(target.iterdir()) or any(device.get('mountpoints') or []):
                raise ValueError('snapshot device or mountpoint already in use')
            probe = subprocess.run(['blkid', '-p', '-o', 'export', path], capture_output=True, text=True)
            if role == 'trial':
                if probe.returncode != 0:
                    raise ValueError('trial volume is not formatted')
            elif probe.returncode == 2 and not probe.stdout and not probe.stderr:
                if disk.get('SourceSnapshotId') or call('wipefs', '-n', '--noheadings', '-o', 'TYPE', path):
                    raise ValueError('temporary disk has unexpected signatures')
                call('mkfs.ext4', '-q', '-L', storage.LABEL, '-U', volume, path)
            elif probe.returncode:
                raise ValueError('temporary disk signature unknown')
            if (call('blkid', '-s', 'UUID', '-o', 'value', path) != volume
                    or call('blkid', '-s', 'TYPE', '-o', 'value', path) != 'ext4'
                    or call('blkid', '-s', 'LABEL', '-o', 'value', path) != storage.LABEL):
                raise ValueError('temporary volume header does not match')
            if storage.ext4_state(path)['needs_recovery']:
                raise ValueError('refusing to mount an unclean snapshot volume')
            options = 'ro,noload,nodev,nosuid,noexec' if role == 'trial' else 'rw,nodev,nosuid'
            call('mount', '-t', 'ext4', '-o', options, path, target)
            if storage.mountpoint(target) != serial:
                raise ValueError('mounted a different device')
        if role == 'trial':
            if 'ro' not in call('findmnt', '-n', '-o', 'OPTIONS', '--mountpoint', target).split(','):
                raise ValueError('trial volume must be read-only')
        else:
            storage.check_writable(target)
            os.chown(target, self.account.pw_uid, self.account.pw_gid)
        return str(target)

    def unmount(self, role, disk):
        target = self.mounts[role]
        device = self.storage.select_device(disk, require_serial=True)
        current = self.storage.mountpoint(target)
        if current:
            if current != [disk['uuid'], '/', device['maj:min']]:
                raise ValueError('unmount request does not own the destination')
            if role != 'trial':
                call('sync', '-f', target)
            call('umount', '--', target)
        if self.storage.mountpoint(target) or any(self.storage.select_device(
                disk, require_serial=True).get('mountpoints') or []):
            raise ValueError('temporary disk is still mounted')
        return {'unmounted': True, 'disk_id':disk['DiskId']}

    def perform(self, operation):
        held = json.loads(self.path.read_bytes()) if self.path.exists() else None
        if held and held['identity'] != self.identity:
            raise ValueError('another request owns this source')
        if operation == 'begin':
            if held and held.get('cleanup_only'):
                raise ValueError('superseded publication only admits cleanup')
            record = ordinary(self.account, 'record', self.request)
            self.verify_owner(record)
            if held and held['record'] != record:
                raise ValueError('source record changed during publication')
            if datetime.now(timezone.utc) >= datetime.fromisoformat(self.request['deadline']):
                raise ValueError('publication cannot begin past its original deadline')
            dev_build.write(self.path, dict(identity=self.identity, record=record,
                                            observer=self.request['observer'], deadline=self.request['deadline']))
            return dict(record_sha256=dev_build.digest(record),
                        **{k: record[k] for k in ('compatibility', 'source', 'owner')})
        if not held:
            if operation == 'finish':
                return {'released': True}
            raise ValueError('publication workspace is not reserved')
        if operation == 'recover':
            if self.request.get('cleanup_only') is not True or self.request['owner']['kind'] != 'managed':
                raise ValueError('only the superseded managed source can release its reservation')
            held.update(observer=self.request['observer'], cleanup_only=True)
            dev_build.write(self.path, held)
            return {'cleanup_only': True}
        if held.get('cleanup_only') and operation not in ('unmount', 'finish'):
            raise ValueError('superseded publication only admits cleanup')
        expired = (operation in ('unmount', 'finish') and self.request.get('expired') is True
                   and datetime.now(timezone.utc) >= datetime.fromisoformat(held['deadline']))
        if held['observer'] != self.request['observer'] and not expired:
            raise ValueError('another observer owns this publication request')
        if operation == 'finish':
            if any(self.storage.mountpoint(p) for p in self.mounts.values()):
                raise ValueError('temporary volume still mounted')
            self.path.unlink()
            return {'released': True}
        record = held['record']
        if operation == 'unmount':
            return self.unmount(self.request['role'], self.request['disk'])
        self.verify_owner(record)
        if operation == 'estimate':
            return ordinary(self.account, 'estimate', dict(record=record))
        volumes = self.request['volumes']
        required = {'stage': ('scratch',), 'replay': ('scratch',), 'seal': ('scratch','publication'),
                    'verify': ('trial',)}[operation]
        args = {k:self.mount(k, volumes[k]) for k in required}
        # A lost Cloud Assistant acknowledgement must not repeat a completed write.
        steps = json.loads(self.steps.read_bytes()) if self.steps.exists() else {}
        devices = {k: [volumes[k]['DiskId'], volumes[k]['uuid']] for k in required}
        if operation in steps:
            if steps[operation]['devices'] != devices:
                raise ValueError('publication step belongs to a different device')
            result = steps[operation]['result']
            if operation == 'seal':
                check = dict(record=record, trial=args['publication'], manifest_sha256=result['manifest_sha256'],
                             publication_disk_id=volumes['publication']['DiskId'], request_id=self.request['request_id'])
                return ordinary(self.account, 'verify', check)
            return result
        if operation == 'seal':
            args['disk_id'] = volumes['publication']['DiskId']
        if operation == 'verify':
            args.update(manifest_sha256=self.request['manifest_sha256'],
                        publication_disk_id=self.request['publication_disk_id'])
        if operation == 'replay':
            result = cache.replay(record, args['scratch'])
        else:
            payload = dict(record=record, request_id=self.request['request_id'], **args)
            result = ordinary(self.account, operation, payload)
        if operation != 'verify':
            steps[operation] = dict(devices=devices, result=result)
            dev_build.write(self.steps, steps)
        return result


def main():
    if os.geteuid():
        return unprivileged(sys.argv[1], json.load(sys.stdin))
    request = json.loads(base64.b64decode(sys.argv[1], validate=True))
    account = pwd.getpwnam(request['user'])
    home = Path(account.pw_dir)
    if (account.pw_uid == 0 or account.pw_dir != request['home'] or home.resolve() != home
            or home.stat().st_uid != account.pw_uid):
        raise ValueError('publication requires the original development account')
    with dev_build.workspace(home, publishing=True):
        return Session(request, account, storage_helper()).perform(request['operation'])


if __name__ == '__main__':
    print(json.dumps(main(), sort_keys=True))
