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

"""Prepare the dedicated task data disk before tool installation or candidate delivery."""
import base64
import fcntl
import json
import os
from pathlib import Path
import pwd
import re
import subprocess
import sys
import tempfile


MOUNT = Path('/srv/novarocks-dev')
RECORD = Path('/etc/novarocks-dev/storage.json')
LABEL = 'novarocks-dev'


def output(*args):
    return subprocess.check_output([str(a) for a in args], text=True).strip()


def select_device(disk):
    devices = json.loads(output('lsblk', '--json', '--tree', '--bytes', '-o',
                                'NAME,PATH,TYPE,SIZE,SERIAL,MOUNTPOINTS'))['blockdevices']
    serials = {disk['DiskId'], disk['DiskId'].removeprefix('d-')}
    named = [d for d in devices if d['type'] == 'disk' and (d.get('serial') or '').strip() in serials]
    if not named:
        cloud = disk.get('Device') or ''
        if not re.fullmatch('/dev/(?:x?v|s)d[b-z]', cloud):
            raise ValueError('cloud disk lacks an exact guest device or serial mapping')
        named = [d for d in devices if d['path'] in {cloud, cloud.replace('/dev/xvd', '/dev/vd')} and d['type'] == 'disk']
    if len(named) != 1 or int(named[0]['size']) != disk['Size'] * 1024**3 or named[0].get('children'):
        raise ValueError('data disk has unexpected size, partitions or guest identity')
    return named[0]


def mountpoint(path):
    run = subprocess.run(['findmnt', '-n', '--mountpoint', path, '-o', 'UUID,FSROOT'],
                         text=True, stdout=subprocess.PIPE, check=False)
    if run.returncode not in (0, 1):
        raise ValueError(f'cannot inspect mount {path}')
    return run.stdout.split()


def prepare(args):
    try:
        dev = pwd.getpwnam(args['user'])
    except KeyError:
        if args['mode'] != 'cold' or not re.fullmatch(r'[a-z_][a-z0-9_-]*', args['user']):
            raise ValueError('the image lacks its fixed development account') from None
        if not Path(args['home']).is_absolute() or Path(args['home']).exists():
            raise ValueError('new development account requires a fresh absolute home')
        subprocess.run(['useradd', '--create-home', '--home-dir', args['home'], '--shell', '/bin/bash',
                        args['user']], check=True)
        dev = pwd.getpwnam(args['user'])
    home = Path(dev.pw_dir)
    if dev.pw_uid == 0 or str(home) != args['home'] or ':' in str(home) or any(c.isspace() for c in str(home)):
        raise ValueError('invalid development home')
    device = select_device(args['disk'])
    path = device['path']
    probe = subprocess.run(['blkid', '-p', '-o', 'export', path], text=True, capture_output=True)
    if probe.returncode not in (0, 2):
        raise ValueError('cannot inspect data disk filesystem')
    metadata = dict(l.split('=', 1) for l in probe.stdout.splitlines() if '=' in l)
    recorded = json.loads(RECORD.read_text()) if RECORD.is_file() else None
    if not recorded:
        if args['mode'] != 'cold' or probe.returncode != 2 or metadata or any(device.get('mountpoints') or []):
            raise ValueError('new filesystem requires an unused blank cold task data disk')
        sig = json.loads(output('wipefs', '--json', '--output', 'TYPE', path))
        if sig['signatures']:
            raise ValueError('refusing to initialize a disk with existing signatures')
        # Persist the expected UUID before formatting so an interrupted first mount can be retried.
        import uuid
        recorded = {'uuid': str(uuid.uuid4()), 'label': LABEL, 'user': dev.pw_name, 'home': str(home)}
        RECORD.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
        with RECORD.open('x') as stream:
            json.dump(recorded, stream)
            stream.flush()
            os.fsync(stream.fileno())
    if recorded.get('user') != dev.pw_name or recorded.get('home') != str(home) or recorded.get('label') != LABEL:
        raise ValueError('disk binding belongs to a different image or account')
    if probe.returncode == 2:
        signatures = json.loads(output('wipefs', '--json', '--output', 'TYPE', path))['signatures']
        if args['mode'] != 'cold' or signatures or any(device.get('mountpoints') or []):
            raise ValueError('only a blank new cold-task volume can be formatted')
        subprocess.run(['mkfs.ext4', '-q', '-L', LABEL, '-U', recorded['uuid'], path], check=True)
    if (output('blkid', '-s', 'UUID', '-o', 'value', path) != recorded['uuid']
            or output('blkid', '-s', 'LABEL', '-o', 'value', path) != LABEL
            or output('blkid', '-s', 'TYPE', '-o', 'value', path) != 'ext4'):
        raise ValueError('data volume is not the filesystem captured for this deployment')
    MOUNT.mkdir(parents=True, exist_ok=True)
    if not mountpoint(MOUNT):
        if any(MOUNT.iterdir()):
            raise ValueError('data mount would cover existing files')
        subprocess.run(['mount', '-t', 'ext4', path, MOUNT], check=True)
    if mountpoint(MOUNT) != [recorded['uuid'], '/']:
        raise ValueError('unexpected data mount')
    entries = [(MOUNT, f"UUID={recorded['uuid']} {MOUNT} ext4 defaults 0 2")]
    stores = {'cargo': home / '.cargo', 'rustup': home / '.rustup', 'fixture': home / '.cache/novarocks',
              'tasks': home / '.novarocks-dev', 'docker': Path('/var/lib/docker'), 'containerd': Path('/var/lib/containerd')}
    for name, target in stores.items():
        source = MOUNT / name
        if source.resolve() != source or target.resolve() != target:
            raise ValueError('storage target is a symlink')
        if not source.exists():
            source.mkdir()
            if target.is_relative_to(home):
                os.chown(source, dev.pw_uid, dev.pw_gid)
        if not target.parent.exists():
            if target.parent != home / '.cache':
                raise ValueError('unexpected storage parent')
            target.parent.mkdir()
            os.chown(target.parent, dev.pw_uid, dev.pw_gid)
        target.mkdir(exist_ok=True)
        if not mountpoint(target):
            if any(target.iterdir()):
                raise ValueError(f'data bind mount would cover existing files: {target}')
            subprocess.run(['mount', '--bind', source, target], check=True)
        if mountpoint(target) != [recorded['uuid'], '/' + name]:
            raise ValueError(f'unexpected data binding for {target}')
        entries.append((target, f'{source} {target} none bind,x-systemd.requires-mounts-for={MOUNT} 0 0'))
    fstab = Path('/etc/fstab')
    previous = fstab.read_text()
    lines = previous.splitlines()
    additions = []
    for target, entry in entries:
        if entry in lines:
            continue
        if any(len(row := line.split()) >= 2 and row[1] == str(target) for line in lines if not line.lstrip().startswith('#')):
            raise ValueError(f'conflicting preexisting fstab entry for {target}')
        additions.append(entry)
    if additions:
        with tempfile.NamedTemporaryFile(mode='w', dir=fstab.parent, delete=False) as file:
            file.write(previous.rstrip() + '\n' + '\n'.join(additions) + '\n')
            os.fchmod(file.fileno(), fstab.stat().st_mode & 0o777)
            file.flush()
            os.fsync(file.fileno())
        os.replace(file.name, fstab)
        subprocess.run(['systemctl', 'daemon-reload'], check=True)
    return {**recorded, 'root': str(MOUNT), 'device': path, 'bindings': {k: str(p) for k, p in stores.items()}}


if __name__ == '__main__':
    if os.geteuid() != 0:
        raise SystemExit('storage setup requires the trusted instance operator')
    with open('/run/lock/novarocks-dev-storage.lock', 'a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        print(json.dumps(prepare(json.loads(base64.b64decode(sys.argv[1], validate=True)))))
