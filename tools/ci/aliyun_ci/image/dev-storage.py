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
import hashlib
import json
import os
from pathlib import Path
import pwd
import re
import subprocess
import sys
import tempfile
import time
import uuid


MOUNT = Path('/srv/novarocks-dev')
RECORD = Path('/etc/novarocks-dev/storage.json')
LABEL = 'novarocks-dev'
FSTAB = Path('/etc/fstab')
SYSTEM = Path('/')
SYSTEM_TOOLS = 'system-tools'
IMAGE_INFO = Path('/opt/novarocks-dev/image.json')
# Supplied by the controller from the same trusted preparation as this script.
BUILD_PROBE: bytes


def output(*args):
    return subprocess.check_output([str(a) for a in args], text=True).strip()


def select_device(disk, *, strict_serial=False, require_serial=False):
    devices = json.loads(output('lsblk', '--json', '--tree', '--bytes', '-o',
                                'NAME,PATH,TYPE,SIZE,SERIAL,MOUNTPOINTS,MAJ:MIN'))['blockdevices']
    serials = {disk['DiskId'], disk['DiskId'].removeprefix('d-')}
    named = [d for d in devices if d['type'] == 'disk' and (d.get('serial') or '').strip() in serials]
    if not named and not require_serial:
        cloud = disk.get('Device') or ''
        if not re.fullmatch('/dev/(?:x?v|s)d[b-z]', cloud):
            raise ValueError('cloud disk lacks an exact guest device or serial mapping')
        named = [d for d in devices if d['path'] in {cloud, cloud.replace('/dev/xvd', '/dev/vd')}
                 and d['type'] == 'disk' and (not strict_serial or not (d.get('serial') or '').strip())]
    if len(named) != 1 or int(named[0]['size']) != disk['Size'] * 1024**3 or named[0].get('children'):
        raise ValueError('data disk has unexpected size, partitions or guest identity')
    return named[0]


def mountpoint(path):
    run = subprocess.run(['findmnt', '-n', '--mountpoint', path, '-o', 'UUID,FSROOT,MAJ:MIN'],
                         text=True, stdout=subprocess.PIPE, check=False)
    if run.returncode not in (0, 1):
        raise ValueError(f'cannot inspect mount {path}')
    return run.stdout.split()


def save_record(record):
    # Persist the original disk and format intent before mkfs. Never expose partial JSON.
    RECORD.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode='w', dir=RECORD.parent, delete=False) as stream:
        pending = Path(stream.name)
        try:
            json.dump(record, stream)
            stream.flush()
            os.fchmod(stream.fileno(), 0o644)
            os.fsync(stream.fileno())
            os.replace(pending, RECORD)
            parent = os.open(RECORD.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(parent)
            finally:
                os.close(parent)
        finally:
            pending.unlink(missing_ok=True)


def stores_for(home, layout):
    if layout == SYSTEM_TOOLS:
        return {'tasks': home / '.novarocks-dev', 'cargo-registry': home / '.cargo/registry',
                'cargo-git': home / '.cargo/git'}
    return {'cargo': home / '.cargo', 'rustup': home / '.rustup', 'fixture': home / '.cache/novarocks',
            'tasks': home / '.novarocks-dev', 'docker': Path('/var/lib/docker'), 'containerd': Path('/var/lib/containerd')}


def check_system_tools(home):
    protected = (home, home / '.cargo', home / '.cargo/bin', home / '.rustup', home / '.cache/novarocks',
                 SYSTEM / 'var/lib/docker', SYSTEM / 'var/lib/containerd')
    root_fs = SYSTEM.stat().st_dev
    for path in protected:
        if path.resolve() != path:
            raise ValueError(f'system tool location is a symlink: {path}')
        parent = path
        while not parent.exists():
            parent = parent.parent
        if parent.stat().st_dev != root_fs:
            raise ValueError(f'tool location is outside the system filesystem: {path}')
    for line in FSTAB.read_text().splitlines():
        fields = line.split('#', 1)[0].split()
        if len(fields) >= 2 and Path(fields[1]) in protected:
            raise ValueError('worker fstab would relocate preinstalled tools')


def retained_identity(args, dev, home, device, probe, metadata, recorded):
    disk = args['disk']
    stores = stores_for(home, SYSTEM_TOOLS)
    identity = dict(disk_id=disk['DiskId'], size_gib=disk['Size'], uuid=str(uuid.UUID(args['initial_uuid'])),
                    label=LABEL, user=dev.pw_name, uid=dev.pw_uid, gid=dev.pw_gid, home=str(home),
                    root=str(MOUNT), bindings={k: str(v) for k, v in stores.items()})
    volume = args['volume']
    if volume is not None and volume != identity:
        raise ValueError('original filesystem account, path or disk identity differs')
    if recorded and any(recorded.get(k) != v for k, v in identity.items()):
        raise ValueError('local binding conflicts with original work disk')
    for line in FSTAB.read_text().splitlines():
        fields = line.split('#', 1)[0].split()
        if len(fields) >= 2 and (Path(fields[1]) in (MOUNT, *stores.values())
                                or fields[0] in (device['path'], 'UUID=' + identity['uuid'], 'LABEL=' + LABEL)):
            raise ValueError('retained work disk cannot be mounted through fstab')
    for target in (MOUNT, *stores.values()):
        if target.resolve() != target or (target.exists() and not mountpoint(target) and any(target.iterdir())):
            raise ValueError(f'retained work disk conflicts with existing path: {target}')
    if probe.returncode == 0:
        if (metadata.get('UUID'), metadata.get('TYPE'), metadata.get('LABEL')) != (identity['uuid'], 'ext4', LABEL):
            raise ValueError('retained filesystem probe does not match original identity')
        state = 'formatted'
    elif 'snapshot' in args or volume is not None or (recorded and recorded['format_state'] != 'pending'):
        raise ValueError('previously initialized work disk has no filesystem')
    else:
        state = 'pending'
    record = dict(identity, layout=SYSTEM_TOOLS, format_state=state)
    if 'snapshot' not in args and record != recorded:
        save_record(record)
    return record


def ext4_state(path, *, capacity=False):
    header = output('env', 'LC_ALL=C', 'dumpe2fs', '-h', path)
    fields = {key.strip(): value.strip() for key, value in
              (line.split(':', 1) for line in header.splitlines() if ':' in line)}
    features = fields['Filesystem features'].split()
    if (fields['Filesystem state'] != 'clean' or 'has_journal' not in features
            or 'journal_dev' in features or int(fields.get('FS Error count', '0'))):
        raise ValueError('ext4 requires inspection beyond journal recovery')
    result = {'state': fields['Filesystem state'], 'needs_recovery': 'needs_recovery' in features}
    if capacity:
        result.update(block_count=int(fields['Block count']), block_size=int(fields['Block size']))
    return result


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'),
                                     allow_nan=False).encode()).hexdigest()


def actual_tools(dev, home, channel):
    cargo = home / '.cargo'
    env = dict(HOME=str(home), CARGO_HOME=str(cargo), RUSTUP_HOME=str(home / '.rustup'),
               RUSTUP_TOOLCHAIN=channel, LANG='C.UTF-8', PATH=str(cargo / 'bin') + ':/usr/local/bin:/usr/bin:/bin')
    return json.loads(subprocess.check_output(
        ['/usr/bin/python3', '-I', '-', 'tools'], input=BUILD_PROBE, user=dev.pw_uid, group=dev.pw_gid,
        extra_groups=[], cwd=home, env=env))


def check_snapshot(args, dev, home):
    selected = args['snapshot']
    marker, manifest = MOUNT / 'build-marker.json', MOUNT / 'build-manifest.json'
    if any(p.is_symlink() or not p.is_file() for p in (marker, manifest)):
        raise ValueError('snapshot requires regular marker and manifest files')
    expected = dict(schema=1, request_id=selected['request_id'], disk_id=selected['source_disk_id'],
                    key=selected['key'], manifest_sha256=selected['manifest_sha256'])
    raw = manifest.read_bytes()
    if json.loads(marker.read_bytes()) != expected or hashlib.sha256(raw).hexdigest() != expected['manifest_sha256']:
        raise ValueError('snapshot marker or manifest digest mismatch')
    data = json.loads(raw)
    binding = data['compatibility']
    fields = binding['fields']
    checkout = home / '.novarocks-dev/build/checkout'
    paths = dict(home=str(home), checkout=str(checkout), target=str(checkout / 'target'),
                 cargo_home=str(home / '.cargo'), rustup_home=str(home / '.rustup'))
    if (data['schema'] != 1 or data['source']['sha'] != selected['git_sha']
            or (data['owner']['uid'], data['owner']['gid']) != (dev.pw_uid, dev.pw_gid)
            or binding['key'] != selected['key'] or digest(fields) != selected['key'] or fields['schema'] != 1
            or digest(paths) != selected['layout_sha256'] or fields['layout'] != paths):
        raise ValueError('snapshot source, layout or compatibility key mismatch')
    for name in (*stores_for(home, SYSTEM_TOOLS), 'tasks/build/checkout', 'tasks/build/checkout/target'):
        path = MOUNT / name
        if (path.resolve() != path or not path.is_dir()
                or (path.stat().st_uid, path.stat().st_gid) != (dev.pw_uid, dev.pw_gid)):
            raise ValueError('invalid snapshot build directory or owner')
    image = json.loads(IMAGE_INFO.read_bytes())
    channel = selected['rust_version']
    if (image['preparation_sha'] != args['preparation_sha'] or image['home'] != str(home)
            or (image['user'], image['uid'], image['gid']) != (dev.pw_name, dev.pw_uid, dev.pw_gid)
            or fields['build']['channel'] != channel or fields['tools']['rust_version'] != channel
            or fields['tools'] != image['build_tools'] or fields['tools'] != actual_tools(dev, home, channel)):
        raise ValueError('snapshot environment differs from the active system image')


def inspect_snapshot(args, dev, home, device, identity):
    path = device['path']
    if ext4_state(path)['needs_recovery']:
        raise ValueError('snapshot must be clean before read-only inspection')
    MOUNT.mkdir(parents=True, exist_ok=True)
    mounted = mountpoint(MOUNT)
    if not mounted:
        if any(device.get('mountpoints') or []):
            raise ValueError('snapshot device is already in use')
        subprocess.run(['mount', '-t', 'ext4', '-o', 'ro,noload,nodev,nosuid,noexec', path, MOUNT], check=True)
    if (mountpoint(MOUNT) != identity
            or 'ro' not in output('findmnt', '-n', '-o', 'OPTIONS', '--mountpoint', MOUNT).split(',')):
        raise ValueError('snapshot inspection requires the original read-only mount')
    try:
        check_snapshot(args, dev, home)
    finally:
        subprocess.run(['umount', '--', MOUNT], check=True)


def snapshot_capacity(args, path):
    # Online ext4 growth may already have completed when the preceding command was interrupted.
    target = args['disk']['Size'] * 1024**3
    original = args['snapshot']['size_gib'] * 1024**3
    state = ext4_state(path, capacity=True)
    if (target > original and state['block_count'] * state['block_size'] == original
            and args['first_attempt'] and args['volume'] is None):
        output('resize2fs', path)
        state = ext4_state(path, capacity=True)
    if state['block_count'] * state['block_size'] != target:
        raise ValueError('restored ext4 capacity differs from the requested disk size')
    return state


def check_writable(target):
    options = output('findmnt', '-n', '--mountpoint', target, '-o', 'FSTYPE,OPTIONS').split()
    if len(options) != 2 or options[0] != 'ext4' or 'rw' not in options[1].split(','):
        raise ValueError('retained filesystem must be mounted read-write')


def mount_retained(path, mount_identity):
    mounted = mountpoint(MOUNT)
    if mounted and mounted != mount_identity:
        raise ValueError('unexpected retained volume already mounted')
    before = ext4_state(path)
    replay = not mounted and before['needs_recovery']
    if not mounted:
        start = time.time()
        subprocess.run(['mount', '-t', 'ext4', path, MOUNT], check=True)
    if mountpoint(MOUNT) != mount_identity:
        raise ValueError('retained volume mount source changed')
    check_writable(MOUNT)
    after = ext4_state(path)
    evidence = {'before': before, 'after': after, 'already_mounted': bool(mounted), 'replayed': replay}
    if replay:
        lines = output('journalctl', '--no-pager', '-k', '-o', 'cat', '--since', f'@{start:.6f}')
        messages = [s for s in lines.splitlines() if 'EXT4-fs (' + Path(path).name + ')' in s]
        if not any('recovery complete' in line for line in messages):
            raise ValueError('kernel journal replay was not confirmed')
        evidence['kernel'] = messages
    return evidence


def unmount_retained(path, number, record, stores):
    # Check all sources before the first unmount. No lazy or forced unmount.
    bindings = [*reversed(list(stores.items())), ('', MOUNT)]
    for name, target in bindings:
        current = mountpoint(target)
        if current and current != [record['uuid'], '/' + name, number]:
            raise ValueError('refusing to unmount another volume')
    for _, target in bindings:
        if mountpoint(target):
            subprocess.run(['umount', '--', target], check=True)
        if mountpoint(target):
            raise ValueError('retained volume is still mounted')
    after = ext4_state(path)
    if after['needs_recovery']:
        raise ValueError('work disk was not cleanly unmounted')
    return {'disk_id': record['disk_id'], 'uuid': record['uuid'], 'unmounted': True, 'ext4': after}


def prepare(args):
    layout = args.get('layout')
    retained = 'initial_uuid' in args
    if retained and (layout != SYSTEM_TOOLS or 'volume' not in args):
        raise ValueError('retained disk requires original volume information')
    if layout not in (None, SYSTEM_TOOLS) or args['mode'] not in ('cold', 'prebaked'):
        raise ValueError('unknown development storage layout or startup mode')
    disk = args['disk']
    snapshot = args.get('snapshot')
    if 'snapshot' in args and (not retained or args['mode'] != 'prebaked' or not snapshot
            or snapshot['source'] != 'snapshot' or not snapshot['snapshot_id']
            or snapshot['uuid'] != args['initial_uuid'] or disk['DiskId'] == snapshot['source_disk_id']
            or disk['Size'] < snapshot['size_gib']):
        raise ValueError('invalid retained build snapshot request')
    if layout == SYSTEM_TOOLS and (disk.get('Type') != 'data' or disk.get('DeleteWithInstance') is not (not retained)
            or (disk.get('SourceSnapshotId') or None) != (snapshot['snapshot_id'] if snapshot else None)
            or any(disk.get(k) not in (None, '') for k in ('SnapshotId', 'SourceDiskId', 'ImageId'))
            or not re.fullmatch(r'd-[A-Za-z0-9-]+', str(disk.get('DiskId', '')))
            or type(disk.get('Size')) is not int or disk['Size'] <= 0):
        raise ValueError('system-tools requires the exact fresh disposable task disk or the original retained disk')
    if MOUNT.resolve() != MOUNT or RECORD.resolve() != RECORD:
        raise ValueError('storage control path is a symlink')
    if args.get('unmount') and (not retained or not args.get('volume')):
        raise ValueError('cannot unmount an unidentified retained volume')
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
    if home.resolve() != home:
        raise ValueError('development home is a symlink')
    if layout == SYSTEM_TOOLS:
        check_system_tools(home)
    device = select_device(disk, strict_serial=layout == SYSTEM_TOOLS, require_serial=retained)
    if layout == SYSTEM_TOOLS:
        allowed = {str(p) for p in (MOUNT, *stores_for(home, layout).values())}
        if any(point and point not in allowed for point in device.get('mountpoints') or []):
            raise ValueError('task data disk is mounted outside the expected worker paths')
    number = device.get('maj:min')
    if not isinstance(number, str) or not re.fullmatch(r'[0-9]+:[0-9]+', number):
        raise ValueError('selected data disk lacks a kernel device identity')
    path = device['path']
    probe = subprocess.run(['blkid', '-p', '-o', 'export', path], text=True, capture_output=True)
    if probe.returncode not in (0, 2):
        raise ValueError('cannot inspect data disk filesystem')
    metadata = dict(l.split('=', 1) for l in probe.stdout.splitlines() if '=' in l)
    recorded = None
    if RECORD.exists():
        recorded = json.loads(RECORD.read_text())
        if not isinstance(recorded, dict) or not recorded.get('uuid'):
            raise ValueError('invalid saved disk binding')
    if retained:
        previous = recorded
        recorded = retained_identity(args, dev, home, device, probe, metadata, recorded)
        if snapshot:
            recorded['snapshot'] = snapshot
            if previous and previous != recorded:
                raise ValueError('local storage receipt differs from the original snapshot')
            if not previous:
                if args['volume'] is None:
                    inspect_snapshot(args, dev, home, device, [recorded['uuid'], '/', number])
                save_record(recorded)
    elif recorded is None:
        if ((layout is None and args['mode'] != 'cold') or probe.returncode != 2 or metadata
                or any(device.get('mountpoints') or [])):
            raise ValueError('new filesystem requires an unused blank task data disk')
        if json.loads(output('wipefs', '--json', '--output', 'TYPE', path))['signatures']:
            raise ValueError('refusing to initialize a disk with existing signatures')
        recorded = {'uuid': str(uuid.uuid4()), 'label': LABEL, 'user': dev.pw_name, 'home': str(home)}
        if layout == SYSTEM_TOOLS:
            recorded.update(layout=layout, disk_id=disk['DiskId'], size_gib=disk['Size'], format_state='pending')
        save_record(recorded)
    if (recorded.get('user') != dev.pw_name or recorded.get('home') != str(home)
            or recorded.get('label') != LABEL or recorded.get('layout') != layout):
        raise ValueError('disk binding belongs to a different layout or account')
    if layout == SYSTEM_TOOLS and (recorded.get('disk_id') != disk['DiskId']
            or recorded.get('size_gib') != disk['Size'] or recorded.get('format_state') not in ('pending', 'formatted')):
        raise ValueError('disk binding belongs to a different task volume')
    if args.get('unmount'):
        return unmount_retained(path, number, recorded, stores_for(home, layout))
    if not snapshot and probe.returncode == 2:
        may_format = recorded.get('format_state') == 'pending' if layout == SYSTEM_TOOLS else args['mode'] == 'cold'
        signatures = json.loads(output('wipefs', '--json', '--output', 'TYPE', path))['signatures']
        if not may_format or metadata or signatures or any(device.get('mountpoints') or []):
            raise ValueError('only the original blank task volume awaiting initialization can be formatted')
        subprocess.run(['mkfs.ext4', '-q', '-L', LABEL, '-U', recorded['uuid'], path], check=True)
    if (output('blkid', '-s', 'UUID', '-o', 'value', path) != recorded['uuid']
            or output('blkid', '-s', 'LABEL', '-o', 'value', path) != LABEL
            or output('blkid', '-s', 'TYPE', '-o', 'value', path) != 'ext4'):
        raise ValueError('data volume differs from its recorded filesystem')
    if layout == SYSTEM_TOOLS and recorded['format_state'] == 'pending':
        recorded['format_state'] = 'formatted'
        save_record(recorded)
    MOUNT.mkdir(parents=True, exist_ok=True)
    if retained:
        recovery = mount_retained(path, [recorded['uuid'], '/', number])
        if snapshot:
            recovery['capacity'] = snapshot_capacity(args, path)
    elif not mountpoint(MOUNT):
        if any(MOUNT.iterdir()):
            raise ValueError('data mount would cover existing files')
        subprocess.run(['mount', '-t', 'ext4', path, MOUNT], check=True)
    if mountpoint(MOUNT) != [recorded['uuid'], '/', number]:
        raise ValueError('unexpected data mount')
    entries = [(MOUNT, f"UUID={recorded['uuid']} {MOUNT} ext4 defaults 0 2")]
    stores = stores_for(home, layout)
    for name, target in stores.items():
        source = MOUNT / name
        if source.resolve() != source or target.resolve() != target:
            raise ValueError('storage target is a symlink')
        if not source.exists():
            if retained and (snapshot or args['volume'] is not None):
                raise ValueError('retained work disk lacks an original directory')
            source.mkdir()
            if target.is_relative_to(home):
                os.chown(source, dev.pw_uid, dev.pw_gid)
        elif retained and (not source.is_dir() or (source.stat().st_uid, source.stat().st_gid) != (dev.pw_uid, dev.pw_gid)):
            raise ValueError('retained work directory has an unexpected owner')
        if not target.parent.exists():
            if target.parent not in (home / '.cache', home / '.cargo'):
                raise ValueError('unexpected storage parent')
            target.parent.mkdir()
            os.chown(target.parent, dev.pw_uid, dev.pw_gid)
        target.mkdir(exist_ok=True)
        if not mountpoint(target):
            if any(target.iterdir()):
                raise ValueError(f'data bind mount would cover existing files: {target}')
            subprocess.run(['mount', '--bind', source, target], check=True)
        if mountpoint(target) != [recorded['uuid'], '/' + name, number]:
            raise ValueError(f'unexpected data binding for {target}')
        if retained:
            check_writable(target)
        entries.append((target, f'{source} {target} none bind,x-systemd.requires-mounts-for={MOUNT} 0 0'))
    if retained:
        return {**recorded, 'device': path, 'recovery': recovery}
    fstab = FSTAB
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
