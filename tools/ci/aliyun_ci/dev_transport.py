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


"""SSH event transport for the original ECS via pinned OpenSSH or an official Workbench login."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import timedelta
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import selectors
import shlex
import subprocess
import time

from . import cloud_command
from .plan import parse_time, timestamp


class AssistantRestarted(RuntimeError):
    """The command observer stopped without establishing the guest outcome."""


def preparation_archive(sha, directory):
    repo = Path(__file__).resolve().parents[3]
    resolved = subprocess.check_output(['git', '-C', repo, 'rev-parse', '--verify', sha + '^{commit}'],
                                       text=True).strip()
    if resolved != sha:
        raise ValueError('trusted preparation SHA is not the exact local commit')
    archive = directory / 'preparation.tar.gz'
    with archive.open('xb') as target:
        subprocess.run(['git', '-C', repo, 'archive', '--format=tar.gz', sha], stdout=target, check=True)
    return archive


UPLOAD = r'''set -eu
umask 077
mkdir -p -- "$1"
tmp=$(mktemp "$1/.upload.XXXXXXXX")
trap 'rm -f "$tmp"' EXIT
cat > "$tmp"
test "$(sha256sum "$tmp" | cut -d' ' -f1)" = "$3"
ln "$tmp" "$1/$2" 2>/dev/null || test "$(sha256sum "$1/$2" | cut -d' ' -f1)" = "$3"
'''

INSTALL = r'''set -eu
umask 022
base=/opt/novarocks-dev/preparations
install -d -m 0755 -o root -g root "$base"
exec 9>"$base/.install.lock"
flock -x 9
dst="$base/$1"
if [ -e "$dst" ]; then
  test "$(cat "$dst/.archive-sha256")" = "$2"
  exit
fi
tmp=$(mktemp -d "$base/.prepare.XXXXXXXX")
trap 'rm -rf "$tmp"' EXIT
runuser -u "$3" -- cat -- "$4" > "$tmp/source"
test "$(sha256sum "$tmp/source" | cut -d' ' -f1)" = "$2"
mkdir "$tmp/tree"
tar --no-same-owner --no-same-permissions -xzf "$tmp/source" -C "$tmp/tree"
printf '%s\n' "$2" > "$tmp/tree/.archive-sha256"
chmod -R a+rX,go-w "$tmp/tree"
chmod 0755 "$tmp/tree"
mv -T "$tmp/tree" "$dst"
'''

GRANT = r'''set -eu
umask 077
if ! command -v visudo >/dev/null || ! command -v python3 >/dev/null; then
  test "$6" = cold
  export DEBIAN_FRONTEND=noninteractive
  apt-get update && apt-get install -y --no-install-recommends sudo python3
fi
records=/var/lib/novarocks-dev/rounds
install -d -m 0700 -o root -g root "$records"
receipt="$records/$4.json"
tmp=$(mktemp "$records/.receipt.XXXXXXXX")
policy=$(mktemp /etc/sudoers.d/.novarocks-dev.XXXXXXXX)
trap 'rm -f "$tmp" "$policy"' EXIT
runuser -u "$1" -- cat -- "$2/request.json" > "$tmp"
test "$(sha256sum "$tmp" | cut -d' ' -f1)" = "$3"
ln "$tmp" "$receipt" 2>/dev/null || test "$(sha256sum "$receipt" | cut -d' ' -f1)" = "$3"
helper="$5/tools/ci/aliyun_ci/instance/dev_privileged.py"
test -f "$helper"
for operation in git prepare start cancel; do
  printf '%s ALL=(root) NOPASSWD: /usr/bin/python3 -I %s %s --round-dir %s\n' "$1" "$helper" "$operation" "$2"
done > "$policy"
chmod 0440 "$policy"
visudo -cf "$policy"
mv -fT "$policy" "/etc/sudoers.d/novarocks-dev-$4"
'''

ACCOUNT = r'''set -eu
umask 077
keys=$(mktemp /run/.novarocks-ssh.XXXXXXXX)
trap 'rm -f "$keys"' EXIT
if [ "$3" = public-key ]; then
  printf '%s %s\n' "$4" "$5" > "$keys"
  test "$(ssh-keygen -lf "$keys" -E sha256 | awk '{print $2}')" = "$6"
else
  source_home=$(getent passwd "$4" | cut -d: -f6)
  test -n "$source_home"
  runuser -u "$4" -- cat -- "$source_home/.ssh/authorized_keys" > "$keys"
fi
test -s "$keys"
if ! id "$1" >/dev/null 2>&1; then
  test ! -e "$2"
  useradd --create-home --home-dir "$2" --shell /bin/bash "$1"
fi
test "$(getent passwd "$1" | cut -d: -f6)" = "$2"
# Never follow a developer-controlled path with root write authority.
runuser -u "$1" -- sh -c '
  set -eu
  umask 077
  mkdir -p "$1/.ssh"
  dest="$1/.ssh/authorized_keys"
  touch "$dest"
  while IFS= read -r line; do
    if test -n "$line" && ! grep -Fxq -- "$line" "$dest"; then
      printf "%s\n" "$line" >> "$dest"
    fi
  done' account-keys "$2" < "$keys"
'''


PROBE = r'''set -eu
. /etc/os-release
test "$ID" = ubuntu && test "$VERSION_ID" = 24.04 && test "$(uname -m)" = x86_64
test "$(id -un)" = "$1" && test "$HOME" = "$2"
printf '%s %s %s\n' "$ID" "$VERSION_ID" "$(uname -m)"
'''


@contextmanager
def guest_connection(factory, config, ecs, opening, instance, directory, timeline, now, sleep, *, oss=None):
    retained = 'disk_owner' in opening
    if retained:
        from . import dev_cloud as cloud, dev_disk
        dev_disk.require_current(config, oss, opening)
        disk = dev_disk.original(config, oss, opening)
        if not disk:
            raise ValueError('no original work disk receipt')
        volume_key = dev_disk.root(config, opening) + '/volume.json'
        volume = cloud.optional(oss, volume_key)
        if 'handoff_from' in opening and not volume:
            raise ValueError('an inherited work disk requires its original filesystem receipt')
        opening = dict(opening, original_disk_id=disk['disk_id'], volume=volume)
    guest = factory(config, ecs, opening, instance, directory, timeline, now, sleep)
    try:
        if retained:
            record = guest.storage['layout']
            identity = {k: record[k] for k in ('disk_id', 'uuid', 'label', 'size_gib', 'user', 'home', 'uid', 'gid', 'root', 'bindings')}
            if (record['format_state'] != 'formatted' or identity['disk_id'] != disk['disk_id']
                    or identity['uuid'] != disk['request']['uuid']):
                raise ValueError('mounted filesystem differs from original work disk')
            original = volume if volume is not None else cloud.elect(oss, volume_key, identity)
            if dict(original, size_gib=None) != dict(identity, size_gib=None):
                raise ValueError('mounted filesystem differs from original work disk')
            observation = cloud.attempt_root(config, opening) + '/storage/' + timeline.observer + '.json'
            cloud.elect(oss, observation, guest.storage)
        yield guest
    finally:
        close = getattr(guest, 'close', None)
        if close:
            close()


class SSHGuest:
    def __init__(self, config, ecs, opening, instance, directory, timeline, now, sleep):
        self.config, self.ecs, self.opening = config, ecs, opening
        self.instance_id, self.timeline, self.now, self.sleep = instance['InstanceId'], timeline, now, sleep
        self.directory = directory
        self.directory.mkdir(parents=True, exist_ok=True)
        recovery_end = now() + timedelta(minutes=config['deadline']['teardown_reserve_minutes'])
        self.control_deadline = timestamp(max(parse_time(opening['auto_release']), recovery_end))
        self.start_process = self.workbench = None
        ssh = config['ssh']
        self.user, self.home = opening['ssh']['user'], opening['ssh']['home']
        addresses = instance.get('VpcAttributes', {}).get('PrivateIpAddress', {}).get('IpAddress', [])
        if not addresses:
            raise ValueError('running instance has no private VPC address')
        host = str(ipaddress.ip_address(addresses[0]))
        if ssh.get('transport') == 'workbench':
            from .dev_workbench import WorkbenchSSH
            self.workbench = WorkbenchSSH(ssh, config['region'], self.instance_id, self.user, self.home,
                                          [str(ipaddress.ip_address(a)) for a in addresses], self._timeout)
            self._cloud('test -r /etc/os-release && uname -m', 'remote-readiness')
            timeline.mark('Tremote')
        elif 'known_hosts' in ssh:
            trusted = Path(ssh['known_hosts']).expanduser().resolve(strict=True)
            self._cloud('test -r /etc/os-release && uname -m', 'remote-readiness')
            timeline.mark('Tremote')
        else:
            key = self._cloud('cat /etc/ssh/ssh_host_ed25519_key.pub', 'host-key')
            timeline.mark('Tremote')
            parts = key.strip().split()
            if len(parts) < 2 or parts[0] != 'ssh-ed25519' or not re.fullmatch(r'[A-Za-z0-9+/]+=*', parts[1]):
                raise ValueError('Cloud Assistant returned an invalid SSH host public key')
            trusted = directory / 'known_hosts'
            trusted.write_text(f'{host} {parts[0]} {parts[1]}\n')
            trusted.chmod(0o600)
        from . import dev_storage
        def prepare_storage(script, name):
            if opening['template']['mode'] == 'cold':
                script = ('set -eu\nif ! test -x /usr/bin/python3; then export DEBIAN_FRONTEND=noninteractive; '
                          'apt-get update && apt-get install -y --no-install-recommends python3; fi\n' + script)
            return self._cloud(script, name)

        disk = self.storage = dev_storage.prepare_guest(config, ecs, opening, self.instance_id, prepare_storage)
        (directory / 'storage.json').write_text(json.dumps(disk, sort_keys=True) + '\n')
        key = None if self.workbench else opening['ssh'].get('public_key')
        source_account = None if self.workbench else opening['ssh'].get('bootstrap_from')
        key_args = None
        if key:
            key_args = ['public-key', key['algorithm'], key['body'], key['fingerprint']]
        elif source_account and source_account != self.user:
            key_args = ['image-account', source_account]
        if key_args:
            self._cloud(shlex.join(['sh', '-c', ACCOUNT, 'bootstrap-development-account', self.user, self.home,
                                    *key_args]), 'development-account')
        if self.workbench:
            # A system-only cold image may still need the frozen account. Official
            # Workbench passwordless login owns its own access and needs no key material.
            script = 'set -eu; if ! id "$1" >/dev/null 2>&1; then test ! -e "$2"; ' \
                     'useradd --create-home --home-dir "$2" --shell /bin/bash "$1"; fi; ' \
                     'test "$(getent passwd "$1" | cut -d: -f6)" = "$2"'
            self._cloud(shlex.join(['sh', '-c', script, 'verify-development-account', self.user, self.home]),
                        'development-account')
            self.workbench.open()
        else:
            self.ssh = ['ssh', '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes', '-o',
                        'UserKnownHostsFile=' + str(trusted), '-o', 'GlobalKnownHostsFile=/dev/null',
                        '-o', 'ConnectTimeout=10', '-o', 'ForwardAgent=no', '-o', 'ServerAliveInterval=10',
                        '-o', 'ServerAliveCountMax=3']
            if 'proxy_jump' in ssh:
                self.ssh.extend(['-J', ssh['proxy_jump']])
            if 'identity_file' in ssh:
                self.ssh.extend(['-o', 'IdentitiesOnly=yes', '-i', str(Path(ssh['identity_file']).expanduser())])
            self.ssh.extend(['--', self.user + '@' + host])
        while True:
            try:
                facts = self._run(['sh', '-c', PROBE, 'probe', self.user, self.home]).decode().strip()
                if facts != 'ubuntu 24.04 x86_64':
                    raise ValueError('SSH session did not execute the verified Ubuntu 24.04 account probe')
                timeline.mark('Tremote')
                host = {'instance_id': self.instance_id, 'verified_system': facts,
                        'development_account': self.user, 'home': self.home,
                        'ssh_public_key_fingerprint': key['fingerprint'] if key else None,
                        'ssh_transport': 'workbench' if self.workbench else 'ssh'}
                (self.directory / 'host.json').write_text(json.dumps(host, sort_keys=True) + '\n')
                break
            except subprocess.CalledProcessError as error:
                if error.returncode != 255 or self._timeout() <= 5:
                    self.close()
                    raise
                sleep(3)
            except BaseException:
                self.close()
                raise

    def close(self):
        if self.workbench:
            self.workbench.close()

    def _timeout(self):
        seconds = (parse_time(self.control_deadline) - self.now()).total_seconds()
        if seconds <= 0:
            raise TimeoutError('original instance observation deadline has expired')
        return seconds

    def _cloud(self, script, name):
        def persist(value):
            (self.directory / (name + '.json')).write_text(json.dumps(value, sort_keys=True) + '\n')
        command = cloud_command.dispatch(self.config, self.ecs, self.instance_id, script, self.control_deadline,
                                         persist=persist, now=self.now, sleep=self.sleep)
        result = cloud_command.wait(self.config, self.ecs, command, now=self.now, sleep=self.sleep)
        if result['status'] == 'Terminated' and result.get('error_code') == 'ClientRestarted':
            raise AssistantRestarted(f'Cloud Assistant restarted during {name}; original outcome unknown')
        if result['status'] != 'Success' or result['exit_code'] != 0 or result.get('dropped'):
            raise ValueError(f'trusted Cloud Assistant operation {name} failed or returned truncated output')
        return result['output']

    def _run(self, args, *, stdin=None):
        if self.workbench:
            if stdin is not None:
                raise ValueError('Workbench file inputs must use the official upload operation')
            return self.workbench.run(args)
        return subprocess.run([*self.ssh, shlex.join(args)], stdin=stdin or subprocess.DEVNULL,
                              stdout=subprocess.PIPE, check=True, timeout=self._timeout()).stdout

    def _upload(self, directory, name, path):
        if self.workbench:
            return self.workbench.upload(directory, name, path)
        with path.open('rb') as data:
            digest = hashlib.file_digest(data, 'sha256').hexdigest()
            data.seek(0)
            self._run(['sh', '-c', UPLOAD, 'upload', directory, name, digest], stdin=data)
        return digest

    def read_file(self, remote):
        if self.workbench:
            return self.workbench.read_file(remote, self.directory)
        return self._run(['cat', '--', str(remote)])

    def configure_registry(self):
        # Run as the verified developer before the pinned preparation uses Cargo.
        repo = Path(__file__).resolve().parents[3]
        revision = self.opening['preparation_sha']
        program = subprocess.check_output(['git', '-C', repo, 'show',
                                           revision + ':tools/ci/aliyun_ci/instance/dev_registry.py'], text=True)
        report = self._run(['/usr/bin/python3', '-I', '-c', program, self.home,
                            self.opening['cargo_registry']])
        (self.directory / 'cargo-registry.json').write_bytes(report)

    def stage(self, request, archive, bundle_dir):
        if 'disk_owner' in self.opening:
            self.configure_registry()
        self.timeline.mark('transfer_start')
        destination = request['round_dir']
        # The bootstrap is copied as the unprivileged user; root consumes only a
        # separately copied and verified archive. Candidate files never enter it.
        sha = request['preparation_sha']
        with archive.open('rb') as source:
            digest = hashlib.file_digest(source, 'sha256').hexdigest()
        marker = request['preparation_root'] + '/.archive-sha256'
        commands = ['set -eu']
        if self._run(['sh', '-c', 'if test -r "$1"; then cat "$1"; fi', 'check', marker]).decode().strip() != digest:
            self._upload(destination, 'preparation.tar.gz', archive)
            commands.append(shlex.join(['sh', '-c', INSTALL, 'install-preparation', sha, digest, self.user,
                                        destination + '/preparation.tar.gz']))
        for name in ('source.bundle', 'source.json'):
            self._upload(destination, name, bundle_dir / name)
        request_path = self.directory / 'request.json'
        request_path.write_text(json.dumps(request, sort_keys=True) + '\n')
        request_digest = self._upload(destination, 'request.json', request_path)
        path_digest = hashlib.sha256(destination.encode()).hexdigest()
        commands.append(shlex.join(['sh', '-c', GRANT, 'authorize-original-round', self.user, destination,
                                    request_digest, path_digest, request['preparation_root'], request['image_mode']]))
        self._cloud('\n'.join(commands), 'prepare-round')
        self.timeline.mark('transfer_end')

    def _operation(self, request, name):
        return ['/usr/bin/python3', '-I', request['preparation_root'] + '/tools/ci/aliyun_ci/instance/dev_round.py', name,
                '--round-dir', request['round_dir']]

    def start(self, request):
        # Continue reading the already-attached event pipe while start awaits its
        # remote response on a separate connection.
        if self.workbench:
            return self.workbench.start(self._operation(request, 'start'))
        self.start_process = subprocess.Popen([*self.ssh, shlex.join(self._operation(request, 'start'))],
                                               stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL)

    def status(self, request):
        return json.loads(self._run(self._operation(request, 'status')))

    def cancel(self, request):
        return json.loads(self._run(self._operation(request, 'cancel')))

    def collect(self, request):
        if self.workbench:
            self._run(['sh', '-c', 'exec "$@" > /dev/null', 'finalize-archive', *self._operation(request, 'collect')])
            return self.read_file(request['round_dir'] + '/evidence.tar.gz')
        return self._run(self._operation(request, 'collect'))

    @contextmanager
    def observe(self, request):
        command = self._operation(request, 'observe')
        if self.workbench:
            with self.workbench.observe(command, self.workbench.check_start) as events:
                yield events
            return
        process = subprocess.Popen([*self.ssh, shlex.join(command)], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE)
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(process.stdout, selectors.EVENT_READ)

                def events():
                    pending = b''
                    while True:
                        if not selector.select(timeout=min(1, self._timeout())):
                            if self.start_process and self.start_process.poll() not in (None, 0):
                                raise ConnectionError('start response was lost; inspect the original dispatch')
                            continue
                        chunk = os.read(process.stdout.fileno(), 65536)
                        if not chunk:
                            if pending or process.wait(timeout=self._timeout()) != 0:
                                raise ConnectionError('SSH observation stopped without a complete guest stream')
                            return
                        pending += chunk
                        while b'\n' in pending:
                            line, pending = pending.split(b'\n', 1)
                            received = time.monotonic_ns()
                            yield json.loads(line), received

                yield events()
        finally:
            process.stdout.close()
            for child in (process, self.start_process):
                if child is not None and child.poll() is None:
                    child.terminate()
                    try:
                        child.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        child.kill()
                        child.wait()
