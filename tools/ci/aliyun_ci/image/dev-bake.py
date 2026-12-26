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

"""Collect immutable development-image facts and sanitize a dedicated ECS builder."""
from __future__ import annotations

import argparse
import grp
import json
import os
from pathlib import Path
import platform
import pwd
import re
import subprocess
import tomllib


IMAGES = ('iceberg-rest-oss', 'rest-mv-oss')
SYSTEM_TOOLS = 'system-tools'
WORKER_DISK = Path('/srv/novarocks-dev')
DISK_RECORD = Path('/etc/novarocks-dev/storage.json')
FSTAB = Path('/etc/fstab')
SEAL_CHECK = Path('/run/novarocks-dev-image-idle.json')
IMAGE_INFO = Path('/opt/novarocks-dev/image.json')


def output(argv, **kwargs):
    return subprocess.check_output([str(x) for x in argv], text=True, **kwargs).strip()


def account_command(user, home, *args):
    return output(['runuser', '-u', user, '--', 'env', '-i', 'HOME=' + str(home),
                   'LANG=C.UTF-8', 'PATH=' + str(home / '.cargo/bin') + ':/usr/local/bin:/usr/bin:/bin', *args])


def clean_tool_builder(home):
    if DISK_RECORD.exists() or DISK_RECORD.is_symlink() or WORKER_DISK.is_mount():
        raise ValueError('a worker data disk binding would be captured')
    data_targets = {WORKER_DISK, home / '.novarocks-dev', home / '.cargo', home / '.rustup',
                    home / '.cargo/registry', home / '.cargo/git', home / '.cache/novarocks',
                    Path('/var/lib/docker'), Path('/var/lib/containerd')}
    for line in FSTAB.read_text().splitlines():
        fields = line.split('#', 1)[0].split()
        if len(fields) >= 2 and (Path(fields[1]) in data_targets or Path(fields[0]).is_relative_to(WORKER_DISK)):
            raise ValueError('a worker data disk mapping remains in fstab')
    for path in (WORKER_DISK, home / '.novarocks-dev', home / '.cargo/registry', home / '.cargo/git',
                 home / '.local/state/novarocks/fixture-machine'):
        if path.is_symlink() or (path.exists() and any(path.iterdir())):
            raise ValueError(f'task state or source cache would be captured: {path}')
    for name in ('object-store.json', 'fixture-machine.json'):
        config = home / '.cache/novarocks/linux-env' / name
        if config.exists() or config.is_symlink():
            raise ValueError('a task-specific OSS configuration would be captured')


def system_mounts(paths):
    def filesystem(path):
        rows = json.loads(output(['findmnt', '--json', '-T', path, '-o', 'SOURCE,FSTYPE,MAJ:MIN']))['filesystems']
        if len(rows) != 1 or not rows[0].get('maj:min'):
            raise ValueError(f'cannot identify the containing system filesystem: {path}')
        return rows[0]
    root = filesystem('/')
    if root['fstype'] not in ('ext4', 'xfs'):
        raise ValueError('unsupported system filesystem for the development image')
    mounts = json.loads(output(['findmnt', '--json', '--list', '-o', 'TARGET,MAJ:MIN']))['filesystems']
    external = [Path(row['target']) for row in mounts if row['maj:min'] != root['maj:min']]
    result = {}
    for name, path in paths.items():
        path = Path(path)
        if not path.is_absolute() or not path.exists():
            raise ValueError(f'missing absolute path for preinstalled {name}: {path}')
        actual = path.resolve(strict=True)
        fs = filesystem(actual)
        if (fs['maj:min'] != root['maj:min'] or fs['fstype'] != root['fstype']
                or (actual != Path('/') and any(mount.is_relative_to(actual) for mount in external))):
            raise ValueError(f'{name} is outside the captured system filesystem: {path}')
        result[name] = {'path': str(path), 'device': fs['source'], 'fstype': fs['fstype'],
                        'device_number': fs['maj:min']}
    return result


def containerd_root():
    pid = int(output(['systemctl', 'show', '--property=MainPID', '--value', 'containerd.service']))
    if pid <= 0:
        raise ValueError('cannot observe the running containerd service')
    argv = Path(f'/proc/{pid}/cmdline').read_bytes().decode().split('\0')
    options = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
    options.add_argument('--root')
    options.add_argument('-c', '--config')
    flags, _ = options.parse_known_args(argv[1:])
    if flags.root:
        return Path(flags.root)
    config = ['--config', flags.config] if flags.config else []
    return Path(tomllib.loads(output(['containerd', *config, 'config', 'dump']))['root'])


def idle_docker(user, home):
    for command in (('ps', '-aq'), ('volume', 'ls', '-q'), ('network', 'ls', '--filter', 'type=custom', '-q')):
        if account_command(user, home, 'docker', *command):
            raise ValueError('Docker containers, volumes or custom networks remain on the image builder')


def prepare(source, sha, user, home):
    account = pwd.getpwnam(user)
    system = platform.freedesktop_os_release()
    if (os.geteuid() != 0 or account.pw_uid == 0 or Path(account.pw_dir) != home
            or (system['ID'], system['VERSION_ID'], platform.machine()) != ('ubuntu', '24.04', 'x86_64')
            or not re.fullmatch(r'[0-9a-f]{40}', sha)):
        raise ValueError('invalid development image builder identity')
    if (not source.is_relative_to('/run') or source.stat().st_uid or source.stat().st_mode & 0o022
            or output(['findmnt', '-n', '-o', 'FSTYPE', '-T', source]) != 'tmpfs'):
        raise ValueError('trusted preparation source must reside on non-captured root-owned tmpfs')
    clean_tool_builder(home)
    profile = source / 'tools/dev/profiles/aliyun-ubuntu24-amd64.json'
    # Ubuntu may mount the builder's /run tmpfs with noexec.
    prepared = json.loads(output(['/bin/sh', source / 'tools/dev/linux-env.sh', 'prepare', '--user', user,
                                  '--profile', profile, '--oss-image-inputs', '--default-ci']))
    channel = tomllib.loads((source / 'rust-toolchain.toml').read_text())['toolchain']['channel']
    def as_user(*args):
        return account_command(user, home, 'env', 'RUSTUP_TOOLCHAIN=' + channel, *args)
    store = home / '.cache/novarocks'
    receipt = json.loads((store / 'linux-env/oss-image-inputs.json').read_bytes())
    # A fresh REST-MV build also records its intermediate service base.
    if set(receipt['derived_images']) - {'rest-mv'} != set(IMAGES):
        raise ValueError('development image requires exactly the default OSS REST inputs')
    runtime = {}
    for name in IMAGES:
        built = receipt['derived_images'][name]
        inspect = json.loads(as_user('docker', 'image', 'inspect', built['alias']))[0]
        if (built['image_id'] != inspect['Id'] or (inspect['Os'], inspect['Architecture']) != ('linux', 'amd64')
                or not re.fullmatch('sha256:[a-f0-9]{64}', inspect['Id'])):
            raise ValueError(f'development image input differs on the daemon: {name}')
        runtime[name] = {'id': inspect['Id'], 'alias': built['alias'], 'platform': 'linux/amd64'}
    sdk = Path(receipt['python_environments']['oss-sdk']['path'])
    if not sdk.is_absolute() or not sdk.is_relative_to(home) or not as_user(sdk, '--version').startswith('Python 3.12.'):
        raise ValueError('image lacks its fixed Python 3.12 SDK')
    pip = as_user(sdk, '-m', 'pip', 'check')
    as_user(sdk, '-c', 'import oss2, alibabacloud_credentials')
    clean_tool_builder(home)
    idle_docker(user, home)
    paths = {'root': Path('/'), 'home': home, 'cargo': home / '.cargo', 'cargo_bin': home / '.cargo/bin',
             'nextest': home / '.cargo/bin/cargo-nextest', 'rustup': home / '.rustup',
             'rustc': Path(as_user('rustup', 'which', 'rustc')), 'cargo_toolchain': Path(as_user('rustup', 'which', 'cargo')),
             'fixture_store': store / 'fixture-inputs', 'sdk': sdk.parent.parent,
             'sdk_packages': sdk.parent.parent / 'lib/python3.12/site-packages', 'sdk_interpreter': sdk,
             'docker': Path(as_user('docker', 'info', '--format', '{{.DockerRootDir}}')), 'containerd': containerd_root()}
    mounts = system_mounts(paths)
    for account_home in (Path('/root'), home):
        for filename in ('.aws/credentials', '.aliyun/config.json', '.git-credentials', '.ossutilconfig', '.netrc', '.cargo/credentials', '.cargo/credentials.toml'):
            if (account_home / filename).exists():
                raise ValueError('private account credentials found on the image builder')
        ssh = account_home / '.ssh'
        if ssh.is_dir() and any(b'PRIVATE KEY-----' in p.read_bytes()[:512] for p in ssh.iterdir() if p.is_file()):
            raise ValueError('private developer SSH identity found on the image builder')
        docker_config = account_home / '.docker/config.json'
        if docker_config.is_file() and json.loads(docker_config.read_bytes()).get('auths'):
            raise ValueError('Docker registry credentials found on the image builder')
    if Path('/opt/novarocks-ci').exists() or list(Path('/etc/systemd/system').glob('actions.runner.*')):
        raise ValueError('CI runner setup found on the development image builder')
    versions = {name: as_user(*cmd) for name, cmd in {
        'rustc': ('rustc','--version'), 'cargo': ('cargo','--version'), 'nextest': ('cargo','nextest','--version'),
        'cargo-deny': ('cargo','deny','--version'), 'cargo-machete': ('cargo','machete','--version'),
        'cc': ('cc','-dumpfullversion'), 'cmake': ('cmake','--version'), 'ninja': ('ninja','--version'),
        'docker': ('docker','version','--format','{{.Server.Version}}'), 'sdk_python': (sdk,'--version')}.items()}
    result = {'schema': 1, 'os': 'ubuntu-24.04', 'architecture': 'x86_64', 'preparation_sha': sha,
              'build_tools': json.loads(as_user('/usr/bin/python3', '-I',
                  source / 'tools/ci/aliyun_ci/instance/dev_build.py', 'tools')),
              'profile': profile.name, 'storage_layout': SYSTEM_TOOLS, 'user': user, 'home': str(home), 'uid': account.pw_uid,
              'gid': account.pw_gid, 'docker_gid': grp.getgrnam('docker').gr_gid,
              'images': runtime, 'sdk_python': str(sdk), 'pip_check': pip, 'versions': versions, 'mounts': mounts,
              'worker_swap': prepared['host']['swap'],
              'cargo_build_jobs': json.loads(profile.read_bytes())['cargo_build_jobs']}
    destination = IMAGE_INFO
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_suffix('.pending')
    temporary.write_text(json.dumps(result, sort_keys=True) + '\n')
    temporary.chmod(0o644)
    temporary.replace(destination)


def seal(user):
    facts = json.loads(IMAGE_INFO.read_bytes())
    if os.geteuid() != 0 or facts['user'] != user or facts['os'] != 'ubuntu-24.04':
        raise ValueError('only the original dedicated builder can be sealed')
    observed_swap = json.loads(output(['/usr/bin/python3', '-I', '/usr/local/libexec/novarocks-dev-swap',
                                       'check-image']))
    if observed_swap != facts['worker_swap']:
        raise ValueError('worker swap setup changed before image capture')
    layout = facts.get('storage_layout')
    if layout not in (None, SYSTEM_TOOLS):
        raise ValueError('unknown image storage layout')
    if layout == SYSTEM_TOOLS:
        home = Path(facts['home'])
        clean_tool_builder(home)
        paths = {name: item['path'] for name, item in facts['mounts'].items()}
        if system_mounts(paths) != facts['mounts']:
            raise ValueError('preinstalled tool mount changed before capture')
        # The marker resides on the original builder boot's tmpfs. It allows
        # a repeated seal after the first successful observation stopped Docker.
        identity = {'sha': facts['preparation_sha'], 'boot_id': observed_swap['image_guard_boot_id']}
        active = subprocess.run(['systemctl', 'is-active', '--quiet', 'docker.service']).returncode
        if active == 0:
            idle_docker(user, home)
            SEAL_CHECK.write_text(json.dumps(identity))
        elif active != 3 or not SEAL_CHECK.is_file() or json.loads(SEAL_CHECK.read_text()) != identity:
            raise ValueError('cannot confirm an idle Docker daemon for this image')
    # Source was delivered over SSH to tmpfs. The builder never receives an OSS signed URL or task credentials.
    subprocess.run(['systemctl','stop','docker.socket','docker.service','containerd.service'], check=True)
    for home in (Path('/root'), Path(facts['home'])):
        (home / '.ssh/authorized_keys').unlink(missing_ok=True)
        (home / '.bash_history').unlink(missing_ok=True)
    subprocess.run(['findmnt', '--verify', '--tab-file', '/etc/fstab'], check=True)
    subprocess.run(['cloud-init', 'clean', '--logs', '--machine-id'], check=True)
    for host_key in Path('/etc/ssh').glob('ssh_host_*_key*'):
        if host_key.is_file():
            host_key.unlink()
    os.sync()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    cmds = parser.add_subparsers(dest='action', required=True)
    bake = cmds.add_parser('prepare')
    bake.add_argument('--source', type=Path, required=True)
    bake.add_argument('--sha', required=True)
    bake.add_argument('--home', type=Path, required=True)
    for cmd in (bake, cmds.add_parser('seal')):
        cmd.add_argument('--user', required=True)
    args = parser.parse_args()
    if args.action == 'prepare':
        prepare(args.source.resolve(strict=True), args.sha, args.user, args.home)
    else:
        seal(args.user)
