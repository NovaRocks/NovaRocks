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


IMAGES = ('iceberg-rest-oss', 'iceberg-spark-oss', 'rest-mv-oss')


def output(argv, **kwargs):
    return subprocess.check_output([str(x) for x in argv], text=True, **kwargs).strip()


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
    profile = source / 'tools/dev/profiles/aliyun-ubuntu24-amd64.json'
    prepared = json.loads(output([source / 'tools/dev/linux-env.sh', 'prepare', '--user', user,
                                  '--profile', profile, '--oss-image-inputs']))
    def as_user(*args):
        return output(['runuser', '-u', user, '--', 'env', '-i', 'HOME=' + str(home),
                       'LANG=C.UTF-8', 'PATH=' + str(home / '.cargo/bin') + ':/usr/local/bin:/usr/bin:/bin', *args])
    store = home / '.cache/novarocks'
    receipt = json.loads((store / 'linux-env/oss-image-inputs.json').read_bytes())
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
    if as_user('docker', 'ps', '-aq') or as_user('docker', 'volume', 'ls', '-q'):
        raise ValueError('containers or volumes remain on the image builder')
    for path in (home / '.novarocks-dev',):
        if path.exists() and any(path.iterdir()):
            raise ValueError('a task checkout or live round would be captured')
    for path in (store / 'linux-env/object-store.json', store / 'linux-env/fixture-machine.json'):
        if path.exists():
            raise ValueError('a task-specific OSS configuration would be captured')
    docker_root = Path(as_user('docker', 'info', '--format', '{{.DockerRootDir}}'))
    paths = {'docker': docker_root, 'sdk': sdk.parent.parent, 'cargo': home / '.cargo',
             'rustup': home / '.rustup', 'fixture_store': store / 'fixture-inputs', 'home': home}
    mounts = {}
    for name, path in paths.items():
        device, fstype = output(['findmnt', '-n', '-o', 'SOURCE,FSTYPE', '-T', path]).split()
        if fstype not in ('ext4', 'xfs', 'btrfs'):
            raise ValueError(f'{name} is outside a captured persistent filesystem')
        mounts[name] = {'path': str(path), 'device': device, 'fstype': fstype}
    for account_home in (Path('/root'), home):
        for filename in ('.aws/credentials', '.aliyun/config.json', '.git-credentials', '.ossutilconfig', '.netrc'):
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
        'cc': ('cc','-dumpfullversion'), 'cmake': ('cmake','--version'), 'ninja': ('ninja','--version'),
        'docker': ('docker','version','--format','{{.Server.Version}}'), 'sdk_python': (sdk,'--version')}.items()}
    result = {'schema': 1, 'os': 'ubuntu-24.04', 'architecture': 'x86_64', 'preparation_sha': sha,
              'profile': profile.name, 'user': user, 'home': str(home), 'uid': account.pw_uid,
              'gid': account.pw_gid, 'docker_gid': grp.getgrnam('docker').gr_gid,
              'images': runtime, 'sdk_python': str(sdk), 'pip_check': pip, 'versions': versions, 'mounts': mounts,
              'worker_swap': prepared['host']['swap'],
              'cargo_build_jobs': json.loads(profile.read_bytes())['cargo_build_jobs']}
    destination = Path('/opt/novarocks-dev/image.json')
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_suffix('.pending')
    temporary.write_text(json.dumps(result, sort_keys=True) + '\n')
    temporary.chmod(0o644)
    temporary.replace(destination)


def seal(user):
    facts = json.loads(Path('/opt/novarocks-dev/image.json').read_bytes())
    if os.geteuid() != 0 or facts['user'] != user or facts['os'] != 'ubuntu-24.04':
        raise ValueError('only the original dedicated builder can be sealed')
    observed_swap = json.loads(output(['/usr/bin/python3', '-I', '/usr/local/libexec/novarocks-dev-swap',
                                       'check-image']))
    if observed_swap != facts['worker_swap']:
        raise ValueError('worker swap setup changed before image capture')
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
