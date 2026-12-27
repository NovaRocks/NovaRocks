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

"""Execute one explicitly granted guest operation using the operator's frozen request."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import pwd
import re
import subprocess
import tempfile


def unit_name(request):
    identity = request['instance_id'] + '\n' + request['round_dir']
    return 'novarocks-dev-' + hashlib.sha256(identity.encode()).hexdigest()[:32] + '.service'


def checkout_path(request, directory):
    attempt = directory.parent.parent
    if 'checkout_layout' not in request:
        return attempt / 'checkout'
    if request['checkout_layout'] != 'fixed':
        raise ValueError('unsupported checkout layout')
    return attempt.parent.parent / 'build' / 'checkout'


def verify_checkout(request, directory):
    path = checkout_path(request, directory)
    if request['checkout'] != str(path) or path.resolve() != path:
        raise ValueError('checkout path conflicts with the original round')
    return path


def authority(directory):
    if os.geteuid() != 0 or not os.environ.get('SUDO_UID'):
        raise ValueError('this operation requires the per-round sudo grant')
    account = pwd.getpwuid(int(os.environ['SUDO_UID']))
    if account.pw_uid == 0 or account.pw_name != os.environ['SUDO_USER']:
        raise ValueError('invalid development account')
    key = hashlib.sha256(str(directory).encode()).hexdigest()
    record = Path('/var/lib/novarocks-dev/rounds') / (key + '.json')
    metadata = record.lstat()
    if not record.is_file() or record.is_symlink() or metadata.st_uid or metadata.st_mode & 0o077:
        raise ValueError('missing root-owned round authority')
    r = json.loads(record.read_bytes())
    if not re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9_-]{0,95}', r['task']):
        raise ValueError('invalid task in round authority')
    if any(type(r[key]) is not int or r[key] <= 0 for key in ('round', 'attempt')):
        raise ValueError('invalid round number')
    task_dir = Path(account.pw_dir) / '.novarocks-dev' / r['task'] / str(r['attempt'])
    expected = task_dir / 'rounds' / str(r['round'])
    if (r['user'] != account.pw_name or r['home'] != account.pw_dir or r['round_dir'] != str(expected)
            or directory != expected or directory.resolve(strict=True) != expected):
        raise ValueError('round directory is not bound to the authorized account')
    verify_checkout(r, directory)
    prep = Path(__file__).resolve().parents[4]
    if (not re.fullmatch(r'[0-9a-f]{40}', r['preparation_sha'])
            or prep != Path('/opt/novarocks-dev/preparations') / r['preparation_sha']
            or str(prep) != r['preparation_root'] or prep.stat().st_uid != 0):
        raise ValueError('preparation does not match the root-installed revision')
    return r, prep, account


def execute(verb, directory):
    request, prep, account = authority(directory)
    clean = {'PATH': '/usr/sbin:/usr/bin:/sbin:/bin', 'HOME': '/root', 'LANG': 'C.UTF-8',
             'DEBIAN_FRONTEND': 'noninteractive', 'PYTHONDONTWRITEBYTECODE': '1'}
    service = unit_name(request)
    if verb == 'cancel':
        subprocess.run(['/usr/bin/systemctl', 'stop', '--no-block', service], env=clean, check=True)
        return
    deadline = datetime.fromisoformat(request['deadline'].replace('Z', '+00:00'))
    remaining = int((deadline - datetime.now(timezone.utc)).total_seconds())
    if remaining < 1:
        raise ValueError('original work deadline has expired')
    if verb == 'start':
        worker = prep / 'tools/ci/aliyun_ci/instance/dev_round.py'
        subprocess.run(['/usr/bin/systemd-run', '--quiet', '--unit', service, '--service-type=exec',
                        '--property=RemainAfterExit=yes', '--property=KillMode=control-group',
                        '--property=LimitNOFILE=65536',
                        '--property=TimeoutStopSec=30', f'--property=RuntimeMaxSec={remaining}',
                        f'--uid={account.pw_uid}', f'--gid={account.pw_gid}',
                        '--setenv=HOME=' + account.pw_dir, '--setenv=USER=' + account.pw_name,
                        '--setenv=LOGNAME=' + account.pw_name,
                        '/usr/bin/python3', '-I', worker, 'work', '--round-dir', directory], env=clean, check=True)
        return
    if request['image_mode'] != 'cold':
        raise ValueError('host installation requires the official cold image')
    if verb == 'git':
        apt = ['/usr/bin/apt-get', '-o', 'DPkg::Lock::Timeout=300']
        subprocess.run([*apt, 'update'], env=clean, check=True)
        subprocess.run([*apt, 'install', '-y', 'git'], env=clean, check=True)
        return
    checkout = Path(request['checkout'])
    if checkout.resolve(strict=True) != checkout or checkout.stat().st_uid != account.pw_uid:
        raise ValueError('candidate checkout must belong to the development account')
    # The host installer reads a root-owned copy of the exact non-secret OSS scope. Candidate code runs as dev.
    with tempfile.TemporaryDirectory(prefix='novarocks-prepare-', dir='/run') as work:
        config = Path(work) / 'object-store.json'
        config.write_text(json.dumps(request['object_store']))
        subprocess.run([prep / 'tools/dev/linux-env.sh', 'prepare', '--user', account.pw_name,
                        '--profile', prep / 'tools/dev/profiles/aliyun-ubuntu24-amd64.json',
                        '--fixture', 'iceberg-rest', '--object-store-config', config, '--worktree', checkout,
                        *(['--default-ci'] if 'checkout_layout' in request else [])],
                       env=clean, check=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('verb', choices=('start', 'cancel', 'git', 'prepare'))
    parser.add_argument('--round-dir', type=Path, required=True)
    args = parser.parse_args()
    execute(args.verb, args.round_dir)
