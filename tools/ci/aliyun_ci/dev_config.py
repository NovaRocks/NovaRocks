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

"""Non-secret deployment for one trusted development workstation and data role."""
from __future__ import annotations

import base64
import binascii
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import subprocess

from .config import DeploymentConfig, fields, positive
from .instance import dev_registry


def read_public_key(path):
    lines = Path(path).expanduser().read_text().splitlines()
    if len(lines) != 1:
        raise ValueError('public_key_file must contain exactly one OpenSSH public key')
    fields = lines[0].split(maxsplit=2)
    algorithms = ('ssh-ed25519', 'ssh-rsa', 'ecdsa-sha2-nistp256', 'ecdsa-sha2-nistp384', 'ecdsa-sha2-nistp521')
    if len(fields) < 2 or fields[0] not in algorithms:
        raise ValueError('unsupported OpenSSH public key type')
    algorithm, body = fields[:2]
    try:
        blob = base64.b64decode(body, validate=True)
    except (binascii.Error, ValueError):
        raise ValueError('invalid OpenSSH public key encoding') from None
    fingerprint = 'SHA256:' + base64.b64encode(hashlib.sha256(blob).digest()).decode().rstrip('=')
    check = subprocess.run(['ssh-keygen', '-E', 'sha256', '-lf', '-'], input=f'{algorithm} {body}\n',
                           stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    if check.returncode or check.stdout.split()[1:2] != [fingerprint]:
        raise ValueError('invalid OpenSSH public key data')
    return {'algorithm': algorithm, 'body': body, 'fingerprint': fingerprint}


def validate_development(data):
    data = dict(data)
    if 'work_disk' in data:
        disk = data.pop('work_disk')
        registry = data.pop('cargo_registry', 'aliyun')
        if registry not in dev_registry.CHOICES:
            raise ValueError('cargo_registry must be aliyun or crates-io')
        keys = ('zone_id', 'category', 'performance_level', 'size_gib', 'snapshots')
        if isinstance(disk, dict) and 'snapshot_image' in disk:
            keys += ('snapshot_image',)
        fields(disk, keys, 'work_disk')
        positive(disk['size_gib'], 'work_disk.size_gib')
        if (not isinstance(disk['zone_id'], str) or not isinstance(data.get('region'), str)
                or not re.fullmatch(re.escape(data['region']) + r'-[a-z0-9]+', disk['zone_id'])
                or (disk['category'], disk['performance_level']) != ('cloud_essd', 'PL0')):
            raise ValueError('work_disk requires a zone in the deployment region and ESSD PL0')
        if type(disk['snapshots']) is not bool:
            raise ValueError('work_disk.snapshots must be a boolean')
    else:
        disk = None
    overrides = data.pop('launch_overrides', {})
    if not isinstance(overrides, dict) or set(overrides) - {'security_group_id', 'vswitch_id', 'key_pair_name', 'spot_strategy'}:
        raise ValueError('unknown development launch override')
    if 'spot_strategy' in overrides and (not disk or overrides['spot_strategy'] != 'NoSpot'):
        raise ValueError('only independent compute may explicitly override spot_strategy with NoSpot')
    if any(not isinstance(v, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*', v) for v in overrides.values()):
        raise ValueError('invalid development launch override')
    fields(data, ('execution_kind', 'deployment_id', 'repository', 'account_id', 'region',
                  'base_image_id', 'instance_ram_role', 'oss', 'data', 'preparation_sha',
                  'template', 'ssh', 'deadline'), 'development deployment')
    for key in ('deployment_id', 'region', 'base_image_id', 'instance_ram_role'):
        if key == 'base_image_id' and data[key] is None:
            continue
        if not isinstance(data[key], str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*', data[key]):
            raise ValueError(f'invalid development {key}')
    if not re.fullmatch(r'[0-9]+', str(data['account_id'])):
        raise ValueError('account_id must be numeric')
    if not re.fullmatch(r'[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+', data['repository']):
        raise ValueError('repository must be owner/name')
    if not re.fullmatch(r'[a-f0-9]{40}', data['preparation_sha']):
        raise ValueError('preparation_sha must be a complete Git commit')
    for section in ('oss', 'data'):
        storage = data[section]
        fields(storage, ('bucket', 'prefix'), section)
        if not re.fullmatch(r'[a-z0-9][a-z0-9-]+[a-z0-9]', storage['bucket']):
            raise ValueError(f'invalid {section} bucket')
        if not re.fullmatch(r'[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)*', storage['prefix']):
            raise ValueError(f'invalid {section} prefix')
    archive, store = data['oss'], data['data']
    if archive['bucket'] == store['bucket']:
        a, b = archive['prefix'] + '/', store['prefix'] + '/'
        if a.startswith(b) or b.startswith(a):
            raise ValueError('archive and task data prefixes must be disjoint')
    template = data['template']
    fields(template, ('id', 'version', 'image_id', 'mode'), 'template')
    if not re.fullmatch(r'lt-[A-Za-z0-9-]+', template['id']) or not re.fullmatch(r'[A-Za-z0-9_.-]+', template['image_id']):
        raise ValueError('invalid development template or image identifier')
    positive(template['version'], 'numeric template version')
    if template['mode'] not in ('cold', 'prebaked'):
        raise ValueError('template mode must be cold or prebaked')
    if (template['mode'] == 'cold') != (template['image_id'] == data['base_image_id']):
        raise ValueError('cold requires the official base image and prebaked requires a derived image')
    if disk and disk['snapshots']:
        if template['mode'] != 'prebaked':
            raise ValueError('work_disk.snapshots requires a prebaked image with verified build tools')
        image = disk.get('snapshot_image')
        fields(image, ('image_id', 'preparation_sha', 'home', 'build_tools'), 'work_disk.snapshot_image')
        if (image['image_id'] != template['image_id'] or image['preparation_sha'] != data['preparation_sha']
                or not isinstance(image['build_tools'], dict) or not image['build_tools']):
            raise ValueError('snapshot build tools must match the configured image and preparation commit')
    elif disk and 'snapshot_image' in disk:
        raise ValueError('work_disk.snapshot_image requires snapshot reuse')
    ssh = data['ssh']
    if not isinstance(ssh, dict) or not {'user', 'home'} <= set(ssh):
        raise ValueError('ssh requires a development account and its absolute home')
    transport = ssh.get('transport', 'ssh')
    common = {'user', 'home', 'transport'}
    if transport == 'ssh':
        allowed = common | {'identity_file', 'proxy_jump', 'known_hosts', 'bootstrap_from', 'public_key_file'}
    elif transport == 'workbench':
        allowed = common | {'workbench_binary', 'workbench_profile'}
        if not isinstance(ssh.get('workbench_profile'), str) or not re.fullmatch(
                r'[A-Za-z0-9][A-Za-z0-9_.-]*', ssh['workbench_profile']):
            raise ValueError('Workbench SSH requires its explicitly selected CLI profile')
    else:
        raise ValueError('ssh.transport must be ssh or workbench')
    if set(ssh) - allowed:
        raise ValueError('unexpected settings for the selected SSH transport')
    if ssh['user'] == 'root' or not re.fullmatch(r'[a-z_][a-z0-9_-]*', ssh['user']):
        raise ValueError('SSH must log in as the development account')
    if 'public_key_file' in ssh and 'bootstrap_from' in ssh:
        raise ValueError('choose either ssh.public_key_file or ssh.bootstrap_from')
    if 'bootstrap_from' in ssh and not re.fullmatch(r'[a-z_][a-z0-9_-]*', ssh['bootstrap_from']):
        raise ValueError('ssh.bootstrap_from must name the original image login account')
    home = PurePosixPath(ssh['home'])
    if not re.fullmatch(r'(?:/[A-Za-z0-9_.-]+)+', ssh['home']) or '..' in home.parts or str(home) != ssh['home']:
        raise ValueError('ssh.home must be a canonical absolute development home')
    if 'proxy_jump' in ssh and not re.fullmatch(r'[A-Za-z0-9_.@:\[\],-]+', ssh['proxy_jump']):
        raise ValueError('invalid SSH jump host')
    for key in ('identity_file', 'known_hosts', 'public_key_file', 'workbench_binary'):
        if key in ssh and (not isinstance(ssh[key], str) or not ssh[key].startswith(('/', '~/')) or '\n' in ssh[key]):
            raise ValueError(f'ssh.{key} must be a local path')
    duration = data['deadline']
    fields(duration, ('work_minutes', 'upload_reserve_minutes', 'teardown_reserve_minutes'), 'deadline')
    for name, value in duration.items():
        positive(value, f'deadline.{name}')
    if sum(duration.values()) < 30:
        raise ValueError('cloud auto release requires at least 30 minutes')
    data['launch_overrides'] = overrides
    if disk:
        data['work_disk'] = disk
        data['cargo_registry'] = registry
    return DeploymentConfig(json.loads(json.dumps(data)))
