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

"""Bind the task's actual attached data disk to the developer and Docker stores."""
from __future__ import annotations

import base64
import gzip
import json
from pathlib import Path
import shlex
import subprocess

from . import dev_image_binding as binding


def storage_command(payload, script, guard=''):
    # Cloud Assistant merges stderr into stdout. Keep successful tool diagnostics
    # (including dumpe2fs banners) out of the single JSON receipt. Replay stderr
    # on failure and preserve the helper's exit status.
    return ('set -eu\n' + guard
            + 'diagnostics=$(mktemp)\n'
              'trap \'rm -f -- "$diagnostics"\' EXIT\n'
              '/usr/bin/python3 -I - ' + shlex.quote(payload)
            + ' 2>"$diagnostics" <<\'NOVAROCKS_STORAGE\' || { rc=$?; cat "$diagnostics" >&2; exit "$rc"; }\n'
            + script + '\nNOVAROCKS_STORAGE\n')


def recovery_guard(disk_id, filesystem_uuid):
    # A lost first mount receipt leaves no local binding on the replacement.
    # Permit only the original, already formatted device to reach the pinned
    # storage helper. An absent filesystem must never request initialization.
    return ('device=$(blkid -U ' + shlex.quote(filesystem_uuid) + ')\n'
            'test -b "$device"\n'
            'serial=$(lsblk -dnro SERIAL "$device")\n'
            'test "$serial" = ' + shlex.quote(disk_id)
            + ' || test "$serial" = ' + shlex.quote(disk_id.removeprefix('d-')) + '\n')


def original_disks(config, ecs, instance_id, *, work_disk=False):
    reply = ecs.call('DescribeDisks', RegionId=config['region'], InstanceId=instance_id, PageSize=100)
    rows = reply['Disks']['Disk']
    if len(rows) != int(reply['TotalCount']) or any(d.get('InstanceId') != instance_id for d in rows):
        raise ValueError('ECS disk inventory is incomplete or belongs to another instance')
    if len([d for d in rows if d['Type'] == 'system']) != 1:
        raise ValueError('cannot identify the original system disk')
    fields = ('DiskId', 'Type', 'Device', 'Size', 'Category', 'PerformanceLevel', 'DeleteWithInstance', 'SourceSnapshotId', 'ImageId')
    if work_disk:
        fields += ('SourceDiskId',)
    return sorted(({k: d.get(k) for k in fields} for d in rows), key=lambda disk: disk['Device'])


def prepare_guest(config, ecs, opening, instance_id, execute_command, *, unmount=False):
    disks = original_disks(config, ecs, instance_id, work_disk='work_disk' in opening)
    standard = opening.get('storage_layout') == binding.SYSTEM_TOOLS
    if standard and opening.get('purpose') == 'image-builder':
        return {'disks': disks, 'layout': 'builder-system-only'}
    template = opening['template']
    reply = ecs.call('DescribeLaunchTemplateVersions', RegionId=config['region'], LaunchTemplateId=template['id'],
                     LaunchTemplateVersion=[str(template['version'])])
    versions = reply['LaunchTemplateVersionSets']['LaunchTemplateVersionSet']
    if len(versions) != 1 or versions[0]['LaunchTemplateId'] != template['id'] or int(versions[0]['VersionNumber']) != template['version']:
        raise ValueError('data disk configuration belongs to another launch template')
    expected = (versions[0]['LaunchTemplateData'].get('DataDisks') or {}).get('DataDisk', [])
    bound = opening.get('image_binding')
    if 'disk_owner' in opening:
        from . import dev_disk
        if expected:
            raise ValueError('compute-only template cannot supply a work disk')
        disk = dev_disk.verify_attached(opening, disks, opening['original_disk_id'])
        observed = dev_disk.inventory(ecs, opening, disk['DiskId'])
        if not observed or (observed['Status'], observed.get('InstanceId')) != ('In_use', instance_id):
            raise ValueError('original work disk is not attached to this instance')
    elif standard:
        expected_disk = binding.work_disk(expected, opening['data_disk_size_gib'])
        if expected_disk != opening['work_disk']:
            raise ValueError('work disk selection differs from the original fixed template')
        disk = (binding.verify_attached(bound, disks, selected_work_disk=expected_disk) if bound
                else binding.verify_work_disk(expected_disk, disks))
    else:
        if bound:
            binding.verify_attached(bound, disks)
        disk = legacy_data_disk(template, bound, expected, disks)
        if disk is None:
            return {'layout': 'system-only', 'disks': disks}
    args = {'disk': disk, 'mode': template['mode'], 'user': opening['ssh']['user'], 'home': opening['ssh']['home']}
    if standard:
        args['layout'] = binding.SYSTEM_TOOLS
    if 'disk_owner' in opening:
        args.update(volume=opening['volume'], initial_uuid=opening['work_disk']['uuid'])
        if 'SnapshotId' in opening['work_disk']:
            args.update(snapshot=opening['work_disk']['selection'], preparation_sha=opening['preparation_sha'],
                        first_attempt=opening['attempt'] == opening['disk_owner'])
    if unmount:
        if 'disk_owner' not in opening or not opening['volume']:
            raise ValueError('unmount requires the original retained volume receipt')
        args['unmount'] = True
    repo = Path(__file__).resolve().parents[3]
    script = subprocess.check_output(['git', '-C', repo, 'show', opening['preparation_sha']
                                      + ':tools/ci/aliyun_ci/image/dev-storage.py']).decode()
    if 'snapshot' in args and args['volume'] is None:
        # Run the original preparation's tool probe as the developer before exposing any cache.
        probe = subprocess.check_output(['git', '-C', repo, 'show', opening['preparation_sha']
                                         + ':tools/ci/aliyun_ci/instance/dev_build.py'])
        script = f'BUILD_PROBE = {probe!r}\n' + script
    payload = base64.b64encode(json.dumps(args).encode()).decode()
    if 'disk_owner' in opening:
        compressed = base64.b64encode(gzip.compress(script.encode())).decode()
        script = f"import base64, gzip\nexec(gzip.decompress(base64.b64decode('{compressed}')))"
    guard = ''
    if unmount:
        from .instance.dev_build import reservation
        guard = ('exec 8<' + shlex.quote(args['home']) + '\nflock -nx 8\n'
                 + 'test ! -e ' + shlex.quote(str(reservation(int(args['volume']['uid'])))) + '\n')
    elif 'previous_attempt' in opening and args['volume'] is None and 'snapshot' not in args:
        guard = recovery_guard(disk['DiskId'], args['initial_uuid'])
    result = execute_command(storage_command(payload, script, guard),
                             'unmount-storage' if unmount else 'task-storage')
    return {'disks': disks, 'layout': json.loads(result)}


def legacy_data_disk(template, bound, expected, disks):
    if bound:
        expected = bound['data_disks']
    attached = [d for d in disks if d['Type'] == 'data']
    if not expected and not attached:
        return None
    if len(expected) != 1 or len(attached) != 1:
        raise ValueError('explicit task data disk mapping is required for this disk inventory')
    disk = attached[0]
    if (int(expected[0]['Size']) != disk['Size'] or expected[0]['Category'] != disk['Category']
            or disk['DeleteWithInstance'] is not True or expected[0].get('DeleteWithInstance') is not True):
        raise ValueError('attached disk differs from its disposable template data disk')
    if template['mode'] == 'cold' and (expected[0].get('SnapshotId') or disk['SourceSnapshotId']):
        raise ValueError('cold task data disk must be a fresh volume')
    if template['mode'] == 'prebaked' and (not expected[0].get('SnapshotId')
                                           or disk['SourceSnapshotId'] != expected[0]['SnapshotId']):
        raise ValueError('task data disk was not restored from the captured template snapshot')
    return disk
