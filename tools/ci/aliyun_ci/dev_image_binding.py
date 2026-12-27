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

"""Bind captured tools and the worker's disks to one operator-selected numeric template."""
import hashlib
import json
import re
from urllib.parse import urlsplit

# Design: ADR-0299 (docs/adr/ADR-0299-separate-development-images-from-task-work-disks.md)
SYSTEM_TOOLS = 'system-tools'


def image_root(config, image):
    if not isinstance(image, str) or not re.fullmatch(r'm-[A-Za-z0-9-]+', image):
        raise ValueError('expected an exact custom ECS image ID')
    return f"{config['oss']['prefix']}/dev-images/{image}"


def target_root(config, template):
    return f"{image_root(config, template['image_id'])}/templates/{template['id']}/{template['version']}"


def qualification_root(config, template, runtime_sha):
    # The captured image binding is shared. Verification is per runtime.
    return f"{target_root(config, template)}/runtimes/{runtime_sha}"


def digest(value):
    return hashlib.sha256((json.dumps(value, sort_keys=True, separators=(',', ':')) + '\n').encode()).hexdigest()


def system_tools(candidate):
    if 'storage_layout' not in candidate:
        return False
    if candidate['storage_layout'] != SYSTEM_TOOLS:
        raise ValueError('unknown development image storage layout')
    if len(candidate['disks']) != 1 or candidate['disks'][0].get('Type') != 'system':
        raise ValueError('a system-tools image must contain exactly one system snapshot')
    return True


def work_disk(template_disks, size_gib=None):
    if len(template_disks) != 1:
        raise ValueError('system-tools requires exactly one blank disposable work disk in the target template')
    disk = template_disks[0]
    if (disk.get('DeleteWithInstance') is not True or not disk.get('Category')
            or any(disk.get(key) not in (None, '') for key in ('SnapshotId', 'SourceSnapshotId', 'SourceDiskId', 'ImageId'))):
        raise ValueError('the work disk must be blank and deleted with its instance')
    size = disk.get('Size') if size_gib is None else size_gib
    if type(size) is not int or size <= 0:
        raise ValueError('data disk size must be a positive integer in GiB')
    return {**{k: v for k, v in disk.items() if v not in (None, '')}, 'Size': size}


def verify_work_disk(requested, disks):
    actual = [d for d in disks if d['Type'] == 'data']
    if len(actual) != 1:
        raise ValueError('original instance must own exactly one working data disk')
    disk = actual[0]
    if (not disk.get('DiskId') or not disk.get('Device') or disk.get('DeleteWithInstance') is not True
            or any(disk.get(k) not in (None, '') for k in ('SourceSnapshotId', 'SourceDiskId', 'ImageId'))
            or any(disk.get(k) != requested[k] for k in ('Size', 'Category', 'Device', 'PerformanceLevel') if k in requested)):
        raise ValueError('actual work disk differs from the original blank disposable disk request')
    return disk


def image_mappings(ecs, region, image_id):
    rows = ecs.call('DescribeImages', RegionId=region, ImageId=image_id,
                    ImageOwnerAlias='self')['Images']['Image']
    if (len(rows) != 1 or tuple(rows[0].get(k) for k in ('ImageId', 'ImageOwnerAlias', 'Architecture', 'Status'))
            != (image_id, 'self', 'x86_64', 'Available')):
        raise ValueError('image is not the available self-owned amd64 capture')
    return rows[0]['DiskDeviceMappings']['DiskDeviceMapping']


def system_image(ecs, region, image_id, size):
    mappings = image_mappings(ecs, region, image_id)
    if (len(mappings) != 1 or mappings[0].get('Type') != 'system'
            or not 0 < int(mappings[0]['Size']) <= size):
        raise ValueError('independent work disks require a system-only image that fits the template')


def captured_image(ecs, region, candidate):
    system_tools(candidate)
    mappings = image_mappings(ecs, region, candidate['image_id'])
    disks = candidate['disks']
    if (sum(d.get('Type') == 'system' for d in disks) != 1 or any(d.get('Type') not in ('system', 'data') for d in disks)
            or len({d['Device'] for d in disks}) != len(disks) or len({d['SnapshotId'] for d in disks}) != len(disks)
            or len(mappings) != len(disks)):
        raise ValueError('image disk inventory differs from the captured system and data disks')
    for disk in disks:
        matches = [d for d in mappings if d.get('Device') == disk['Device']]
        if (len(matches) != 1 or not re.fullmatch(r's-[A-Za-z0-9-]+', str(disk.get('SnapshotId', '')))
                or matches[0].get('SnapshotId') != disk['SnapshotId'] or int(matches[0]['Size']) != disk['Size']
                or matches[0].get('Type') not in (None, '', disk['Type'])):
            raise ValueError('image disk snapshot, device, role or size differs from its capture')
    return mappings


def restored_data_disks(expected, captured):
    if len(expected) != len(captured):
        raise ValueError('target template has a different number of captured data disks')
    attached = []
    for requested in expected:
        matches = [disk for disk in captured if (not requested.get('Device') or requested['Device'] == disk['Device'])
                   and int(requested['Size']) == disk['Size'] and disk.get('Category') in (None, '', requested['Category'])]
        if (len(matches) != 1 or requested.get('DeleteWithInstance') is not True
                or requested.get('SnapshotId') not in (None, '', matches[0]['SnapshotId'])):
            raise ValueError('target data disk cannot restore its unique original snapshot')
        disk = matches[0]
        attached.append({**requested, 'Device': disk['Device'], 'SnapshotId': disk['SnapshotId']})
        captured.remove(disk)
    return attached


def make_binding(launch, candidate, selected, *, independent=False):
    separate = system_tools(candidate)
    system = next(d for d in candidate['disks'] if d['Type'] == 'system')
    size = launch.get('SystemDisk.Size') or (launch.get('SystemDisk') or {}).get('Size')
    category = launch.get('SystemDisk.Category') or (launch.get('SystemDisk') or {}).get('Category')
    if not launch.get('InstanceType') or not size or int(size) < system['Size'] or not category:
        raise ValueError('target instance type and system disk must accommodate the captured image')
    expected = (launch.get('DataDisks') or {}).get('DataDisk', [])
    if independent:
        if not separate or expected:
            raise ValueError('independent disks require a system-only image and a compute-only template')
        attached = []
    elif separate:
        attached = [work_disk(expected)]
    else:
        attached = restored_data_disks(expected, [disk for disk in candidate['disks'] if disk['Type'] == 'data'])
    bound = {'schema': 1, 'region': candidate['region'], 'image_id': candidate['image_id'],
            'base_image_id': candidate.get('base_image_id'), 'preparation_sha': candidate['preparation_sha'],
            'candidate_sha256': digest(candidate), 'template_id': selected['id'], 'template_version': selected['version'],
            'template_image_id': launch.get('ImageId') or None, 'instance_type': launch['InstanceType'],
            'system_disk': {'Device': system['Device'], 'SnapshotId': system['SnapshotId'],
                            'Size': int(size), 'Category': category}, 'data_disks': attached}
    if separate:
        bound['storage_layout'] = SYSTEM_TOOLS
    return bound


def verify_attached(bound, disks, *, selected_work_disk=None):
    system = [d for d in disks if d['Type'] == 'system']
    expected = bound['system_disk']
    if (len(system) != 1 or any(system[0].get(k) != expected[k] for k in ('Device', 'Size', 'Category'))
            or system[0].get('ImageId') not in (None, '', bound['image_id'])
            or system[0].get('SourceSnapshotId') not in (None, '', expected['SnapshotId'])):
        raise ValueError('actual system disk differs from the verified image mapping and target template')
    if bound.get('storage_layout') == SYSTEM_TOOLS and bound['data_disks']:
        return verify_work_disk(selected_work_disk or work_disk(bound['data_disks']), disks)
    data = [d for d in disks if d['Type'] == 'data']
    if len(data) != len(bound['data_disks']):
        raise ValueError('actual data disk count differs from the numeric target binding')
    for requested in bound['data_disks']:
        matches = [d for d in data if d['Device'] == requested['Device']]
        if (len(matches) != 1 or matches[0].get('SourceSnapshotId') != requested['SnapshotId']
                or any(matches[0].get(k) != requested[k] for k in
                       ('Size', 'Category', 'DeleteWithInstance', 'PerformanceLevel') if k in requested)):
            raise ValueError('actual attached data disk differs from its original image snapshot or target class')


def verify_release(config, release, template, base_image, preparation_sha, bound):
    expected = {'schema': 2 if bound else 1, 'region': config['region'], 'image_id': template['image_id'],
                'base_image_id': base_image, 'preparation_sha': preparation_sha,
                'template_id': template['id'], 'template_version': template['version']}
    if bound:
        expected['binding_sha256'] = digest(bound)
    if not release or any(release.get(k) != v for k, v in expected.items()):
        raise ValueError('image and fixed template have no matching qualified release record')
    qualification = release.get('qualification', {})
    if bound and bound.get('storage_layout') == SYSTEM_TOOLS and not bound['data_disks']:
        disk = qualification.get('disk', {})
        if (disk.get('state') != 'retained' or disk.get('delete_with_instance') is not False
                or not re.fullmatch('d-[A-Za-z0-9-]+', disk.get('disk_id', ''))):
            raise ValueError('system-only qualification requires independent disk release evidence')
    if bound and (qualification.get('binding_sha256') != expected['binding_sha256']
                  or qualification.get('preparation_sha') != preparation_sha
                  or qualification.get('image_preparation_sha') != bound['preparation_sha']):
        raise ValueError('qualification is for another numeric target or image capture')
    archive = qualification.get('archive', {})
    archive_root = config['oss']['prefix'] + '/dev-tasks/'
    if (not isinstance(qualification.get('instance_id'), str) or not qualification['instance_id'].startswith('i-')
            or not re.fullmatch(r'[0-9a-f]{40}', str(qualification.get('candidate_sha', '')))
            or any(qualification.get(k) != 'passed' for k in ('sql', 'sdk_probe', 'cleanup'))
            or qualification.get('compute') != 'released'
            or not str(archive.get('key', '')).startswith(archive_root)
            or not str(archive.get('key', '')).endswith('/evidence.tar.gz')
            or not re.fullmatch(r'[0-9a-f]{64}', str(archive.get('sha256', '')))):
        raise ValueError('qualified release lacks the original archived SQL, SDK, cleanup and release proof')


def verify_import(ecs, candidate, mappings):
    source = candidate['source_manual']
    base = source['base']
    url = urlsplit(base['source_url'])
    if (candidate.get('base_image_id') is not None or source['method'] != 'import_image' or source['custody'] != 'retained'
            or source['instance_id'] != candidate['builder_instance_id'] or not re.fullmatch(r'i-[A-Za-z0-9-]+', source['instance_id'])
            or not re.fullmatch(r't-[A-Za-z0-9-]+', source['task_id']) or base['distribution'] != 'ubuntu-24.04'
            or base['format'] != 'qcow2' or not re.fullmatch(r'[0-9a-f]{64}', base['sha256'])
            or url.scheme != 'https' or url.netloc != 'cloud-images.ubuntu.com' or url.query or url.fragment):
        raise ValueError('manual import lacks its original Canonical base, task or retained builder')
    objects = source['objects']
    if len(objects) != len(mappings) or len({(o['bucket'], o['key']) for o in objects}) != len(objects):
        raise ValueError('manual import must identify the original OSS object for every disk')
    all_object_links = True
    for mapping in mappings:
        matches = [o for o in objects if o.get('device') == mapping['Device']]
        if (len(matches) != 1 or matches[0].get('size_gib') != int(mapping['Size'])
                or not re.fullmatch(r'[0-9a-f]{64}', str(matches[0].get('sha256', '')))
                or not matches[0].get('bucket') or not matches[0].get('key')):
            raise ValueError('imported device differs from the original OSS object evidence')
        for name, original in (('ImportOSSBucket', 'bucket'), ('ImportOSSObject', 'key')):
            observed = mapping.get(name)
            if observed and observed != matches[0][original]:
                raise ValueError('imported image points to a different OSS object')
            all_object_links = all_object_links and bool(observed)
    tasks = ecs.call('DescribeTasks', RegionId=candidate['region'], TaskIds=source['task_id'],
                     ResourceIds=[candidate['image_id']], TaskAction='ImportImage')['TaskSet']['Task']
    if (len(tasks) != 1 or tasks[0].get('TaskId') != source['task_id'] or tasks[0].get('TaskAction') != 'ImportImage'
            or tasks[0].get('TaskStatus') != 'Finished' or tasks[0].get('ResourceId') not in (None, '', candidate['image_id'])
            or not (tasks[0].get('ResourceId') == candidate['image_id'] or all_object_links)):
        raise ValueError('cannot tie the completed original ImportImage task to this custom image')
