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

"""Test the guest's actual disk binding, immutable image inputs and interrupted retries."""
from copy import deepcopy
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from aliyun_ci.instance import dev_build


def guest(name):
    source = Path(__file__).resolve().parents[1] / 'image' / f'dev-{name}.py'
    spec = importlib.util.spec_from_file_location(f'dev_guest_{name}', source)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class WorkerStorageTests(unittest.TestCase):
    def setUp(self):
        self.storage = guest('storage')
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.home = self.root / 'home/dev'
        self.home.mkdir(parents=True)
        self.user = SimpleNamespace(pw_name='dev', pw_uid=1001, pw_gid=1001, pw_dir=str(self.home))
        self.disk = {'DiskId': 'd-volume7', 'Type': 'data', 'Size': 150, 'Device': '/dev/xvdb',
                     'DeleteWithInstance': True, 'SourceSnapshotId': None}
        self.row = {'type': 'disk', 'serial': 'volume7', 'path': '/dev/vdb', 'maj:min': '253:16', 'size': 150 * 1024 ** 3}
        self.fstab = self.root / 'fstab'
        self.fstab.write_text('# existing system configuration\n')
        self.signature = {}
        self.foreign_signatures = []
        self.mounts = {}
        self.formats = []
        self.interrupt_after_format = False
        self.owners = []
        self.features = 'has_journal ext_attr'
        self.fs_state = 'clean'
        self.findmnt = 'ext4 rw,relatime'
        self.read_only = False
        self.mount_options = []
        self.fs_size = 150
        self.resizes = 0
        self.snapshot_tree = self.root / 'snapshot'
        for name, value in {
            'MOUNT': self.root / 'data', 'RECORD': self.root / 'control/storage.json',
            'FSTAB': self.fstab, 'SYSTEM': self.root, 'output': self.output,
            'mountpoint': lambda path: self.mounts.get(path, [])
        }.items():
            self.addCleanup(self.start_patch(self.storage, name, value).stop)
        self.addCleanup(self.start_patch(self.storage.pwd, 'getpwnam', lambda name: self.user).stop)
        self.addCleanup(self.start_patch(self.storage.subprocess, 'run', self.run_command).stop)
        self.addCleanup(self.start_patch(self.storage.os, 'chown', lambda *args: self.owners.append(args)).stop)

    @staticmethod
    def start_patch(obj, name, value):
        mocked = patch.object(obj, name, value)
        mocked.start()
        return mocked

    def output(self, *argv):
        if argv[0] == 'env' and argv[2] == 'dumpe2fs':
            return (f'Filesystem state: {self.fs_state}\nFilesystem features: {self.features}\n'
                    f'Block count: {self.fs_size * 1024**3 // 4096}\nBlock size: 4096')
        if argv[0] == 'resize2fs':
            self.assertEqual(argv[1], self.row['path'])
            self.assertFalse(self.read_only)
            self.resizes += 1
            if self.resize_effect == 'short':
                return ''
            self.fs_size = self.disk['Size']
            if self.resize_effect == 'interrupt':
                raise InterruptedError('resize2fs already finished')
            return ''
        if argv[0] == 'findmnt':
            if self.read_only:
                return 'ro,nodev,nosuid,noexec'
            return self.findmnt
        if argv[0] == 'journalctl':
            return 'EXT4-fs (vdb): recovery complete'
        if argv[0] == 'lsblk':
            return json.dumps({'blockdevices': [self.row]})
        if argv[0] == 'wipefs':
            return json.dumps({'signatures': self.foreign_signatures})
        if argv[0] == 'blkid':
            return self.signature[argv[2]]
        self.fail(f'unexpected command: {argv}')

    def run_command(self, argv, **kwargs):
        if argv[:2] == ['blkid', '-p']:
            body = '\n'.join(f'{k}={v}' for k, v in self.signature.items())
            return subprocess.CompletedProcess(argv, 0 if self.signature else 2, body, '')
        if argv[0] == 'mkfs.ext4':
            self.formats.append(tuple(argv))
            self.signature = {'LABEL': self.storage.LABEL, 'UUID': argv[argv.index('-U') + 1], 'TYPE': 'ext4'}
            if self.interrupt_after_format:
                raise InterruptedError('guest interrupted after mkfs')
        elif argv[:2] == ['mount', '-t']:
            options = argv[argv.index('-o') + 1].split(',') if '-o' in argv else ['rw']
            self.mount_options.append(options)
            self.read_only = 'ro' in options
            if self.snapshot_tree.exists():
                argv[-1].rmdir()
                self.snapshot_tree.rename(argv[-1])
            self.mounts[argv[-1]] = [self.signature['UUID'], '/', self.row['maj:min']]
        elif argv[:2] == ['mount', '--bind']:
            self.mounts[argv[-1]] = [self.signature['UUID'], '/' + argv[-2].name, self.row['maj:min']]
        elif argv[:2] == ['umount', '--']:
            del self.mounts[argv[-1]]
            if self.read_only and argv[-1] == self.storage.MOUNT:
                argv[-1].rename(self.snapshot_tree)
                argv[-1].mkdir()
                self.read_only = False
        elif argv != ['systemctl', 'daemon-reload']:
            self.fail(f'unexpected command: {argv}')
        return subprocess.CompletedProcess(argv, 0, '', '')

    def setup_disk(self, mode='prebaked', **changes):
        return self.storage.prepare({'layout': 'system-tools', 'user': 'dev', 'home': str(self.home),
                                     'disk': self.disk, 'mode': mode, **changes})

    def retained(self, volume=None, **changes):
        args = dict(initial_uuid='2e759dff-7164-4076-ac2b-b5faaf7bfc06', volume=volume,
                    disk=dict(self.disk, DeleteWithInstance=False))
        return self.setup_disk(**{**args, **changes})

    def snapshot(self, *, size=80, resize_effect=None):
        self.fs_size = size
        self.resize_effect = resize_effect
        self.disk.update(SourceSnapshotId='s-build')
        self.signature = dict(UUID='2e759dff-7164-4076-ac2b-b5faaf7bfc06', TYPE='ext4', LABEL=self.storage.LABEL)
        for directory in ('tasks/build/checkout/target', 'cargo-git', 'cargo-registry'):
            (self.snapshot_tree / directory).mkdir(parents=True)
        info = self.snapshot_tree.stat()
        self.user.pw_uid, self.user.pw_gid = info.st_uid, info.st_gid
        paths = dev_build.layout(self.home)
        tools = dict(rust_version='1.95.0', host='x86_64', target='x86_64', rustc='rustc', cargo='cargo',
                     native={'linker': 'ld'})
        binding = dev_build.compatibility(paths, tools, dict(channel='1.95.0', profile={'incremental': True},
                                                              command=dev_build.COMMAND), 'aliyun')
        self.image = self.root / 'image.json'
        self.image.write_text(json.dumps(dict(user='dev', home=str(self.home), uid=info.st_uid, gid=info.st_gid,
                                              preparation_sha='1' * 40, build_tools=tools)))
        self.enterContext(patch.object(self.storage, 'IMAGE_INFO', self.image))
        self.probe = self.enterContext(patch.object(self.storage, 'actual_tools', return_value=tools))
        self.manifest = dict(schema=1, compatibility=binding, source=dict(sha='2' * 40),
                             owner=dict(uid=info.st_uid, gid=info.st_gid), units=[], incremental={}, files={})
        self.selection = dict(source='snapshot', key=binding['key'], snapshot_id='s-build', git_sha='2' * 40,
                              source_disk_id='d-publication', request_id='publish', size_gib=size,
                              layout_sha256=dev_build.digest(paths), uuid=self.signature['UUID'], rust_version='1.95.0')
        self.write_manifest(self.manifest)

    def write_manifest(self, manifest, **marker_changes):
        raw = (json.dumps(manifest, sort_keys=True) + '\n').encode()
        (self.snapshot_tree / 'build-manifest.json').write_bytes(raw)
        self.selection['manifest_sha256'] = hashlib.sha256(raw).hexdigest()
        marker = dict(schema=1, disk_id='d-publication', request_id='publish', key=self.selection['key'],
                      manifest_sha256=self.selection['manifest_sha256'])
        marker.update(marker_changes)
        (self.snapshot_tree / 'build-marker.json').write_text(json.dumps(marker))

    def restore(self, *, first_attempt=True, **changes):
        return self.retained(snapshot=self.selection, preparation_sha='1' * 40, first_attempt=first_attempt, **changes)

    def test_snapshot_growth_interruption_reconnects_without_reformat_or_repeated_growth(self):
        self.snapshot(resize_effect='interrupt')
        with self.assertRaises(InterruptedError):
            self.restore()
        self.assertEqual(self.resizes, 1)
        self.assertEqual(self.mount_options, [['ro', 'noload', 'nodev', 'nosuid', 'noexec'], ['rw']])
        self.assertEqual(list(self.mounts), [self.storage.MOUNT])
        result = self.restore()
        self.assertEqual(result['disk_id'], 'd-volume7')
        self.assertEqual(result['snapshot']['source_disk_id'], 'd-publication')
        self.assertEqual(result['recovery']['capacity']['block_count'] * 4096, 150 * 1024**3)
        self.assertEqual(set(result['bindings']), {'tasks', 'cargo-git', 'cargo-registry'})
        self.assertEqual(self.resizes, 1)
        self.probe.assert_called_once()
        self.assertFalse(self.formats)
        # A later replacement continues the developer's original volume without replaying the snapshot.
        volume = {k: result[k] for k in ('disk_id', 'uuid', 'label', 'size_gib', 'user', 'home', 'uid', 'gid',
                                        'root', 'bindings')}
        self.storage.RECORD.unlink()
        self.restore(volume=volume, first_attempt=False)
        self.assertEqual(self.resizes, 1)
        self.probe.assert_called_once()

    def test_snapshot_must_reach_requested_capacity_before_any_binding(self):
        self.snapshot(resize_effect='short')
        with self.assertRaisesRegex(ValueError, 'capacity'):
            self.restore()
        self.assertEqual(list(self.mounts), [self.storage.MOUNT])
        self.assertEqual(self.resizes, 1)
        self.assertFalse(self.formats)

    def test_snapshot_rejects_missing_filesystem_dirty_volume_and_unknown_device_before_mount(self):
        self.snapshot()
        for target, name, value in ((self, 'signature', {}), (self, 'features', 'has_journal needs_recovery'),
                                    (self, 'signature', dict(self.signature, TYPE='xfs')),
                                    (self, 'signature', dict(self.signature, LABEL='different')),
                                    (self, 'signature', dict(self.signature, UUID='wrong')),
                                    (self, 'row', dict(self.row, serial='other'))):
            with self.subTest(name=name, value=value), patch.object(target, name, value), self.assertRaises(ValueError):
                self.restore()
        self.assertFalse(self.mount_options or self.formats or self.resizes or self.storage.RECORD.exists())

    def test_mismatched_snapshot_evidence_never_reaches_write_or_format(self):
        self.snapshot()
        for label in ('disk_id', 'request_id', 'manifest', 'tools', 'key', 'fields', 'layout', 'sha'):
            with self.subTest(label=label):
                data = deepcopy(self.manifest)
                if label == 'key':
                    data['compatibility']['key'] = 'c' * 64
                if label == 'fields':
                    data['compatibility']['fields']['build']['profile']['incremental'] = False
                if label == 'sha':
                    data['source']['sha'] = '3' * 40
                self.write_manifest(data, **({label: 'not-this-publication'} if label in ('disk_id', 'request_id') else {}))
                if label == 'manifest':
                    with (self.snapshot_tree / 'build-manifest.json').open('ab') as handle:
                        handle.write(b'\n')
                patches = dict(layout_sha256='f' * 64) if label == 'layout' else {}
                tools = {} if label == 'tools' else self.probe.return_value
                with (patch.dict(self.selection, patches), patch.object(self.storage, 'actual_tools', return_value=tools),
                      self.assertRaisesRegex(ValueError, 'snapshot')):
                    self.restore()
                self.assertFalse(self.storage.RECORD.exists() or self.mounts or self.formats or self.resizes)
                self.assertIn('ro', self.mount_options[-1])

    def test_same_snapshot_restores_on_two_independent_devices_without_resizing(self):
        self.snapshot(size=150)
        first = self.restore()
        self.mounts.clear()
        self.storage.RECORD.unlink()
        self.storage.MOUNT.rename(self.snapshot_tree)
        self.disk['DiskId'], self.row['serial'], self.row['maj:min'] = 'd-other', 'other', '254:1'
        second = self.restore()
        self.assertEqual(first['uuid'], second['uuid'])
        self.assertEqual(first['snapshot'], second['snapshot'])
        self.assertEqual((first['disk_id'], second['disk_id']), ('d-volume7', 'd-other'))
        self.assertEqual(self.probe.call_count, 2)
        self.assertFalse(self.formats or self.resizes)

    def test_retained_intent_survives_format_interruption_and_system_disk_loss(self):
        self.interrupt_after_format = True
        with self.assertRaises(InterruptedError):
            self.retained()
        self.assertEqual(self.signature['UUID'], '2e759dff-7164-4076-ac2b-b5faaf7bfc06')
        self.storage.RECORD.unlink()
        result = self.retained()
        self.assertEqual(result['uuid'], self.signature['UUID'])
        self.assertEqual(self.fstab.read_text(), '# existing system configuration\n')
        self.assertEqual(len(self.formats), 1)
        volume = {k: v for k, v in result.items() if k not in ('layout', 'device', 'format_state', 'recovery')}
        self.storage.RECORD.unlink()
        self.mounts.clear()
        self.storage.MOUNT.rename(self.root / 'detached')
        self.signature.clear()
        with self.assertRaisesRegex(ValueError, 'no filesystem'):
            self.retained(volume)
        self.assertEqual(len(self.formats), 1)

    def test_retained_mount_requires_cloud_serial_and_exact_probe_before_writes(self):
        self.row['serial'] = ''
        with self.assertRaisesRegex(ValueError, 'identity'):
            self.retained()
        self.row['serial'] = 'volume7'
        self.signature = dict(UUID='different', TYPE='ext4', LABEL=self.storage.LABEL)
        with self.assertRaisesRegex(ValueError, 'probe'):
            self.retained()
        self.assertFalse(self.mounts or self.formats)

    def test_only_journal_replay_is_admitted_and_normal_unmount_removes_all_bindings(self):
        self.signature = dict(UUID='2e759dff-7164-4076-ac2b-b5faaf7bfc06', TYPE='ext4', LABEL=self.storage.LABEL)
        self.features += ' needs_recovery'
        self.fs_state = 'clean with errors'
        with self.assertRaisesRegex(ValueError, 'beyond journal'):
            self.retained()
        self.assertFalse(self.mounts or self.formats)
        self.fs_state = 'clean'
        record = self.retained()
        self.assertTrue(record['recovery']['replayed'])
        self.assertTrue(record['recovery']['kernel'])
        self.assertFalse(self.formats)
        self.features = 'has_journal'
        volume = {k: v for k, v in record.items() if k not in ('layout', 'device', 'format_state', 'recovery')}
        self.assertTrue(self.retained(volume, unmount=True)['unmounted'])
        self.assertFalse(self.mounts)

    def test_unexpected_read_only_mount_is_not_bound_to_worker(self):
        self.findmnt = 'ext4 ro,relatime'
        with self.assertRaisesRegex(ValueError, 'read-write'):
            self.retained()
        self.assertEqual([self.storage.MOUNT], list(self.mounts))

    def test_prebaked_worker_reuses_tools_and_initializes_only_its_own_blank_disk(self):
        binary = self.home / '.cargo/bin/rustup'
        binary.parent.mkdir(parents=True)
        binary.write_bytes(b'preinstalled rustup')
        result = self.setup_disk()
        original_fstab = self.fstab.read_text()
        self.assertEqual(result['layout'], 'system-tools')
        self.assertEqual(result['disk_id'], self.disk['DiskId'])
        self.assertEqual(result['format_state'], 'formatted')
        self.assertEqual(set(result['bindings'].values()), {str(self.home / path) for path in (
            '.cargo/registry', '.cargo/git', '.novarocks-dev')})
        self.assertEqual(self.setup_disk(), result)
        self.assertEqual(len(self.formats), 1)
        self.assertEqual(binary.read_bytes(), b'preinstalled rustup')
        self.assertEqual(self.fstab.read_text(), original_fstab)
        self.assertNotIn('/var/lib/docker', original_fstab)
        self.assertNotIn(str(self.home / '.rustup'), original_fstab)
        self.assertNotIn(str(self.home / '.cargo') + ' ', original_fstab)

    def test_cold_worker_creates_account_owned_cargo_parent_without_toolchain(self):
        self.assertFalse((self.home / '.cargo').exists())
        result = self.setup_disk('cold')
        self.assertEqual(len(result['bindings']), 3)
        self.assertIn((self.home / '.cargo', 1001, 1001), self.owners)
        self.assertFalse((self.home / '.cargo/bin').exists())
        self.assertFalse((self.home / '.rustup').exists())

    def test_interrupted_format_is_adopted_and_a_replaced_or_wiped_disk_is_rejected(self):
        self.interrupt_after_format = True
        with self.assertRaises(InterruptedError):
            self.setup_disk()
        pending = json.loads(self.storage.RECORD.read_text())
        self.assertEqual(pending['format_state'], 'pending')
        self.interrupt_after_format = False
        done = self.setup_disk()
        self.assertEqual(done['uuid'], pending['uuid'])
        self.assertEqual(done['format_state'], 'formatted')
        self.signature.clear()
        with self.assertRaisesRegex(ValueError, 'awaiting initialization'):
            self.setup_disk()
        self.disk['DiskId'], self.row['serial'] = 'd-replacement', 'replacement'
        with self.assertRaisesRegex(ValueError, 'different task volume'):
            self.setup_disk()
        self.assertEqual(len(self.formats), 1)

    def test_guest_rejects_snapshot_signatures_wrong_serial_or_mounted_disk(self):
        for changes in ({'SourceSnapshotId': 's-old'}, {'SourceDiskId': 'd-old'}, {'ImageId': 'm-old'},
                        {'DeleteWithInstance': False}, {'Type': 'system'}):
            with self.subTest(changes=changes), self.assertRaisesRegex(ValueError, 'fresh disposable'):
                self.setup_disk(disk={**self.disk, **changes})
        self.row['serial'] = 'other'
        with self.assertRaisesRegex(ValueError, 'guest identity'):
            self.setup_disk()
        self.row['serial'], self.row['mountpoints'] = 'volume7', ['/foreign']
        with self.assertRaisesRegex(ValueError, 'outside the expected worker paths'):
            self.setup_disk()
        self.row['mountpoints'], self.foreign_signatures = [], ['lvm2_member']
        with self.assertRaisesRegex(ValueError, 'existing signatures'):
            self.setup_disk()
        self.assertFalse(self.formats)
        self.assertFalse(self.storage.RECORD.exists())

    def test_new_worker_cannot_adopt_a_legacy_record_or_hide_a_nonempty_registry(self):
        self.storage.RECORD.parent.mkdir()
        self.storage.RECORD.write_text(json.dumps({'uuid': 'old', 'label': self.storage.LABEL, 'user': 'dev',
                                                   'home': str(self.home)}))
        with self.assertRaisesRegex(ValueError, 'different layout'):
            self.setup_disk()
        self.assertFalse(self.formats)
        self.storage.RECORD.unlink()
        registry = self.home / '.cargo/registry'
        registry.mkdir(parents=True)
        (registry / 'old').touch()
        with self.assertRaisesRegex(ValueError, 'cover existing files'):
            self.setup_disk()
        self.assertTrue((registry / 'old').exists())

    def test_same_filesystem_uuid_on_a_different_live_disk_is_not_the_requested_mount(self):
        result = self.setup_disk()
        self.mounts[self.storage.MOUNT] = [result['uuid'], '/', '253:32']
        with self.assertRaisesRegex(ValueError, 'unexpected data mount'):
            self.setup_disk()
        self.assertEqual(len(self.formats), 1)

    def test_old_restore_keeps_the_existing_data_disk_layout(self):
        stores = self.storage.stores_for(self.home, None)
        self.assertEqual(set(stores), {'cargo', 'rustup', 'fixture', 'tasks', 'docker', 'containerd'})
        with self.assertRaisesRegex(ValueError, 'blank task data disk'):
            self.setup_disk(layout=None)
        self.assertFalse(self.formats)


class ImageStorageTests(unittest.TestCase):
    def setUp(self):
        self.bake = guest('bake')
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.home = self.root / 'home'
        self.home.mkdir()
        for name, value in {'FSTAB': self.root / 'fstab', 'DISK_RECORD': self.root / 'disk.json',
                            'WORKER_DISK': self.root / 'data'}.items():
            self.addCleanup(WorkerStorageTests.start_patch(self.bake, name, value).stop)
        self.bake.FSTAB.write_text('# system mounts\n')

    def test_capture_refuses_worker_record_fstab_cache_and_live_fixture(self):
        self.bake.clean_tool_builder(self.home)
        self.bake.DISK_RECORD.write_text('{}')
        with self.assertRaisesRegex(ValueError, 'binding'):
            self.bake.clean_tool_builder(self.home)
        self.bake.DISK_RECORD.unlink()
        self.bake.FSTAB.write_text(f'{self.bake.WORKER_DISK}/cargo {self.home}/.cargo none bind 0 0\n')
        with self.assertRaisesRegex(ValueError, 'fstab'):
            self.bake.clean_tool_builder(self.home)
        self.bake.FSTAB.write_text('')
        for name in ('.cargo/registry', '.cargo/git', '.novarocks-dev', '.local/state/novarocks/fixture-machine'):
            path = self.home / name
            path.mkdir(parents=True, exist_ok=True)
            (path / 'old').touch()
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, 'would be captured'):
                self.bake.clean_tool_builder(self.home)
            (path / 'old').unlink()

    def test_every_tool_path_and_nested_image_or_sdk_store_is_on_the_system_filesystem(self):
        docker = self.root / 'docker'
        docker.mkdir()
        system = {'source': '/dev/vda3', 'fstype': 'ext4', 'maj:min': '253:3'}
        other = {'source': '/dev/vdb', 'fstype': 'ext4', 'maj:min': '253:16'}
        observed = {self.home: system, docker: system, Path('/'): system}
        nested = []
        def mounts(argv):
            rows = nested if '--list' in argv else [observed[Path(argv[argv.index('-T') + 1])]]
            return json.dumps({'filesystems': rows})
        with patch.object(self.bake, 'output', side_effect=mounts):
            result = self.bake.system_mounts({'home': self.home, 'docker': docker})
            self.assertEqual(result['docker']['device'], '/dev/vda3')
            observed[docker] = other
            with self.assertRaisesRegex(ValueError, 'outside the captured system filesystem'):
                self.bake.system_mounts({'home': self.home, 'docker': docker})
            observed[docker] = system
            nested.append({'target': str(docker / 'overlay2'), 'maj:min': other['maj:min']})
            with self.assertRaisesRegex(ValueError, 'outside the captured system filesystem'):
                self.bake.system_mounts({'home': self.home, 'docker': docker})

    def test_capture_rejects_docker_runtime_objects(self):
        for active in ('ps', 'volume', 'network'):
            with self.subTest(active=active), patch.object(self.bake, 'account_command',
                    side_effect=lambda user, home, docker, cmd, *args: 'left-over' if cmd == active else ''):
                with self.assertRaisesRegex(ValueError, 'Docker containers, volumes or custom networks'):
                    self.bake.idle_docker('dev', self.home)
