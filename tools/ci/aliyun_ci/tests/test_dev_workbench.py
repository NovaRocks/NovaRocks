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

"""Workbench v1.0.6 session ownership, structured exits, live rows and binary transfer."""
import hashlib
import json
from pathlib import Path
import re
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

from aliyun_ci import dev_cloud, dev_workbench as wb
from aliyun_ci.config import validate_config
from aliyun_ci.dev_transport import SSHGuest, guest_connection
from .test_dev_task import ECS, NOW, Store, config


def service():
    with patch.object(wb, 'cli_path', return_value='/bin/workbench'):
        return wb.WorkbenchSSH({'workbench_profile': 'test-profile'}, 'cn-beijing', 'i-original',
                               'ubuntu', '/home/ubuntu', ['172.31.0.10'], lambda: 9)


class WorkbenchTests(unittest.TestCase):
    def test_null_session_list_means_no_open_handles(self):
        s = service()
        with patch.object(wb.subprocess, 'run', return_value=Mock(stdout=b'null')):
            self.assertEqual([], s.sessions())
            s.close_session('s-original')
            with self.assertRaisesRegex(ValueError, 'not found'):
                s.check_session('s-original')

    def test_passwordless_example_freezes_access_mode_without_a_key(self):
        inputs = json.loads((Path(__file__).parents[1] / 'config.dev.example.json').read_text())
        self.assertEqual(validate_config(inputs)['ssh']['transport'], 'workbench')
        values = config().data
        values['ssh'] = inputs['ssh']
        del values['launch_overrides']['key_pair_name']
        original = validate_config(values)
        store = Store()
        with patch.object(wb, 'cli_path', return_value='/bin/workbench'):
            opening = dev_cloud.open_attempt(original, store, 'private', False, lambda: NOW, ecs=ECS(original))
        self.assertEqual(opening['ssh'], {'user': 'ubuntu', 'home': '/home/ubuntu', 'transport': 'workbench'})
        checked = dev_cloud.validate_launch(original, ECS(original), store, opening)
        self.assertEqual(checked['template_version'], 7)
        for key, value in [('workbench_profile', None), ('workbench_profile', '-P-other'),
                           ('identity_file', '/tmp/private'), ('public_key_file', '/tmp/public'),
                           ('proxy_jump', 'other'), ('workbench_binary', './executable')]:
            with self.subTest(key=key, value=value):
                with self.assertRaises(ValueError):
                    validate_config({**values, 'ssh': {**inputs['ssh'], key: value}})

    def test_new_handle_must_match_original_ssh_profile_region_and_instance(self):
        s = service()
        original = {'session_id': 's-owned', 'region': s.region, 'profile': s.profile,
                    'instance_id': s.instance_id, 'protocol': 'SSH', 'state': 'OPEN', 'private_ip': ''}
        unrelated = {**original, 'session_id': 's-else'}
        with patch.object(s, 'sessions', return_value=[original, unrelated]):
            s.check_session('s-owned')
        for key, value in [('region', 'other'), ('instance_id', 'i-other'), ('protocol', 'RDP'),
                           ('profile', 'other'), ('state', 'CLOSED'), ('private_ip', '172.31.0.11')]:
            with self.subTest(key=key), patch.object(s, 'sessions', return_value=[{**original, key: value}]):
                with self.assertRaises(ValueError):
                    s.check_session('s-owned')
        self.assertIn('hostname -I', s.identity_guard())
        self.assertIn('id -un', s.identity_guard())
        self.assertIn('/var/lib/cloud/data/instance-id', s.identity_guard())
        for operation in ('exec', 'download', 'upload'):
            with self.assertRaisesRegex(ValueError, 'dedicated session'):
                s.command(operation)

    def test_guest_uses_official_commands_and_binary_archive_and_closes_original_session(self):
        values = {**config().data, 'ssh': {'transport': 'workbench', 'workbench_profile': 'test-profile'}}
        instance = {'InstanceId': 'i-original', 'VpcAttributes': {'PrivateIpAddress': {'IpAddress': ['172.31.0.10']}}}
        opening = {'auto_release': '2026-12-04T09:00:00Z', 'template': {'mode': 'cold'},
                   'ssh': {'user': 'ubuntu', 'home': '/home/ubuntu', 'public_key': {'fingerprint': 'other-access'}}}
        request = {'round_dir': '/home/ubuntu/.novarocks-dev/task/1/rounds/1', 'preparation_root': '/opt/prep'}
        with tempfile.TemporaryDirectory() as local, patch.object(wb, 'WorkbenchSSH') as factory, \
                patch.object(SSHGuest, '_cloud') as root, patch('aliyun_ci.dev_storage.prepare_guest', return_value={}):
            official = factory.return_value
            official.run.return_value = b'ubuntu 24.04 x86_64\n'
            official.read_file.return_value = b'\x1f\x8b\xff\x00'
            folder = Path(local)
            with guest_connection(SSHGuest, values, Mock(), opening, instance, folder, Mock(), lambda: NOW, Mock()) as guest:
                official.open.assert_called_once()
                self.assertEqual(guest.collect(request), b'\x1f\x8b\xff\x00')
                self.assertIn('collect', official.run.call_args.args[0])
                official.read_file.assert_called_once_with(request['round_dir'] + '/evidence.tar.gz', folder)
                host = json.loads((folder / 'host.json').read_text())
                self.assertEqual(host['ssh_transport'], 'workbench')
                self.assertIsNone(host['ssh_public_key_fingerprint'])
                self.assertNotIn('authorized_keys', ' '.join(call.args[0] for call in root.call_args_list))
            official.close.assert_called_once()

    def test_exec_does_not_trust_an_old_session_truncation_or_an_unconfirmed_exit(self):
        s = service()
        s.control_id = 's-private'
        for fault in (None, 'nonzero', 'session', 'target', 'input', 'truncated', 'missing-prefix', 'status'):
            def command(args, **kwargs):
                self.assertIn(s.control_id, args)
                self.assertIn('none', args)
                script = args[args.index('--command') + 1]
                self.assertIn(s.identity_guard(), script)
                begin, end = re.findall(r'NOVAROCKS_[0-9a-f]{36}', script)
                code = 19 if fault == 'nonzero' else 0
                reply = {'session_id': s.control_id, 'instance_id': s.instance_id, 'command': script,
                         'stdout': f'{begin}\nubuntu\n\n{end} {code}\n', 'exit_code': code}
                if fault == 'session':
                    reply['session_id'] = 's-cached-root'
                if fault == 'target':
                    reply['instance_id'] = 'i-replacement'
                if fault == 'input':
                    reply['command'] = 'stale response'
                if fault == 'truncated':
                    reply['stdout'] = f'{begin}\nubuntu'
                if fault == 'missing-prefix':
                    reply['stdout'] = f'ubuntu\n\n{end} {code}\n'
                return subprocess.CompletedProcess(args, code if fault != 'status' else 124, json.dumps(reply).encode())

            with self.subTest(fault=fault), patch.object(wb.subprocess, 'run', side_effect=command):
                if fault == 'nonzero':
                    with self.assertRaises(subprocess.CalledProcessError) as caught:
                        s.run(['sh', '-c', 'exit 19'])
                    self.assertEqual(caught.exception.returncode, 19)
                elif fault:
                    with self.assertRaises(ConnectionError):
                        s.run(['id', '-un'])
                else:
                    self.assertEqual(s.run(['id', '-un']), b'ubuntu\n')

    def test_live_reader_ignores_echo_and_waits_for_the_original_verified_exit(self):
        s = service()
        begin, end = 'NOVAROCKS_' + 'a' * 36, 'NOVAROCKS_' + 'b' * 36
        ready, result, terminal = [json.dumps({'kind': v, 'round': 8}).encode()
                                   for v in ('ready', 'verified_step', 'end')]
        for fault in (None, 'failed', 'broken'):
            rows = [(b'\x1b[?2004h fake local banner', 1), (wb.emit_marker(begin).encode(), 2), (result, 3),
                    (begin.encode(), 5), (ready, 7), (result, 20), (terminal, 30)]
            if fault != 'broken':
                rows.append((end.encode() + (b' 0' if not fault else b' 9'), 80))

            def stream(tick):
                for row in rows:
                    tick()
                    yield row
                raise ConnectionError('simulated broken tty')

            term = Mock()
            term.session_id = 's-only-observer'
            term.lines.side_effect = stream
            with self.subTest(fault=fault), patch.object(wb, 'Terminal', return_value=term), \
                    patch.object(wb, 'marker', side_effect=[begin, end]), patch.object(s, 'close_session') as close:
                with s.observe(['/usr/bin/python3', '-I', '/trusted/dev_round.py', 'observe'], lambda: None) as events:
                    self.assertEqual(next(events), ({'kind': 'ready', 'round': 8}, 7))
                    self.assertEqual(next(events), ({'kind': 'verified_step', 'round': 8}, 20))
                    if fault:
                        with self.assertRaises(ConnectionError):
                            next(events)
                    else:
                        self.assertEqual(next(events), ({'kind': 'end', 'round': 8}, 30))
                        self.assertIsNone(next(events, None))
                term.release.assert_called_once()
                close.assert_called_once_with('s-only-observer')
                script = term.send.call_args.args[0]
                self.assertNotIn(begin, script)
                self.assertNotIn(end, script)

    def test_disconnect_reaps_only_the_local_start_waiter_without_reissuing_or_cancelling(self):
        s = service()
        s.control_id = 's-original'
        child = Mock()
        child.poll.return_value = None
        with patch.object(wb.subprocess, 'Popen', return_value=child) as launch, patch.object(s, 'receipt') as receipt:
            s.start(['/trusted/dev_round.py', 'start', '--round-dir', '/round/4'])
            s.check_start()
            child.terminate.assert_not_called()
            with self.assertRaisesRegex(ValueError, 'in flight'):
                s.start(['/trusted/dev_round.py', 'start'])
            s.close()
            child.terminate.assert_called_once()
            child.wait.assert_called_once()
            launch.assert_called_once()
            receipt.assert_not_called()
            self.assertIsNone(s.pending_start)

    def test_binary_download_checks_sha256_and_removes_its_local_copy(self):
        s = service()
        original = bytes(range(256)) * 32
        digest = hashlib.sha256(original).hexdigest()
        with tempfile.TemporaryDirectory() as folder:
            for payload in (original, original[:-1]):
                with self.subTest(truncated=payload != original), \
                        patch.object(s, 'run', return_value=(digest + '  file\n').encode()), \
                        patch.object(s, 'transfer', side_effect=lambda op, remote, local: Path(local).write_bytes(payload)):
                    if payload == original:
                        self.assertEqual(s.read_file('/tmp/file', folder), original)
                    else:
                        with self.assertRaisesRegex(ValueError, 'SHA-256'):
                            s.read_file('/tmp/file', folder)
                self.assertEqual(list(Path(folder).iterdir()), [])

    def test_upload_retries_exact_digest_in_builder_directory_and_cleans_a_failed_transfer(self):
        s = service()
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder) / 'source'
            source.write_bytes(bytes(range(256)))
            digest = hashlib.sha256(source.read_bytes()).hexdigest()
            for fail in (False, True):
                with self.subTest(fail=fail), patch.object(s, 'run') as remote, \
                        patch.object(s, 'transfer', side_effect=ValueError('upload failed') if fail else None) as transfer:
                    target = '/run/novarocks-dev-bake-original/upload'
                    if fail:
                        with self.assertRaisesRegex(ValueError, 'upload failed'):
                            s.upload(target, 'source.tar.gz', source)
                    else:
                        self.assertEqual(s.upload(target, 'source.tar.gz', source), digest)
                        publish = remote.call_args_list[1].args[0]
                        self.assertIn('ln ', publish[2])
                        self.assertEqual(publish[-2:], [target + '/source.tar.gz', digest])
                    operation, file, staged = transfer.call_args.args
                    self.assertEqual((operation, file), ('upload', source.resolve()))
                    self.assertTrue(staged.startswith(target + '/.workbench-'))
                    self.assertEqual(remote.call_args.args[0][-2], staged)
