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

"""Exercise the fixed development entry with a real local child and a private log."""

from io import BytesIO
import json
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import Mock, patch

from aliyun_ci import dev_cloud as cloud, dev_regression as protocol, dev_task
from aliyun_ci.instance import dev_round, dev_workload
from .test_dev_task import Store, config


ENTRY = """set -eu
test "$1" = --run-input && test "$3" = --round-dir
test "$2" = "$4/run-input.json"
test -r "$4/object-store.json"
mkdir -p "$4/regression/sample"
echo private-marker > "$4/regression/sample/original.log"
echo private-marker
printf '%s' '{"run_id":"sample","directory":"regression/sample","exit_code":7}' > "$4/native.json"
printf '%s' '{"run_id":"sample","writers_exited":true,"cleanup":"passed"}' > "$4/cleanup.json"
exit 7
"""


class RegressionTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name).resolve()
        self.cfg, self.store = config(), Store()
        self.description = dict(schema=1, mode='probe', config='object-store.json', identity='instance-role',
                                scope='input-test', output='regression')
        self.opening = dict(task='test', attempt=1, ssh=dict(home=str(self.home), user='developer'),
                            template=dict(mode='prebaked', image_id='m-test'), region='cn-beijing', qualify=False,
                            role_name='role', data=dict(bucket='test-bucket', prefix='dev/tasks'), preparation_sha='a'*40,
                            deadline='2026-12-26T13:00:00Z', auto_release='2026-12-26T13:30:00Z', disk_owner=1)
        self.actions = dev_task.Actions(self.cfg, self.store, self.opening)
        self.action = self.actions.submit_round(dict(kind='round', key='request-1', explicit_key=True,
            test='regression', rust_filter=None, sha='b'*40, tree='e'*40, bundle_sha256='f'*64,
            run_input=self.description, input_sha256=protocol.digest(self.description)))
        self.request = dev_task.make_request(self.opening, self.action, 'i-machine')
        self.directory = Path(self.request['round_dir'])
        self.directory.mkdir(parents=True)
        dev_workload.write_json(self.directory / 'request.json', self.request)

    def test_only_explicit_public_input_and_one_dispatched_identity(self):
        self.assertEqual(protocol.check_request(self.request), self.description)
        for change in (dict(identity='secret'), dict(password='private-marker'), dict(scope='../other'),
                       dict(config='/tmp/file'), dict(output='other'), dict(mode='unknown'), dict(command='echo')):
            with self.assertRaises(ValueError):
                protocol.validate_input({**self.description, **change})
        with self.assertRaisesRegex(ValueError, 'identity'):
            protocol.check_request(dict(self.request, input_sha256='0'*64))
        self.assertEqual(self.actions.submit_round(self.action), self.action)
        with self.assertRaisesRegex(ValueError, 'another round'):
            self.actions.submit_round(dict(self.action, input_sha256='0'*64))

    def test_explicit_cancellation_before_remote_start_fences_the_inflight_launch(self):
        with patch.object(dev_round, 'unit_state', return_value={'LoadState': 'not-found'}), patch.object(
                dev_round, 'privileged') as privileged:
            self.assertEqual(dev_round.status(self.directory, self.request)['state'], 'not_started')
            self.assertEqual(dev_round.cancel(self.directory, self.request)['state'], 'cancelled_before_start')
            with self.assertRaisesRegex(RuntimeError, 'cancelled'):
                dev_round.start(self.directory, self.request)
            privileged.assert_not_called()

    def test_resume_keeps_original_request_and_never_replays_on_new_compute(self):
        replacement = dict(self.opening, previous_attempt=1, attempt=2)
        def prior(**changes):
            return dev_task.prior_result(self.cfg, self.store, replacement, dict(self.action, **changes))
        with self.assertRaisesRegex(ValueError, 'unresolved request'):
            prior()
        original = dict(attempt=1, round=1, state='instance_disappeared', passed=False)
        self.store.values[self.actions.base(1) + '/result.json'] = cloud.encode(original)
        self.assertEqual(prior(), original)
        for changed in (dict(test='rust'), dict(sha='3'*40), dict(input_sha256='1'*64)):
            with self.assertRaisesRegex(ValueError, 'another round'):
                prior(**changed)
        self.assertIsNone(prior(key='request-2'))
        self.assertFalse(list(dev_task.Actions(self.cfg, self.store, replacement).rows()))

    def test_unresolved_or_failed_cleanup_never_reserves_a_close_slot(self):
        self.assertIsNone(self.actions.reserve_close())
        self.assertEqual(self.actions.submit_round(self.action), self.action)
        for result in [dict(writers_exited=False, archive='verified', cleanup='passed'),
                       dict(writers_exited=True, archive='missing', cleanup='passed'),
                       dict(writers_exited=True, archive='verified', cleanup='unknown')]:
            self.store.values[self.actions.base(1) + '/result.json'] = cloud.encode(result)
            self.assertIsNone(self.actions.reserve_close())
            self.assertEqual(list(self.actions.rows()), [self.action])
        self.store.values[self.actions.base(1) + '/result.json'] = cloud.encode(
            dict(writers_exited=True, archive='verified', cleanup='passed'))
        self.assertEqual(self.actions.reserve_close()[-1]['kind'], 'close')
        with self.assertRaisesRegex(ValueError, 'closing'):
            self.actions.submit_round(self.action)

    def test_busy_close_never_schedules_a_later_release_or_second_start(self):
        root = self.actions.base(1)
        guest = Mock()
        self.store.values[root + '/request.json'] = cloud.encode(self.request)
        self.store.values[root + '/staged.json'] = cloud.encode({'staged': True})
        self.store.values[root + '/dispatch.json'] = cloud.encode({'state': 'issued'})
        machine = dict(InstanceId='i-machine', Status='Running')
        self.opening['purpose'] = 'development'
        from contextlib import nullcontext
        with patch.object(cloud, 'latest', return_value=(self.opening, None)), patch.object(
                dev_task, 'existing_instance', return_value=('i-machine', machine)), patch.object(
                cloud, 'check_role'), patch.object(dev_task, 'guest_connection', side_effect=lambda *a, **kw: nullcontext(guest)), patch.object(
                dev_task.dev_disk, 'disposition', return_value=dict(state='attached')), patch.object(
                dev_task.dev_disk, 'release_compute') as release:
            for state in ('running', 'unknown', 'not_started'):
                guest.status.return_value = dict(dev_round.identity(self.request), state=state, unit=dict(MainPID='1639'))
                value = dev_task.close_dev(self.cfg, Mock(), self.store, task='test', evidence_root=self.home)
                self.assertEqual(value['state'], 'busy')
                self.assertEqual(value['round']['main_pid'], '1639')
                self.assertEqual(value['round']['request_id'], 'request-1')
                self.assertEqual(list(self.actions.rows()), [self.action])
            guest.cancel.assert_not_called()
            guest.start.assert_not_called()
            release.assert_not_called()

    def test_reconnect_exposes_only_the_verified_source_identity(self):
        receipt = dict(sha=self.request['sha'], tree=self.request['tree'], members_verified=35)
        path = self.directory / 'source-verified.json'
        with patch.object(dev_round, 'unit_state', return_value={'ActiveState': 'active', 'SubState': 'running'}):
            self.assertNotIn('verified_source', dev_round.status(self.directory, self.request))
            dev_workload.write_json(path, dict(receipt, tree='0' * 40))
            self.assertNotIn('verified_source', dev_round.status(self.directory, self.request))
            dev_workload.write_json(path, dict(receipt, extra='private-data'))
            current = dev_round.status(self.directory, self.request)
            self.assertEqual(current['verified_source'], receipt)
            self.assertNotIn('private-data', str(current))
        self.assertNotIn('source-verified.json', protocol.PUBLIC)

    def test_fixed_child_preserves_failure_exit_cleanup_and_only_public_evidence(self):
        entry = Path(self.request['checkout']) / 'tools/ci/ecs-regression.sh'
        entry.parent.mkdir(parents=True)
        entry.write_text(ENTRY)
        with patch.object(dev_workload.Workload, 'prepare_source'), patch.object(
                dev_workload.Workload, 'prepare_fixture', side_effect=AssertionError()), patch.object(dev_round.signal, 'signal'):
            exit_code = dev_round.work(self.directory, self.request)
        self.assertEqual(exit_code, 7)
        with patch.object(dev_round, 'unit_state', return_value={'ActiveState': 'failed'}):
            status = dev_round.status(self.directory, self.request)
            end = dev_task.terminal_end(status, self.request)
            self.assertEqual(end['native']['exit_code'], end['script_exit'])
            self.assertEqual(end['cleanup'], 'passed')
            self.assertTrue(end['writers_exited'])
            with self.assertRaisesRegex(ValueError, 'script exit'):
                protocol.check_end(self.request, dict(end, script_exit=0))
            with self.assertRaisesRegex(ValueError, 'public regression'):
                protocol.check_end(self.request, dict(end, debug='private-marker'))
            with self.assertRaisesRegex(ValueError, 'missing regression evidence'):
                protocol.check_end(self.request, dict(end, native=None))
            self.assertFalse(protocol.check_end(self.request, dict(end, script_exit=0, exit_code=0)))
            with patch.object(dev_round.sys, 'stdout') as out:
                out.buffer = BytesIO()
                dev_round.collect(self.directory, self.request)
                payload = out.buffer.getvalue()
        self.assertTrue(dev_task.validate_archive(payload, self.request, end))
        self.assertIn('private-marker', (self.directory / 'workload.log').read_text())
        with tarfile.open(fileobj=BytesIO(payload)) as archive:
            self.assertEqual(set(archive.getnames()), protocol.PUBLIC)
            for name in archive.getnames():
                self.assertNotIn(b'private-marker', archive.extractfile(name).read())
        with self.assertRaisesRegex(ValueError, 'unapproved'):
            protocol.check_archive(None, set(protocol.PUBLIC) | {'workload.log'}, self.request, end)
        with self.assertRaises(ValueError):
            protocol.native_receipt(dict(end['native'], directory='/outside'))
