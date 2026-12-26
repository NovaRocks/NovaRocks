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

"""Original build and publication admission through the controller and guest."""
import json
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import Mock, patch

from aliyun_ci import cli, dev_cloud, dev_publication as publication, dev_snapshot_publish as publisher
from aliyun_ci.config import validate_config
from aliyun_ci.instance import dev_build, dev_snapshot_guest as guest


class GuestTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.home = Path(temp.name).resolve()
        self.path = self.home / 'reservation.json'
        self.account = SimpleNamespace(pw_dir=str(self.home), pw_uid=1001, pw_gid=1001)
        self.owner = dict(instance_id='i-original', disk_id='d-source', kind='manual', uid=1001, gid=1001)
        self.record = dict(owner=self.owner, compatibility=dict(fields=dict(layout=dev_build.layout(self.home))),
                           source=dict(sha='a' * 40), build=dict(exit_code=0))
        self.request = dict(observer='old', deadline='2099-01-01T00:00:00Z', request_id='test', instance_id='i-original', source_disk=dict(DiskId='d-source'),
                            owner=self.owner, record_sha256=dev_build.digest(self.record),
                            build_record=str(self.home / 'build.json'))
        self.storage = Mock()
        self.storage.mountpoint.return_value = []
        reservation = patch.object(dev_build, 'reservation', return_value=self.path)
        reservation.start()
        self.addCleanup(reservation.stop)
        self.session = guest.Session(self.request, self.account, self.storage)

    def test_different_remote_record_cannot_claim_the_selected_round(self):
        with patch.object(guest, 'ordinary', return_value=dict(self.record, source=dict(sha='b' * 40))):
            with self.assertRaisesRegex(ValueError, 'differs'):
                self.session.perform('begin')
        self.storage.select_device.assert_not_called()
        self.assertFalse(self.path.exists())

    def test_reservation_excludes_unrelated_build_and_requires_unmount(self):
        with patch.object(guest, 'ordinary', return_value=self.record), patch.object(self.session, 'verify_owner'):
            proof = self.session.perform('begin')
            self.assertEqual(proof['record_sha256'], dev_build.digest(self.record))
            with self.assertRaisesRegex(ValueError, 'owns'):
                with dev_build.workspace(self.home):
                    self.fail('a new build was admitted')
            other = guest.Session(dict(self.request, request_id='another'), self.account, self.storage)
            with self.assertRaisesRegex(ValueError, 'another request'):
                other.perform('finish')
            self.storage.mountpoint.return_value = ['uuid', '/', '1:2']
            with self.assertRaisesRegex(ValueError, 'mounted'):
                self.session.perform('finish')
            self.storage.mountpoint.return_value = []
            self.session.perform('finish')
            with dev_build.workspace(self.home):
                self.assertFalse(self.path.exists())

    def test_retry_never_stages_twice_or_reuses_a_different_disk(self):
        self.request['volumes'] = dict(scratch=dict(DiskId='d-scratch', uuid='v'))
        def account_call(account, operation, request):
            return self.record if operation == 'record' else {'staged_bytes': 42}

        with patch.object(self.session, 'mount', return_value='/tmp/stage'), \
                patch.object(self.session, 'verify_owner'), patch.object(guest, 'ordinary', side_effect=account_call) as op:
            for _ in range(2):
                self.session.perform('begin')
                self.assertEqual(self.session.perform('stage'), dict(staged_bytes=42))
                self.session.perform('finish')
            self.assertEqual(sum(c.args[1] == 'stage' for c in op.call_args_list), 1)
            self.session.perform('begin')
            self.request['volumes']['scratch']['DiskId'] = 'd-another'
            with self.assertRaisesRegex(ValueError, 'different device'):
                self.session.perform('stage')

    def test_superseded_owner_can_release_only_an_existing_matching_reservation(self):
        self.request['owner']['kind'] = 'managed'
        recovery = guest.Session(dict(self.request, cleanup_only=True, observer='new'), self.account, self.storage)
        with self.assertRaisesRegex(ValueError, 'not reserved'):
            recovery.perform('recover')
        with patch.object(guest, 'ordinary', return_value=self.record), patch.object(guest.Session, 'verify_owner'):
            self.session.perform('begin')
            self.assertTrue(recovery.perform('recover')['cleanup_only'])
            with self.assertRaisesRegex(ValueError, 'only admits cleanup'):
                recovery.perform('stage')
            self.assertTrue(recovery.perform('finish')['released'])

    def test_late_cleanup_cannot_unlock_a_reconnected_observer(self):
        other = guest.Session(dict(self.request, observer='new'), self.account, self.storage)
        with patch.object(guest, 'ordinary', return_value=self.record), patch.object(guest.Session, 'verify_owner'):
            self.session.perform('begin')
            other.perform('begin')
            with self.assertRaisesRegex(ValueError, 'observer'):
                self.session.perform('finish')
            self.assertTrue(self.path.exists())
            self.assertTrue(other.perform('finish')['released'])
            self.assertTrue(other.perform('finish')['released'])

    def test_source_can_never_be_used_as_scratch(self):
        disk = dict(self.request['source_disk'], Type='data', InstanceId='i-original', DeleteWithInstance=False)
        with self.assertRaisesRegex(ValueError, 'ownership'):
            self.session.mount('scratch', disk)
        self.storage.select_device.assert_not_called()


class ControllerTests(unittest.TestCase):
    def setUp(self):
        self.config = validate_config(json.loads((Path(__file__).parents[1] / 'config.dev.example.json').read_bytes()))
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.args = cli.parser().parse_args(['--config', 'test', 'dev-snapshot-publish', '--task', 'app',
            '--attempt', '2', '--round', '5', '--request-id', 'pub', '--evidence-root', temp.name])
        self.opening = dict(task='app', attempt=2, disk_owner=1, record_build=True, auto_release='2099-01-01T01:00:00Z')

    def test_published_requests_reconnect_without_an_instance(self):
        key = publisher.source_key(task='app', attempt=2, number=5)
        facts = dict(state='published', source_key=key, snapshot_id='s-new')
        with patch('aliyun_ci.sdk.adapters', return_value={'ecs': Mock()}), \
                patch.object(publisher, 'status', return_value=facts), patch.object(publication, 'managed') as acquire:
            self.assertEqual(publication.execute(self.config, self.args), (facts, 0))
            self.args.round += 1
            with self.assertRaisesRegex(ValueError, 'another build'):
                publication.execute(self.config, self.args)
            acquire.assert_not_called()

    def test_managed_source_rejects_an_active_round_or_unconfirmed_cleanup(self):
        with patch.object(dev_cloud, 'latest', return_value=(self.opening, None)), \
                patch.object(publication.dev_task, 'Actions') as actions:
            actions.return_value.rows.return_value = [dict(kind='round', slot=n, test='rust') for n in range(1, 6)]
            for result in [None, dict(state='terminal', writers_exited=False),
                           dict(state='terminal', writers_exited=True, archive='verified', cleanup='unknown')]:
                actions.return_value.result.return_value = result
                with self.assertRaisesRegex(ValueError, 'not finished'):
                    publication.managed(self.config, Mock(), Mock(), 'app', 2, 5)

    def test_missing_begin_acknowledgement_reconciles_that_observer(self):
        source = dict(instance_id='i-source', owner={'kind':'manual'}, deadline='2099-01-01T01:00:00Z',
                      preparation_sha='b' * 40)
        remote = publication.PublicationGuest(self.config, Mock(), source, Path('/unused'))
        with patch.object(remote, '_run', side_effect=[TimeoutError(), '{"released":true}']) as invoke:
            with self.assertRaises(TimeoutError):
                remote('begin')
            self.assertEqual([c.kwargs['operation'] for c in invoke.call_args_list], ['begin', 'finish'])

    def test_managed_close_during_guest_reservation_releases_only_the_reservation(self):
        owner = dict(kind='managed', task='app', attempt=2, round=5)
        source = dict(instance_id='i-source', owner=owner, deadline='2099-01-01T01:00:00Z', preparation_sha='b' * 40)
        remote = publication.PublicationGuest(self.config, Mock(), source, Path('/unused'), oss=Mock())
        with patch.object(dev_cloud, 'latest', return_value=(self.opening, None)), \
                patch.object(publication.dev_task, 'Actions') as actions, \
                patch.object(remote, '_run', side_effect=['{}', '{"released":true}']) as invoke:
            actions.return_value.rows.return_value = [dict(kind='round', slot=5), dict(kind='close', slot=6)]
            with self.assertRaisesRegex(ValueError, 'close'):
                remote('begin')
            self.assertEqual(invoke.call_count, 2)
            self.assertTrue(invoke.call_args.kwargs['cleanup'])
