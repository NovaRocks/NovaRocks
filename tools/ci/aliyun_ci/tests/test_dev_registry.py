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

"""Development account setup, retained source selection and isolated Cargo homes."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import tempfile
import tomllib
import unittest
from unittest.mock import Mock, call, patch

from aliyun_ci import dev_transport
from aliyun_ci.config import validate_config
from aliyun_ci.instance import dev_registry as registry
from .test_dev_disk import example
from .test_dev_task import config


class RegistryTests(unittest.TestCase):
    def setUp(self):
        self.home = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.cargo = self.home / '.cargo'
        self.cargo.mkdir()
        self.disk = self.home / '.novarocks-dev'
        self.disk.mkdir()
        self.config = self.cargo / 'config.toml'

    def test_default_on_cold_and_prebaked_workers_and_explicit_official_source(self):
        for mode in ('cold', 'prebaked'):
            for choice in (None, 'crates-io'):
                raw = config().data
                raw['work_disk'] = example()['work_disk']
                if choice:
                    raw['cargo_registry'] = choice
                if mode == 'prebaked':
                    raw['template'].update(mode=mode, image_id='m-test')
                cfg = validate_config(raw)
                self.assertEqual(cfg['cargo_registry'], choice or 'aliyun')
        with self.assertRaisesRegex(ValueError, 'cargo_registry'):
            validate_config(dict(raw, cargo_registry='unsupported'))
        self.assertEqual(registry.configure(self.home, 'crates-io'), 'crates-io')
        self.assertFalse(self.config.exists())
        self.assertEqual(registry.configure(self.home, 'aliyun'), 'crates-io')
        self.assertFalse(self.config.exists())

    def test_racing_activation_and_replacement_recreate_the_same_mapping(self):
        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertEqual(list(pool.map(lambda _: registry.configure(self.home, 'aliyun'), range(2))),
                             ['aliyun', 'aliyun'])
        expected = {'source': {'crates-io': {'replace-with': 'aliyun'},
                               'aliyun': {'registry': 'sparse+https://mirrors.aliyun.com/crates.io-index/'}}}
        self.assertEqual(tomllib.loads(self.config.read_text()), expected)
        self.config.unlink()
        self.assertEqual(registry.configure(self.home, 'crates-io'), 'aliyun')
        self.assertEqual(tomllib.loads(self.config.read_text()), expected)

    def test_user_source_takes_precedence_and_never_leaks_into_the_record(self):
        user = self.cargo / 'config'
        custom = registry.MIRROR.replace(registry.ALIYUN, 'sparse+https://example.invalid/private-marker/')
        user.write_text(custom)
        self.config.write_text(registry.MIRROR)
        value = registry.configure(self.home, 'aliyun')
        self.assertTrue(value.startswith('custom-'))
        self.assertEqual(user.read_text(), custom)
        self.assertEqual(self.config.read_text(), registry.MIRROR)
        self.assertNotIn('private-marker', (self.disk / '.cargo-registry.json').read_text())
        user.unlink()
        self.config.unlink()
        with self.assertRaisesRegex(ValueError, 'original explicit'):
            registry.configure(self.home, 'aliyun')
        self.assertFalse(self.config.exists())

    def test_staging_configures_the_account_before_transferring_the_round(self):
        for mode in ('cold', 'prebaked'):
            guest = Mock(opening={'disk_owner': 1, 'cargo_registry': 'aliyun', 'template': {'mode': mode}})
            guest.configure_registry.side_effect = ValueError('conflict')
            with self.assertRaisesRegex(ValueError, 'conflict'):
                dev_transport.SSHGuest.stage(guest, {}, None, None)
            self.assertEqual(guest.mock_calls, [call.configure_registry()])

    def test_retained_disk_rejects_an_unexpected_user_source_without_changing_it(self):
        registry.configure(self.home, 'aliyun')
        explicit = registry.MIRROR.replace(registry.ALIYUN, 'sparse+https://example.invalid/index/')
        self.config.write_text(explicit)
        with self.assertRaisesRegex(ValueError, 'retained work disk'):
            registry.configure(self.home, 'aliyun')
        self.assertEqual(self.config.read_text(), explicit)

    def test_missing_trusted_commit_never_runs_a_local_registry_script(self):
        guest = Mock(opening={'preparation_sha': 'c' * 40})
        with patch.object(dev_transport.subprocess, 'check_output', side_effect=OSError('unavailable revision')):
            with self.assertRaisesRegex(OSError, 'unavailable revision'):
                dev_transport.SSHGuest.configure_registry(guest)
        guest._run.assert_not_called()

    def test_controller_passes_the_selected_source_to_the_development_account(self):
        revision = 'c' * 40
        guest = Mock(opening={'cargo_registry': 'aliyun',
                              'preparation_sha': revision},
                     home=str(self.home), directory=self.home)
        guest._run.return_value = b'{"source":"aliyun"}'
        with patch.object(dev_transport.subprocess, 'check_output', return_value='pinned script') as read:
            dev_transport.SSHGuest.configure_registry(guest)
        self.assertEqual(read.call_args.args[0][-1], revision + ':tools/ci/aliyun_ci/instance/dev_registry.py')
        self.assertEqual(guest._run.call_args.args[0][-3], 'pinned script')
        self.assertEqual(guest._run.call_args.args[0][-2:], [str(self.home), 'aliyun'])
        self.assertEqual(json.loads((self.home / 'cargo-registry.json').read_bytes()), {'source': 'aliyun'})
