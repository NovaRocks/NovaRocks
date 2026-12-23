#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from verification import cli
from verification.report_inventory import Inventory, rust, test_sources, versions


class InventoryTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.output = self.root / 'inventory'
        self.observer = Inventory(self.root, self.output)
        self.observer.source = {'dirty': True}

    def test_failure_preserves_only_reached_domains(self):
        for observer in (None, self.observer):
            with patch.object(cli.run, 'prepared_inventory', return_value={'receipt': {}, 'metadata': {}}), \
                 patch.object(cli.run, 'runner_declarations',
                              side_effect=[{'suites': []}, ValueError('native')]) as native, \
                 patch.object(cli.run, 'stage_declarations') as stages:
                with self.assertRaisesRegex(ValueError, 'native'):
                    cli.declarations(self.root, self.root, observer)
                self.assertEqual([call.args[-1] for call in native.call_args_list],
                                 ['novarocks-sql-test', 'novarocks-system-tests'])
                stages.assert_not_called()
        self.assertEqual(json.loads((self.output / 'sql.json').read_text())['members'], [])
        self.assertEqual(json.loads((self.output / 'system.json').read_text())['status'], 'failed')
        self.assertFalse((self.output / 'stages.json').exists())

    def test_preparation_failure_and_report_write_failure_are_independent(self):
        with patch.object(cli, 'preparation', side_effect=ValueError('prepare')):
            with self.assertRaisesRegex(ValueError, 'prepare'):
                cli.main(['check-declarations', '--inventory-dir', str(self.output)])
        self.assertEqual(json.loads((self.output / 'preparation.json').read_text())['status'], 'failed')
        with patch('verification.report_inventory.write_record', side_effect=OSError('disk')):
            self.assertEqual(self.observer.read('stages', lambda: {'stages': []}), {'stages': []})

    def test_sql_dispatch_does_not_depend_on_optional_retention(self):
        self.observer.source = {'dirty': True}
        case = dict(id='sql-case:s/c', case='c', explicit_only=False, conditions={'spark': True},
                    disabled_reason=None, owned_inputs=[])
        document = dict(schema=1, suites=[dict(name='s', cases=[case])])
        with patch('verification.report_inventory.write_record', side_effect=OSError('disk')) as write:
            native = self.observer.read('sql', lambda: document)
            write.assert_called_once()
        self.assertEqual(cli.sql_scope(native)['s']['sql-case:s/c']['inputs'], ['spark'])

    def test_shared_versions_and_paused_instance(self):
        def git(*args):
            subprocess.run(['git', *args], cwd=self.root, check=True, capture_output=True)
        git('init')
        def snapshot(content):
            (self.root / 'shared').write_text(content)
            git('add', 'shared')
            git('-c', 'user.name=Test', '-c', 'user.email=test@example.org', 'commit', '-m', 'Fixture')
            return versions(self.root, ['shared'], {'dirty': False})
        first = snapshot('first')
        self.assertNotEqual(first, snapshot('second'))
        self.assertEqual(versions(self.root, ['shared'], {'dirty': True}), {'shared': None})
        self.observer.source = {'dirty': False}
        self.observer.save('system', {'scenarios': [
            dict(id=name, default=not reason, explicit=False, paused_reason=reason,
                 launch_profile='functional', declaration={'fixture': name}, owned_inputs=[{'path': 'shared'}])
            for name, reason in [('a', None), ('b', 'paused')]]})
        saved = json.loads((self.output / 'system.json').read_text())
        self.assertEqual(len(saved['files']), 1)
        self.assertEqual(saved['members'][1]['paused'], 'paused')
        self.assertNotEqual(saved['members'][0]['requirements'], saved['members'][1]['requirements'])

    def test_integration_target_includes_its_assertion_modules(self):
        path = self.root / 'it-123'
        dep = path.with_suffix('.d')
        binding = {'kind': 'test', 'binary-path': str(path)}
        self.assertFalse(test_sources(binding, 'it/main.rs', self.root))
        dep.write_text(f'{dep}: it/main.rs it/assertions.rs input.txt\n')
        self.assertEqual(test_sources(binding, 'it/main.rs', self.root),
                         ['input.txt', 'it/assertions.rs', 'it/main.rs'])
        self.assertFalse(test_sources(binding, 'other/main.rs', self.root))
        self.assertFalse(test_sources(dict(binding, kind='lib'), 'it/main.rs', self.root))

    def test_rust_empty_declaration_does_not_prove_definition(self):
        prepared = dict.fromkeys(('profile', 'platform', 'host', 'cargo_profile', 'config_sha256',
                                  'rustc_version', 'cargo_version', 'nextest_version'), 'test')
        prepared['build_environment'] = {'NAME': 'private'}
        (self.root / 'prepared.json').write_text(json.dumps(prepared))
        binding = {'package-id': 'pkg', 'binary-name': 'bin', 'kind': 'lib'}
        (self.root / 'test-artifacts.json').write_text(json.dumps({'binaries': {'bin': binding}}))
        listing = {'rust-suites': {'bin': {'testcases': {
            'ignored': {'ignored': True, 'filter-match': {'status': 'matches'}}}}}}
        for decl, state in [({}, 'undeclared'), ({'runtime-inputs': [], 'env-inputs': []}, 'empty')]:
            package = dict(id='pkg', name='pkg', targets=[], metadata={'novarocks': {'test': decl}})
            rows, paths, details = rust(listing, self.root, {'packages': [package]})
            self.assertFalse(rows[0]['default'])
            self.assertEqual(details['programs']['bin']['input_state'], state)
            self.assertFalse(details['programs']['bin']['definition_known'])
            self.assertNotIn('private', json.dumps(details))


if __name__ == '__main__':
    unittest.main()
