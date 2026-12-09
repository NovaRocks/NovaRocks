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
"""Exercise both native inputs and the generated documentation sections."""
from contextlib import redirect_stderr, redirect_stdout
import importlib.util
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

CI = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CI))
spec = importlib.util.spec_from_file_location('functional_catalog_map', CI / 'functional-catalog-map.py')
catalog_map = importlib.util.module_from_spec(spec)
spec.loader.exec_module(catalog_map)


def suite(name, cases, primary=None):
    return {
        'name': name,
        'cases': cases,
        'functional': {'primary': primary},
        'tier': 'admission',
        'explicit_only': False,
    }


def case(name, primary, *secondary):
    return {'case': name, 'features': {'primary': primary, 'secondary': list(secondary)},
            'owned_inputs': [{'path': f'sql/{name}.sql', 'kind': 'member'}],
            'id': f'sql-case:fixture/{name}', 'disabled_reason': None,
            'tier': 'admission', 'explicit_only': False, 'conditions': {}}


def scenario(name, primary, *secondary):
    return {'name': name, 'features': {'primary': primary, 'secondary': list(secondary)},
            'owned_inputs': [{'path': f'scenarios/{name}.rs', 'kind': 'member'}]}


class FunctionalCatalogMapTest(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.catalog = root / 'catalog.toml'
        self.catalog.write_text(
            '[[feature]]\nid = "limit"\ndescription = "Row counts"\n'
            '[[feature]]\nid = "cte"\ndescription = "Shared CTEs"\nboundary = "Use this for CTE consumers."\n'
            '[[feature]]\nid = "membership"\ndescription = "Worker membership"\n'
        )
        self.functional_readme = root / 'functional.md'
        self.sql_readme = root / 'sql.md'
        self.functional_readme.write_text(
            '# Functional catalog\n\n<!-- functional-catalog-map:start -->\n<!-- functional-catalog-map:end -->\n'
        )
        self.sql_readme.write_text('# SQL\n\n<!-- sql-suite-map:start -->\n<!-- sql-suite-map:end -->\n')
        self.sql_json = root / 'sql.json'
        self.system_json = root / 'system.json'
        self.suites = [
            suite('relation', [case('offset', 'limit'), case('shared', 'cte', 'limit')], 'limit'),
            suite('mixed', [case('limit', 'limit')]),
        ]
        self.scenarios = [
            scenario('lifecycle/replacement', 'membership'),
            scenario('query/limit', 'limit'),
        ]
        self.save_inputs()
        self.enterContext(patch.multiple(
            catalog_map, CATALOG=self.catalog, FUNCTIONAL_README=self.functional_readme,
            SQL_README=self.sql_readme,
        ))
        self.enterContext(redirect_stdout(io.StringIO()))
        self.stderr = self.enterContext(redirect_stderr(io.StringIO()))

    def save_inputs(self):
        self.sql_json.write_text(json.dumps({'schema': 1, 'suites': self.suites}))
        self.system_json.write_text(json.dumps({'schema': 1, 'scenarios': self.scenarios}))

    def generate(self, *options):
        catalog_map.main([
            '--sql-declarations', str(self.sql_json), '--system-declarations', str(self.system_json),
            *options,
        ])

    def contents(self):
        return self.functional_readme.read_text(), self.sql_readme.read_text()

    def test_merges_sides_and_keeps_features_present_on_one_side(self):
        self.generate()
        functional, sql = self.contents()
        self.assertIn('### `limit`\n\nRow counts', functional)
        self.assertIn('**SQL primary**\n\n- `sql-case:mixed/limit`\n- `sql-case:relation/offset`', functional)
        self.assertIn('**SQL secondary**\n\n- `sql-case:relation/shared`', functional)
        self.assertIn('**System primary**\n\n- `system-scenario:query/limit`', functional)
        self.assertIn('Use this for CTE consumers.', functional)
        self.assertIn('system-scenario:lifecycle/replacement', functional)
        self.assertIn('[definition](', functional)
        self.assertIn('scenarios/query/limit.rs)', functional)
        self.assertIn('| `relation` | `limit` | admission |', sql)
        self.assertIn('| `mixed` | — | admission |', sql)
        self.assertNotIn('Reuse scope', sql)
        self.generate('--check')

    def test_preserves_paused_reasons_and_execution_prerequisites(self):
        self.suites[0].update(disabled_reason='unsupported input')
        for case in self.suites[0]['cases']:
            case.update(
                tier='full', explicit_only=True, disabled_reason='unsupported input',
                conditions={'heavy': {'reason': 'fixture', 'detail': 'requires a prepared dataset'}},
            )
        self.scenarios[0]['paused_reason'] = 'unavailable reference'
        self.save_inputs()
        self.generate()
        functional, sql = self.contents()
        self.assertIn('`sql-case:relation/offset` (paused: unsupported input)', functional)
        self.assertIn('`system-scenario:lifecycle/replacement` (paused: unavailable reference)', functional)
        self.assertIn('full<br>fixture: requires a prepared dataset<br>DISABLED: unsupported input', sql)
        self.generate('--check')

    def test_rejects_old_projection_without_writing(self):
        previous = self.contents()
        self.suites[0]['reuse'] = {'scope': 'case'}
        self.save_inputs()
        with self.assertRaisesRegex(ValueError, 'obsolete SQL declarations'):
            self.generate()
        del self.suites[0]['reuse']
        self.scenarios[0]['declaration'] = {'initial_state': 'isolated'}
        self.save_inputs()
        with self.assertRaisesRegex(ValueError, 'obsolete System declarations'):
            self.generate()
        self.assertEqual(previous, self.contents())

    def test_reports_all_unused_features_before_writing(self):
        previous = self.contents()
        self.catalog.write_text(self.catalog.read_text() +
                                '[[feature]]\nid = "unused-z"\ndescription = "Z"\n'
                                '[[feature]]\nid = "unused-a"\ndescription = "A"\n')
        with self.assertRaisesRegex(ValueError, 'no SQL or System members: unused-a, unused-z'):
            self.generate()
        self.assertEqual(previous, self.contents())

    def test_requires_both_saved_declaration_files(self):
        previous = self.contents()
        for side, path in [('sql', self.sql_json), ('system', self.system_json)]:
            with self.subTest(side=side), self.assertRaises(SystemExit) as error:
                catalog_map.main([f'--{side}-declarations', str(path)])
            self.assertEqual(error.exception.code, 2)
        self.assertIn('both --sql-declarations and --system-declarations', self.stderr.getvalue())
        self.assertEqual(previous, self.contents())

    def test_input_order_does_not_change_documentation(self):
        self.generate()
        expected = self.contents()
        self.suites.reverse()
        for entry in self.suites:
            entry['cases'].reverse()
        self.scenarios.reverse()
        self.save_inputs()
        self.generate()
        self.assertEqual(expected, self.contents())
        self.generate('--check')

    def test_refresh_preserves_prose_around_generated_blocks(self):
        for path in (self.functional_readme, self.sql_readme):
            path.write_text(path.read_text() + '\n## Manual instructions\n')
        self.generate()
        for text in self.contents():
            self.assertTrue(text.startswith('# '))
            self.assertTrue(text.endswith('\n\n## Manual instructions\n'))
        self.generate('--check')

    def test_stale_check_and_failed_prepared_list_do_not_update_sections(self):
        previous = self.contents()
        with self.assertRaisesRegex(ValueError, 'stale generated sections'):
            self.generate('--check')
        self.assertEqual(previous, self.contents())
        with patch.object(catalog_map, 'program_path', side_effect=[
            Path('/prepared/sql'), Path('/prepared/system'),
        ]) as bind:
            with patch.object(catalog_map.subprocess, 'run', side_effect=[
                catalog_map.subprocess.CompletedProcess([], 0, self.sql_json.read_text(), ''),
                catalog_map.subprocess.CompletedProcess([], 1, '', 'scenario declarations invalid'),
            ]) as run:
                with self.assertRaisesRegex(ValueError, 'novarocks-system-tests.*scenario declarations invalid'):
                    catalog_map.main(['--prepared', self.catalog.parent.as_posix()])
        self.assertEqual([call.args for call in bind.call_args_list], [
            (self.catalog.parent / 'artifacts.json', 'novarocks-sql-test'),
            (self.catalog.parent / 'artifacts.json', 'novarocks-system-tests'),
        ])
        self.assertEqual([call.args[0] for call in run.call_args_list], [
            ['/prepared/sql', '--list-declarations'], ['/prepared/system', '--list-declarations'],
        ])
        self.assertEqual(previous, self.contents())

    def test_filtered_inputs_are_rejected(self):
        selections = [(self.sql_json, {'features': ['limit']}),
                      (self.system_json, {'explicit_members': ['system-scenario:query/limit']})]
        for path, selection in selections:
            with self.subTest(path=path):
                original = path.read_text()
                document = json.loads(original)
                document['selection'] = selection
                path.write_text(json.dumps(document))
                try:
                    with self.assertRaisesRegex(ValueError, 'unfiltered --list-declarations'):
                        self.generate()
                finally:
                    path.write_text(original)


if __name__ == '__main__':
    unittest.main()
