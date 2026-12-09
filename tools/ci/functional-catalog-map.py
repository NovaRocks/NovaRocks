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
"""Generate the functional catalog and SQL suite map from native declarations."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tomllib
from urllib.parse import quote

from lib.program_receipt import program_path

REPO = Path(__file__).resolve().parents[2]
CATALOG = REPO / 'tests/functional-catalog/catalog.toml'
FUNCTIONAL_README = CATALOG.with_name('README.md')
SQL_README = REPO / 'tests/sql/correctness/README.md'
FUNCTIONAL_MARKER = 'functional-catalog-map'
SQL_MARKER = 'sql-suite-map'


# Design: ADR-0300 (docs/adr/ADR-0300-declare-functional-test-membership-at-native-owners.md)
def read_declarations(prepared, sql_path, system_path):
    if prepared is None:
        return (
            json.loads(sql_path.read_text(encoding='utf-8')),
            json.loads(system_path.read_text(encoding='utf-8')),
        )

    def list_runner(program):
        runner = program_path(prepared / 'artifacts.json', program)
        result = subprocess.run(
            [str(runner), '--list-declarations'], cwd=REPO, capture_output=True, text=True
        )
        if result.returncode:
            message = result.stderr.strip()
            raise ValueError(f'{program} --list-declarations exited {result.returncode}: {message}')
        return json.loads(result.stdout)

    return list_runner('novarocks-sql-test'), list_runner('novarocks-system-tests')


def native_entries(document, key):
    if not isinstance(document, dict) or document.get('schema') != 1:
        raise ValueError(f'unsupported native declaration schema for {key}')
    if document.get('selection') is not None:
        raise ValueError(f'{key} must come from an unfiltered --list-declarations')
    if not isinstance(document.get(key), list):
        raise ValueError(f'missing native declaration entries for {key}')
    return document[key]


def collect_members(features, suites, scenarios):
    groups = ('SQL primary', 'SQL secondary', 'System primary', 'System secondary')
    members = {feature_id: {group: [] for group in groups} for feature_id in features}
    seen = set()

    def add(side, member_id, declaration, paused_reason, definition=None):
        if member_id in seen:
            raise ValueError(f'duplicate native member: {member_id}')
        seen.add(member_id)
        primary = declaration['primary']
        secondary = declaration['secondary']
        if not isinstance(secondary, list):
            raise ValueError(f'invalid secondary feature list for {member_id}')
        for group, ids in [('primary', [primary]), ('secondary', secondary)]:
            for feature_id in ids:
                if feature_id not in members:
                    raise ValueError(f'unknown feature {feature_id!r} for {member_id}')
                members[feature_id][f'{side} {group}'].append((member_id, paused_reason, definition))

    for suite in suites:
        if 'reuse' in suite or 'impact' in suite:
            raise ValueError('obsolete SQL declarations: rebuild the SQL runner')
        for case in suite['cases']:
            member_id = f"sql-case:{suite['name']}/{case['case']}"
            require_owned_inputs(member_id, case)
            add('SQL', member_id, case['features'], case['disabled_reason'])
    for scenario in scenarios:
        member_id = f"system-scenario:{scenario['name']}"
        if {'impact', 'basis', 'initial_state'} & scenario.get('declaration', {}).keys():
            raise ValueError('obsolete System declarations: rebuild the System runner')
        require_owned_inputs(member_id, scenario)
        definition = scenario['owned_inputs'][0]['path']
        add('System', member_id, scenario['features'], scenario.get('paused_reason'), definition)
    unused = sorted(feature_id for feature_id, by_group in members.items() if not any(by_group.values()))
    if unused:
        raise ValueError('features with no SQL or System members: ' + ', '.join(unused))
    return members


def require_owned_inputs(member_id, member):
    inputs = member.get('owned_inputs')
    if not isinstance(inputs, list) or not inputs:
        raise ValueError(f'missing native owned_inputs for {member_id}')


def table_escape(text):
    return text.replace('|', '\\|').replace('\n', ' ')


def render_sql_table(suites, features):
    rows = ['| Suite | Default primary feature | Tier and prerequisites |',
            '|---|---|---|']
    seen = set()
    for suite in sorted(suites, key=lambda value: value['name']):
        name = suite['name']
        if name in seen:
            raise ValueError(f'duplicate native SQL suite: {name}')
        seen.add(name)
        primary = suite['functional']['primary']
        if primary is not None and primary not in features:
            raise ValueError(f'unknown default primary feature {primary!r} for SQL suite {name}')
        tiers = sorted({case['tier'] for case in suite['cases']})
        requirements = [' / '.join(tiers)]
        topology = set()
        fixtures = set()
        heavy_reasons = set()
        for case in suite['cases']:
            conditions = case['conditions']
            if 'real_backends' in conditions:
                topology.add(f"{conditions['real_backends']} real BEs")
            elif conditions.get('runner_cross_process'):
                topology.add('runner-owned cross-process')
            if 'prepared_dataset' in conditions:
                dataset = conditions['prepared_dataset']
                fixtures.add(f"{dataset['dataset']} scale {dataset['scale']} READY")
            elif conditions.get('rest_isolation') == 'mv':
                fixtures.add('private MV REST')
            elif conditions.get('catalogs'):
                fixtures.add('catalogs: ' + ', '.join(conditions['catalogs']))
            heavy = conditions.get('heavy')
            if case['explicit_only'] and not heavy:
                raise ValueError(f"explicit SQL case has no heavy declaration: {case['id']}")
            if heavy:
                heavy_reasons.add(heavy['reason'] + ': ' + heavy['detail'])
        requirements.extend(sorted(topology))
        requirements.extend(sorted(fixtures))
        requirements.extend(sorted(heavy_reasons))
        if suite.get('disabled_reason'):
            requirements.append('DISABLED: ' + suite['disabled_reason'])
        rows.append('| `{}` | {} | {} |'.format(
            table_escape(name), f'`{primary}`' if primary is not None else '—',
            '<br>'.join(map(table_escape, requirements))))
    return '\n'.join(rows)


def render_functional_catalog(features, members):
    lines = []
    for feature_id, feature in sorted(features.items()):
        lines.extend([f'### `{feature_id}`', '', feature['description'], ''])
        if 'boundary' in feature:
            lines.extend([feature['boundary'], ''])
        for group, identities in members[feature_id].items():
            if identities:
                lines.extend([f'**{group}**', ''])
                for identity, paused_reason, definition in sorted(identities):
                    row = f'- `{identity}`'
                    if paused_reason:
                        row += ' (paused: ' + paused_reason.replace('\n', ' ') + ')'
                    if definition:
                        path = os.path.relpath(REPO / definition, FUNCTIONAL_README.parent)
                        row += f' · [definition]({quote(path)})'
                    lines.append(row)
                lines.append('')
    return '\n'.join(lines).rstrip()


def update_block(text, marker, body):
    start, end = f'<!-- {marker}:start -->', f'<!-- {marker}:end -->'
    if text.count(start) != 1 or text.count(end) != 1 or text.index(start) >= text.index(end):
        raise ValueError(f'{marker} requires one ordered pair of generated block markers')
    return text[:text.index(start) + len(start)] + '\n' + body + '\n' + text[text.index(end):]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', action='store_true')
    parser.add_argument('--prepared', type=Path, help='Directory from test-run.py prepare')
    parser.add_argument('--sql-declarations', type=Path, help='Unfiltered SQL declaration JSON')
    parser.add_argument('--system-declarations', type=Path, help='Unfiltered System declaration JSON')
    options = parser.parse_args(argv)
    if options.prepared:
        if options.sql_declarations or options.system_declarations:
            parser.error('--prepared cannot be combined with saved declarations')
    elif not (options.sql_declarations and options.system_declarations):
        parser.error('provide --prepared or both --sql-declarations and --system-declarations')

    sql, system = read_declarations(options.prepared, options.sql_declarations, options.system_declarations)
    suites, scenarios = native_entries(sql, 'suites'), native_entries(system, 'scenarios')
    with CATALOG.open('rb') as file:
        entries = tomllib.load(file)['feature']
    features = {entry['id']: entry for entry in entries}
    if len(features) != len(entries):
        raise ValueError('duplicate ID in the functional catalog')
    members = collect_members(features, suites, scenarios)
    readmes = [
        (FUNCTIONAL_README, FUNCTIONAL_MARKER, render_functional_catalog(features, members)),
        (SQL_README, SQL_MARKER, render_sql_table(suites, features)),
    ]
    updates = []
    for path, marker, body in readmes:
        previous = path.read_text(encoding='utf-8')
        updated = update_block(previous, marker, body)
        if previous != updated:
            updates.append((path, updated))
    if options.check and updates:
        raise ValueError('stale generated sections: ' + ', '.join(str(path) for path, _ in updates))
    for path, updated in updates:
        path.write_text(updated, encoding='utf-8')
    print('Functional catalog and SQL suite map are current.')


if __name__ == '__main__':
    try:
        main()
    except (OSError, ValueError, KeyError, TypeError) as error:
        sys.exit('error: ' + str(error))
