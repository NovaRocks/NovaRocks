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
"""Validate an author declaration and resolve owned native test inputs."""

import json
from pathlib import PurePosixPath


SIDES = ('sql', 'system')


def _object(value, name, required, optional=()):
    if not isinstance(value, dict):
        raise ValueError(f'{name} must be an object')
    missing = set(required) - value.keys()
    unknown = value.keys() - set(required) - set(optional)
    if missing or unknown:
        raise ValueError(f'{name} has missing fields {sorted(missing)} and unknown fields {sorted(unknown)}')


def _text(value, name):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f'{name} must be a nonempty string')
    return value


def _path(value, name):
    value = _text(value, name)
    path = PurePosixPath(value)
    if path.is_absolute() or '..' in path.parts or str(path) != value or value == '.':
        raise ValueError(f'{name} must be a canonical repository-relative path: {value!r}')
    return value


def _array(value, name):
    if not isinstance(value, list):
        raise ValueError(f'{name} must be an array')
    return value


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f'duplicate declaration field {key!r}')
        result[key] = value
    return result


def read_declaration(path):
    return parse_declaration(path.read_bytes())


def parse_declaration(raw):
    return validate_declaration(json.loads(raw, object_pairs_hook=_unique_object))


def validate_declaration(document):
    _object(document, 'verification declaration', ('version', 'features', 'inputs'),
            ('workspace_evidence',))
    if type(document['version']) is not int or document['version'] != 1:
        raise ValueError('unsupported verification declaration version')
    features = _array(document['features'], 'features')
    if not features or 'workspace_evidence' in document:
        _text(document.get('workspace_evidence'), 'workspace_evidence')
    feature_ids = set()
    for feature in features:
        _object(feature, 'feature', ('id', 'kind', 'reason'), ('added_during_execution',))
        identity = _text(feature['id'], 'feature.id')
        if identity in feature_ids:
            raise ValueError(f'duplicate declared feature {identity!r}')
        feature_ids.add(identity)
        if feature['kind'] not in ('behavior', 'implementation'):
            raise ValueError(f'invalid kind for feature {identity!r}')
        _text(feature['reason'], f'feature {identity} reason')
        if 'added_during_execution' in feature and feature['added_during_execution'] is not True:
            raise ValueError(f'added_during_execution must be true for feature {identity!r}')
    paths = set()
    for item in _array(document['inputs'], 'inputs'):
        _object(item, 'input', ('path', 'members', 'reason'))
        path = _path(item['path'], 'input.path')
        if path in paths:
            raise ValueError(f'duplicate explanation for input {path!r}')
        paths.add(path)
        _text(item['reason'], f'input {path} reason')
        if item['members'] != 'all':
            members = [_text(member, f'member for {path}') for member in
                       _array(item['members'], f'members for {path}')]
            if len(set(members)) != len(members):
                raise ValueError(f'duplicate explained member for input {path!r}')
    return document


def owned_inputs(sql, system):
    """Index the canonical paths published by surviving native members."""
    members = {
        'sql': ((f"sql-case:{suite['name']}/{case['case']}", case)
                for suite in sql['suites'] for case in suite['cases']),
        'system': ((f"system-scenario:{item['name']}", item)
                   for item in system['scenarios']),
    }
    paths = {}
    for side, rows in members.items():
        identities = set()
        for identity, row in rows:
            if row.get('id') != identity:
                raise ValueError(f'native {side} member lacks its qualified identity: {identity!r}')
            if identity in identities:
                raise ValueError(f'duplicate native {side} member {identity!r}')
            identities.add(identity)
            for entry in _array(row.get('owned_inputs'), f'owned_inputs for {identity}'):
                _object(entry, f'owned input for {identity}', ('path', 'kind'))
                path = _path(entry['path'], 'owned input path')
                kind = entry['kind']
                if kind not in ('member', 'container'):
                    raise ValueError(f'invalid native input kind for {path!r}: {kind!r}')
                owner = paths.setdefault(path, {'kind': kind, 'members': {}})
                if owner['kind'] != kind:
                    raise ValueError(f'conflicting native input kinds for {path!r}')
                if kind == 'member' and owner['members'] and identity not in owner['members']:
                    raise ValueError(f'member input {path!r} has multiple owners')
                owner['members'][identity] = side
    return paths


def exact_members(changed_paths, paths, explanations):
    """Return exact selectors and the input reasons that selected each one."""
    changed = set(changed_paths)
    explained = {entry['path']: entry for entry in explanations}
    selected = {side: {} for side in SIDES}
    for path, entry in explained.items():
        if path not in changed:
            raise ValueError(f'explained input is absent from the diff: {path}')
        owner = paths.get(path)
        if owner is None or owner['kind'] != 'container':
            raise ValueError(f'explained input is not a target native container: {path}')
        if entry['members'] != 'all':
            invalid = set(entry['members']) - owner['members'].keys()
            if invalid:
                raise ValueError(f'members do not belong to container {path}: {sorted(invalid)}')
    for path in sorted(changed & paths.keys()):
        owner = paths[path]
        members = owner['members']
        if owner['kind'] == 'member':
            requested = members
            reason = 'changed native member input'
        else:
            if path not in explained:
                raise ValueError(f'changed native container requires an explanation: {path}; '
                                 f'owned members: {", ".join(sorted(members))}')
            entry = explained[path]
            requested = members if entry['members'] == 'all' else entry['members']
            reason = entry['reason']
        for identity in sorted(requested):
            selected[members[identity]].setdefault(identity, []).append({
                'path': path, 'kind': owner['kind'], 'reason': reason,
            })
    return selected


def selector_arguments(features, exact):
    return [argument for option, values in (('--feature', features), ('--member', sorted(exact)))
            for value in values for argument in (option, value)]


# Design: ADR-0304 (docs/adr/ADR-0304-verify-declared-features-in-development.md)
def system_execution_selection(features, exact, listing, filtered_listing):
    report = listing['selection']
    paused = {row['id'] for row in report['paused']}
    active = [row for row in report['members'] if row['id'] not in paused]
    if not active:
        return [], []
    arguments = selector_arguments(features, exact.keys() - paused)
    execution_listing = filtered_listing('system', arguments)
    projected = execution_listing['selection']
    projected_paused = {row['id'] for row in projected['paused']}
    execution_active = [row for row in projected['members'] if row['id'] not in projected_paused]
    expected_batches = listing['batch_requirements']
    if execution_active != active or execution_listing['batch_requirements'] != expected_batches:
        raise ValueError('active System dispatch differs from the original discovery')
    return arguments, [row['id'] for row in active]


def resolve(paths, declaration, sql, system, filtered_listing):
    owners = owned_inputs(sql, system)
    exact = exact_members(paths, owners, declaration['inputs'])
    features = [feature['id'] for feature in declaration['features']]
    active_features = set()
    result = {}
    for side in SIDES:
        arguments = selector_arguments(features, exact[side])
        if not arguments:
            result[side] = {'arguments': [], 'members': [], 'paused': [], 'empty': [],
                            'batch_requirements': []}
            if side == 'system':
                result[side].update(execution_arguments=[], execution_members=[])
            continue
        listing = filtered_listing(side, arguments)
        report = listing['selection']
        paused = {row['id'] for row in report['paused']}
        members = []
        system_scenarios = {item['id']: item for item in listing.get('scenarios', [])}
        for row in report['members']:
            active = row['id'] not in paused
            if active:
                active_features.update(reason['feature'] for reason in row['reasons'])
            member = dict(row, active=active, input_reasons=exact[side].get(row['id'], []))
            if side == 'system' and row['id'] in system_scenarios:
                member['features'] = system_scenarios[row['id']]['features']
            members.append(member)
        result[side] = {
            'arguments': arguments,
            'members': members,
            'paused': report['paused'],
            'empty': report['empty'],
            'batch_requirements': listing.get('batch_requirements', []),
        }
        if side == 'system':
            execution_arguments, execution_members = system_execution_selection(
                features, exact[side], listing, filtered_listing)
            result[side].update(execution_arguments=execution_arguments,
                                execution_members=execution_members)
    missing = set(features) - active_features
    if missing:
        raise ValueError(f'no active native members for declared features: {sorted(missing)}')
    for side, report in result.items():
        matched = {member['id']: member for member in report['members']}
        explanations = []
        for entry in declaration['inputs']:
            owner = owners[entry['path']]
            members = []
            for identity, native_side in sorted(owner['members'].items()):
                if native_side != side:
                    continue
                selected = entry['members'] == 'all' or identity in entry['members']
                active = matched.get(identity, {}).get('active')
                members.append({'id': identity, 'selected_by_explanation': selected,
                                'status': 'selected' if active else 'paused' if active is False
                                else 'not_selected'})
            if members:
                explanations.append({'path': entry['path'], 'reason': entry['reason'], 'members': members})
        report['input_explanations'] = explanations
    return result, owners.keys()
