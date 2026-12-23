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
"""Join manual SQL dispatch to the independent, unfiltered declaration."""
from collections import Counter
import json
from pathlib import Path
import sys

from identity_snapshot import atomic_json
from invocation_record import command_inputs, sql_selection


def expected(root, scope):
    value = json.loads((root / 'declarations.json').read_text())
    if value.get('ok') is not True or scope not in ('default', 'full'):
        raise ValueError('SQL dispatch requires successful declarations and a complete scope')
    suites = {}
    for name, cases in value['sql_scope'].items():
        chosen = {unit: case for unit, case in cases.items()
                  if case['active'] and (scope == 'full' or not case['explicit'])}
        if chosen:
            suites[name] = chosen
    if not suites:
        raise ValueError('SQL scope has no eligible members')
    return suites


def discover(root, scope, names):
    suites = expected(root, scope)
    if Counter(names) != Counter(suites.keys()):
        raise ValueError('native SQL discovery differs from declared suites')
    (root / 'sql/input-issues').mkdir()
    for name in names:
        cases = suites[name].values()
        flags = ['serial' if any('hms' in case['inputs'] for case in cases) else 'ordinary',
                 'mv' if any(case['mv'] for case in cases) else 'shared']
        (root / 'sql' / (name + '.flags')).write_text(' '.join(flags) + '\n')
    atomic_json(root / 'sql/dispatch.json', dict(schema=1, scope=scope, suites=names, calls=[]))


def bind(root, name, explicit, argv):
    state = json.loads((root / 'sql/dispatch.json').read_text())
    cases = expected(root, state['scope'])[name]
    if name != state['suites'][len(state['calls'])]:
        raise ValueError('unexpected SQL suite dispatch order')
    selected, spec = sql_selection(Path.cwd(), name, argv, command_inputs(argv))
    if Counter(selected) != Counter(cases.keys()):
        raise ValueError(f'{name}: actual SQL selection differs from the declared scope')
    hms = [unit for unit in selected if 'hms' in cases[unit]['inputs']]
    if hms and explicit != 'true':
        issues = [dict(unit=unit, input='HMS', category='authorization') for unit in hms]
        atomic_json(root / f'sql/input-issues/{name}.json',
                    dict(schema=1, suite=name, log=f'sql/{name}.preparation.log', issues=issues))
        raise ValueError('HMS requires explicit --scope full --sql-config PATH for this run')
    atomic_json(root / f'sql/{name}.bound.json', dict(spec, bound_argv=argv, units=selected))


def dispatched(root, record=None):
    path = root / 'sql/dispatch.json'
    state = json.loads(path.read_text())
    calls = state['calls']
    if record is not None:
        call = json.loads(Path(record).read_text())
        if (call['kind'] != 'sql-suite' or call['run_id'] != root.name
                or call['name'] != state['suites'][len(calls)] or 'exit' not in call):
            raise ValueError('unexpected or unfinished SQL invocation')
        calls.append(dict(suite=call['name'], invocation_id=call['invocation_id'], units=call['units']))
        atomic_json(path, state)
        return
    actual = Counter(unit for call in calls for unit in call['units'])
    suites = expected(root, state['scope'])
    if ([call['suite'] for call in calls] != state['suites']
            or actual != Counter(unit for cases in suites.values() for unit in cases)):
        raise ValueError('manual SQL dispatch does not cover its declared members exactly once')


if __name__ == '__main__':
    action, directory, *args = sys.argv[1:]
    root = Path(directory)
    if action == 'discover':
        discover(root, args[0], args[1:])
    elif action == 'bind':
        bind(root, args[0], args[1], args[2:])
    elif action == 'dispatched':
        dispatched(root, *args)
    else:
        raise ValueError(action)
