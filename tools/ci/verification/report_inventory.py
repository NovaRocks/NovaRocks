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
"""Retain declarations as the manual verifier reaches each native reader."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys

from .declarations import _declaration, native_stage_mode
from .model import UnitKey
from .record import write_record


def fingerprint(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def versions(repo, paths, source):
    """Use index blobs only for clean tracked regular files in this preparation."""
    result = dict.fromkeys(paths)
    if source.get('dirty') is not False:
        return result
    entries = subprocess.check_output(['git', 'ls-files', '-s', '-z'], cwd=repo)
    for entry in entries.split(b'\0'):
        if entry:
            meta, name = entry.split(b'\t', 1)
            mode, blob, stage = meta.split()
            path = name.decode(errors='surrogateescape')
            if path in result and mode.startswith(b'100') and stage == b'0':
                result[path] = blob.decode()
    return result


def functional(domain, data):
    if domain == 'sql':
        entries = (case for suite in data['suites'] for case in suite['cases'])
    else:
        entries = data['scenarios']
    rows = []
    for entry in entries:
        explicit = entry['explicit_only' if domain == 'sql' else 'explicit']
        paused = entry.get('disabled_reason' if domain == 'sql' else 'paused_reason')
        row = dict(unit=entry['id'], paused=paused, explicit=explicit,
                   default=entry.get('default', not explicit and not paused),
                   inputs=[item['path'] for item in entry['owned_inputs']])
        if domain == 'system':
            row['launch_profile'] = entry['launch_profile']
            if 'declaration' in entry:
                row['requirements'] = fingerprint(entry['declaration'])
        else:
            row['requirements'] = fingerprint(entry['conditions'])
            row['groups'] = entry.get('selection_groups', [])
        rows.append(row)
    return rows, {path for row in rows for path in row['inputs']}


def stages(data):
    categories = {'workspace nextest and doctests': 'aggregate',
                  'joint tests and binaries preparation': 'preparation',
                  'main binary build information': 'diagnostic',
                  'SQL error manifest freshness': 'diagnostic',
                  'functional default scenario selection': 'selection'}
    rows = []
    for stage in data['stages']:
        name, mode = stage['name'], native_stage_mode(stage)
        category = 'model' if mode != 'default' else categories.get(name, 'engineering')
        rows.append(dict(unit=str(UnitKey('stage', name, mode)), category=category,
                         default=category in ('engineering', 'selection'), explicit=category == 'model'))
    return rows


def test_sources(binding, entry, repo):
    """Use the linked integration test's own rustc dep-info, not its library dependencies."""
    if binding['kind'] != 'test' or not entry or not binding.get('binary-path'):
        return []
    dep = Path(binding['binary-path']).with_suffix('.d')
    try:
        lines = dep.read_text().splitlines()
    except (OSError, UnicodeError):
        return []
    if not lines or not lines[0].startswith(str(dep) + ': ') or any(
            line.startswith('# env-dep:') for line in lines):
        return []
    # Unsupported make escaping and generated sources are evidence gaps.
    files = []
    for token in lines[0][len(str(dep)) + 2:].split():
        path = Path(repo) / token
        if not path.is_relative_to(repo) or '..' in path.parts or chr(92) in token:
            return []
        files.append(str(path.relative_to(repo)))
    return sorted(set(files)) if entry in files else []


def rust(data, inputs, metadata):
    bindings = json.loads((inputs / 'test-artifacts.json').read_text())['binaries']
    prepared = json.loads((inputs / 'prepared.json').read_text())
    build = {k: prepared[k] for k in ('profile', 'cargo_profile', 'platform', 'host', 'config_sha256')}
    for key in ('build_environment', 'rustc_version', 'cargo_version', 'nextest_version'):
        build[key] = fingerprint(prepared[key])
    packages = {p['id']: p for p in metadata['packages']}
    rows, programs, paths = [], {}, set()
    for binary, suite in data['rust-suites'].items():
        binding = bindings[binary]
        pkg = packages[binding['package-id']]
        decl = _declaration(pkg)
        files = decl.get('runtime-inputs')
        env = decl.get('env-inputs')
        known = files is not None and env is not None
        concrete = [p for p in files or [] if not any(c in p for c in '*?[')]
        paths.update(concrete)
        target = next((t for t in pkg['targets'] if t['name'] == binding['binary-name']
                       and binding['kind'] in t['kind']), None)
        definition = None
        if target:
            src = Path(target['src_path'])
            if src.is_relative_to(prepared['cwd']):
                definition = str(src.relative_to(prepared['cwd']))
                paths.add(definition)
        definitions = test_sources(binding, definition, prepared.get('cwd'))
        paths.update(definitions)
        programs[binary] = dict(package=pkg['name'], entry=definition, definitions=definitions,
                                definition_known=bool(definitions), inputs=concrete,
                                input_state=('undeclared' if not known else
                                             'unresolved' if env or files != concrete else
                                             'files' if files else 'empty'))
        for name, case in suite['testcases'].items():
            rows.append(dict(unit=str(UnitKey('rust-test', binary + '::' + name)),
                             program=binary, ignored=case['ignored'],
                             default=not case['ignored'] and case['filter-match']['status'] == 'matches'))
    rows.append(dict(unit='rust-doctest:workspace', default=True))
    return rows, paths, dict(build=build, programs=programs)


class Inventory:
    def __init__(self, repo, output):
        self.repo, self.output = repo, output
        self.inputs = self.metadata = None

    def read(self, domain, reader, *args):
        try:
            data = reader(*args)
        except Exception:
            self.save(domain, None)
            raise
        self.save(domain, data)
        return data

    def save(self, domain, data):
        if not self.output:
            return
        # This is a one-way observer. Neither projection nor persistence owns
        # the original declaration check's exception or exit code.
        try:
            value = dict(schema=1, domain=domain, status='failed' if data is None else 'listed')
            if data is not None:
                self.project(domain, data, value)
            write_record(self.output / (domain + '.json'), value)
        except Exception as error:
            print(f'Inventory unavailable for {domain} ({type(error).__name__})', file=sys.stderr)

    def project(self, domain, data, value):
        if domain == 'preparation':
            self.inputs = data
            receipt = json.loads((data / 'preparation.json').read_text())
            self.source = receipt['source_start']['source']
            value.update(preparation_id=receipt['preparation_id'], commit=self.source['commit'],
                         dirty=self.source['dirty'])
            return
        if domain == 'stages':
            value.update(members=stages(data))
            return
        if domain == 'rust':
            rows, paths, details = rust(data, self.inputs, self.metadata)
            value.update(details)
        else:
            rows, paths = functional(domain, data)
        value.update(members=rows, files=versions(self.repo, paths, self.source))
