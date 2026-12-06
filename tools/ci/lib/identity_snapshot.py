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
"""Observe source state without changing the worktree index."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess
import uuid


def digest(path):
    value = hashlib.sha256()
    with Path(path).open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            value.update(block)
    return value.hexdigest()


def role_template_digest(directory):
    """Hash the same relative tree accepted by the native role-template loader."""
    root = Path(directory)
    if not stat.S_ISDIR(root.lstat().st_mode):
        raise ValueError('role template is not a directory: ' + str(root))
    entries, pending = [], [root]
    while pending:
        for child in pending.pop().iterdir():
            name = child.relative_to(root).as_posix().encode('utf-8')
            mode = child.lstat().st_mode
            if stat.S_ISDIR(mode):
                kind = b'd'
                pending.append(child)
            elif stat.S_ISREG(mode):
                kind = b'f'
            else:
                raise ValueError('unsupported role-template entry: ' + str(child))
            entries.append((name, kind, child))
    value = hashlib.sha256(b'novarocks-role-template-v1\0')
    for name, kind, child in sorted(entries):
        value.update(kind)
        value.update(len(name).to_bytes(8, 'big'))
        value.update(name)
        if kind == b'f':
            value.update(bytes.fromhex(digest(child)))
    return value.hexdigest()


def atomic_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + '.tmp-' + uuid.uuid4().hex)
    try:
        with temporary.open('x', encoding='utf-8') as stream:
            os.chmod(temporary, 0o600)
            json.dump(value, stream, sort_keys=True, indent=2)
            stream.write('\n')
            stream.flush()
            os.fsync(stream.fileno())
        temporary.replace(path)
        directory = os.open(str(path.parent), os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if temporary.exists():
            temporary.unlink()


def source_snapshot(repo):
    def git(*argv):
        return subprocess.check_output(
            ['git', *argv], cwd=repo, env=dict(os.environ, GIT_OPTIONAL_LOCKS='0'),
        ).decode('utf-8', errors='surrogateescape')

    commit = git('rev-parse', 'HEAD').strip()
    porcelain = git('-c', 'core.quotePath=true', 'status', '--porcelain=v1',
                    '--untracked-files=all', '--ignore-submodules=none')
    return {'schema': 2, 'source': {'commit': commit, 'dirty': bool(porcelain),
                                   'porcelain': porcelain}}


def env_inputs(declarations, environment):
    result = {}
    for item in declarations:
        name, kind = item['name'], item['kind']
        if kind not in ('value', 'file-content'):
            raise ValueError('unknown environment input kind: ' + kind)
        if name not in environment:
            result[name] = 'unset'
        elif kind == 'value':
            result[name] = hashlib.sha256(environment[name].encode()).hexdigest()
        else:
            result[name] = digest(environment[name])
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['source'])
    parser.add_argument('--repo', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    options = parser.parse_args()
    atomic_json(options.output, source_snapshot(options.repo))


if __name__ == '__main__':
    main()
