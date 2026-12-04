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
"""Persist the worktree's preparations and a verification root's runs."""
import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'lib'))
from identity_snapshot import atomic_json, source_snapshot

from .record import write_record


def timestamp():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def exclusive(parent, label='attempt'):
    parent = Path(parent).expanduser().resolve()
    parent.mkdir(parents=True, exist_ok=True)
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    path = parent / (stamp + '-' + label + '-' + secrets.token_hex(5))
    path.mkdir(mode=0o700)
    return path


def default_root(repo):
    state = Path(os.environ.get('XDG_STATE_HOME') or Path.home() / '.local/state')
    repo = Path(repo).resolve()
    return state / 'novarocks/verification' / (repo.name.lower() + '-' +
                                               hashlib.sha256(str(repo).encode()).hexdigest()[:12])


def create_run(repo, root):
    root = Path(root).expanduser().resolve()
    directory = exclusive(Path(root) / 'runs', 'run')
    write_record(directory / 'run.json', {
        'schema': 1, 'run_id': directory.name, 'repo': str(Path(repo).resolve()),
        'created_at': timestamp(),
    })
    pointer = {'schema': 1, 'run_id': directory.name}
    atomic_json(default_root(repo) / 'latest-run.json', dict(pointer, root=str(root)))
    atomic_json(root / 'current-run.json', pointer)
    return directory


def open_run(repo, root, run_id=None, *, current=False):
    root = Path(root).expanduser().resolve()
    if run_id is None or current:
        pointer = json.loads((root / 'current-run.json').read_text())
        if pointer.get('schema') != 1:
            raise ValueError('unsupported current run pointer')
        if run_id is not None and run_id != pointer['run_id']:
            raise ValueError('run is no longer current: ' + run_id)
        run_id = pointer['run_id']
    if current:
        latest = json.loads((default_root(repo) / 'latest-run.json').read_text())
        if latest != {'schema': 1, 'run_id': run_id, 'root': str(root)}:
            raise ValueError('run is no longer current for this worktree: ' + str(run_id))
    if not isinstance(run_id, str) or not re.fullmatch(r'[A-Za-z0-9_-]+', run_id):
        raise ValueError('invalid run ID')
    directory = root / 'runs' / run_id
    record = json.loads((directory / 'run.json').read_text())
    if (directory.resolve() != directory or record.get('schema') != 1
            or record.get('run_id') != run_id or record.get('repo') != str(Path(repo).resolve())):
        raise ValueError('run record belongs to a different run or worktree')
    return directory, record


def begin_preparation(repo, inputs, source=None):
    repo = Path(repo).resolve()
    inputs = Path(inputs).resolve()
    if source is None:
        source = source_snapshot(repo)
    canonical = inputs.name == 'inputs' and inputs.parent.parent.name == 'preparations'
    preparation_id = inputs.parent.name if canonical else secrets.token_hex(16)
    verification_root = inputs.parent.parent.parent if canonical else inputs.parent
    registration = {
        'schema': 1, 'preparation_id': preparation_id,
        'root': str(verification_root), 'repo': str(repo),
        'target': str((repo / 'target').resolve()), 'inputs': str(inputs),
        'source_start': source, 'started_at': timestamp(),
    }
    atomic_json(default_root(repo) / 'latest-preparation.json', registration)
    return registration


def finish_preparation(inputs, registration, exit_code):
    write_record(Path(inputs) / 'preparation.json', dict(
        registration, exit_code=exit_code, finished_at=timestamp()))


def verified_preparation(repo, inputs):
    repo = Path(repo).resolve()
    inputs = Path(inputs).resolve()
    pointer_path = default_root(repo) / 'latest-preparation.json'
    try:
        latest = json.loads(pointer_path.read_text())
        if (latest.get('schema') != 1 or latest.get('inputs') != str(inputs)
                or latest.get('repo') != str(repo)
                or latest.get('target') != str((repo / 'target').resolve())):
            raise ValueError('preparation is no longer current for this worktree: ' + str(inputs))
        result = json.loads((inputs / 'preparation.json').read_text())
    except FileNotFoundError as error:
        raise ValueError('preparation has no completed result: ' + str(inputs)) from error
    if any(result.get(key) != value for key, value in latest.items()) or result.get('exit_code') != 0:
        raise ValueError('latest preparation did not succeed: ' + str(inputs))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('invalidate', 'report'))
    parser.add_argument('--repo', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--build-info', action='store_true')
    options = parser.parse_args()
    if options.action == 'invalidate':
        # A program-only build has no reusable test preparation.
        begin_preparation(options.repo, options.output)
    else:
        value = verified_preparation(options.repo, options.output)
        if options.build_info:
            value['build_info'] = str(options.output / 'build-info')
        print(json.dumps(value))


if __name__ == '__main__':
    main()
