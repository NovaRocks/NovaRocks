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

"""The public input and evidence shared by the ECS controller and its pinned worker."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re


PUBLIC = frozenset({'request.json', 'end.json', 'native.json', 'cleanup.json'})
MODES = ('probe', 'rehearsal', 'full', 'retest')


def digest(value):
    raw = json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()
    return hashlib.sha256(raw).hexdigest()


def validate_input(value):
    if (not isinstance(value, dict) or set(value) != {'schema', 'mode', 'config', 'identity', 'scope', 'output'}
            or type(value['schema']) is not int or value['schema'] != 1 or value['mode'] not in MODES
            or value['config'] != 'object-store.json' or value['output'] != 'regression'
            or value['identity'] not in ('instance-role', 'task-identities')
            or not isinstance(value['scope'], str) or not re.fullmatch('[a-z0-9][a-z0-9_-]*', value['scope'])):
        raise ValueError('invalid public regression description or task-local reference')
    return value


def load_input(path):
    def unique(items):
        values = dict(items)
        if len(values) != len(items):
            raise ValueError('duplicate regression input field')
        return values
    return validate_input(json.loads(Path(path).read_bytes(), object_pairs_hook=unique))


def check_request(request):
    value = validate_input(request['run_input'])
    if (digest(value) != request['input_sha256'] or request['test'] != 'regression'
            or request.get('checkout_layout') != 'fixed' or request['qualify'] or request['rust_filter'] is not None
            or not re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9_.-]*', request['request_id'])):
        raise ValueError('regression request identity differs from the original action')
    return value


def native_receipt(value):
    if (not isinstance(value, dict) or set(value) != {'run_id', 'directory', 'exit_code'}
            or not isinstance(value['run_id'], str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*', value['run_id'])
            or value['directory'] != 'regression/' + value['run_id'] or type(value['exit_code']) is not int):
        raise ValueError('invalid native regression receipt')
    return value


def cleanup_receipt(value, run_id):
    if (not isinstance(value, dict) or set(value) != {'run_id', 'writers_exited', 'cleanup'}
            or value['run_id'] != run_id or type(value['writers_exited']) is not bool
            or value['cleanup'] not in ('passed', 'failed', 'unknown')):
        raise ValueError('invalid independent cleanup receipt')
    return value


def read_receipts(directory):
    def read(name):
        path = directory / name
        if path.resolve(strict=True) != path:
            raise ValueError('redirected regression receipt')
        return json.loads(path.read_bytes())
    native = native_receipt(read('native.json'))
    location = directory / native['directory']
    if location.resolve(strict=True) != location or not location.is_dir():
        raise ValueError('native regression directory is missing or redirected')
    return native, cleanup_receipt(read('cleanup.json'), native['run_id'])


def check_end(request, end):
    check_request(request)
    fields = {'task', 'attempt', 'round', 'sha', 'kind', 'exit_code', 'sql', 'cleanup', 'writers_exited',
              'sdk_probe', 'test', 'request_id', 'input_sha256', 'script_exit', 'native', 'cleanup_sha256'}
    if set(end) != fields or end['sdk_probe'] != 'not_run':
        raise ValueError('unexpected public regression terminal fields')
    if (end.get('input_sha256') != request['input_sha256'] or end.get('request_id') != request['request_id']
            or end['sql'] != 'not_run' or end.get('test') != 'regression'):
        raise ValueError('terminal regression evidence refers to a different original request')
    native = end.get('native')
    if native is None:
        if end['exit_code'] == 0 or end['cleanup'] == 'passed' or end['writers_exited']:
            raise ValueError('missing regression evidence cannot establish success or cleanup')
        return False
    native_receipt(native)
    # The script can fail during cleanup after a successful native run.
    if type(end['script_exit']) is not int or end['script_exit'] != end['exit_code']:
        raise ValueError('regression script exit differs from the observed worker result')
    if not isinstance(end['cleanup_sha256'], str) or not re.fullmatch('[0-9a-f]{64}', end['cleanup_sha256']):
        raise ValueError('regression cleanup digest missing')
    return native['exit_code'] == 0


def check_archive(archive, names, request, end):
    check_end(request, end)
    expected = PUBLIC if end.get('native') else {'request.json', 'end.json'}
    if names != expected:
        raise ValueError('regression archive contains unapproved or missing files')
    if end.get('native'):
        native = native_receipt(json.load(archive.extractfile('native.json')))
        cleanup = cleanup_receipt(json.load(archive.extractfile('cleanup.json')), native['run_id'])
        if (native != end['native'] or digest(cleanup) != end['cleanup_sha256']
                or any(cleanup[k] != end[k] for k in ('writers_exited', 'cleanup'))):
            raise ValueError('archived native and cleanup evidence differs from the observed terminal')
