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


"""The receiving workstation's monotonic clock is the only end-to-end clock."""
from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import sys
import time
import uuid


def utc():
    return datetime.now(timezone.utc).isoformat()


class Timeline:
    def __init__(self, directory, requested_ns=None, requested_utc=None):
        self.observer = uuid.uuid4().hex
        self.directory = Path(directory).resolve() / self.observer
        self.directory.mkdir(mode=0o700, parents=True)
        self.marks = {}
        self.allocation_observation = 'original_controller'
        self.mark('T0', requested_ns, requested_utc)
        print('Development evidence ' + str(self.directory), file=sys.stderr, flush=True)

    def mark(self, name, ns=None, wall=None):
        if name in self.marks:
            return
        value = {'event': name, 'observer': self.observer, 'monotonic_ns': ns if ns is not None else time.monotonic_ns(),
                 'utc': wall or utc()}
        self.marks[name] = value
        self.append('timeline', value)

    def append(self, filename, value):
        with (self.directory / (filename + '.jsonl')).open('a') as log:
            log.write(json.dumps(value, sort_keys=True) + '\n')

    def report(self, live):
        def delta(start, end):
            if start == 'Tapi' and self.allocation_observation == 'concurrent_submission':
                return 'NOT_MEASURED'
            if not live or start not in self.marks or end not in self.marks:
                return 'NOT_MEASURED'
            return (self.marks[end]['monotonic_ns'] - self.marks[start]['monotonic_ns']) / 1_000_000_000
        return {'observer': self.observer, 'live': live, 'marks': self.marks, 'allocation_observation': self.allocation_observation,
                'allocation_to_q3_seconds': delta('Tapi', 'Tq'), 'request_to_q3_seconds': delta('T0', 'Tq'),
                'allocation_to_remote_seconds': delta('Tapi', 'Tremote'), 'request_to_end_seconds': delta('T0', 'Tend'),
                'source_transfer_seconds': delta('transfer_start', 'transfer_end'),
                'phases_seconds': {'source_preparation': delta('T0', 'bundle_prepared'),
                                   'ecs_running': delta('Tapi', 'running'),
                                   'source_import': delta('guest_start', 'Tsha'),
                                   'fixture': delta('fixture_start', 'Tfixture'),
                                   'cargo': delta('cargo_start', 'Tbin'),
                                   'sql_through_q3': delta('sql_start', 'Tq'),
                                   'remaining_sql': delta('Tq', 'sql_exit'),
                                   'sql_exit_to_cleanup': delta('sql_exit', 'Tend')}}


def check_identity(event, request):
    if not isinstance(event, dict) or any(event.get(key) != request[key] for key in ('task', 'attempt', 'round', 'sha')):
        raise ValueError('guest event belongs to a different request')


def first_query(event):
    return (event.get('suite') == 'iceberg-rest-object-store' and event.get('case') == 'object_store_read_write_delete'
            and type(event.get('step')) is int and event['step'] == 3
            and isinstance(event.get('query_id'), str) and bool(event['query_id'].strip())
            and type(event.get('row_count')) is int and event['row_count'] == 3
            and event.get('columns') == ['id', 'value'] and event.get('column_types') == ['integer', 'varchar']
            and event.get('rows') == [['1', 'alpha'], ['2', 'beta'], ['3', 'gamma']])


def receive(timeline, event, received, request, live):
    check_identity(event, request)
    kind = event['kind']
    timeline.append('guest', {'event': event, 'received_ns': received, 'received_utc': utc(), 'live': live})
    if kind == 'verified_step':
        if request['test'] != 'oss-smoke' or not first_query(event):
            raise ValueError('step notification differs from the selected OSS case and its fully typed three rows')
        if live:
            timeline.mark('Tq', received)
            print(json.dumps({'first_oss_query': event, 'timing': timeline.report(True)}, sort_keys=True),
                  file=sys.stderr, flush=True)
    elif live and kind in ('guest_start', 'fixture_start', 'cargo_start', 'sql_start', 'sql_exit'):
        timeline.mark(kind, received)
    elif live and kind in ('source_ready', 'fixture_ready', 'binary_ready', 'end'):
        timeline.mark({'source_ready': 'Tsha', 'fixture_ready': 'Tfixture', 'binary_ready': 'Tbin', 'end': 'Tend'}[kind],
                      received)
