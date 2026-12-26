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

"""Control or observe an original development round independently of an SSH connection."""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import ctypes
from datetime import datetime, timezone
import fcntl
import gzip
import json
import os
from pathlib import Path
import selectors
import shutil
import signal
import subprocess
import sys
import tarfile
import time
import traceback

# Direct execution uses the root-installed preparation, even when the task changes checkout.
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from aliyun_ci.instance.dev_privileged import unit_name
from aliyun_ci.instance.dev_workload import Workload, read_json, write_json
from aliyun_ci.instance.dev_build import workspace
from aliyun_ci import dev_regression as regression


FIELDS = ('task', 'attempt', 'round', 'sha')
ARCHIVE_FILES = ('request.json', 'source-verified.json', 'platform.json', 'fixture.json', 'sdk-probe.json', 'image-reuse.json',
                 'artifacts.json', 'server-build-info.json', 'runner-build-info.json', 'workload.log',
                 'events.jsonl', 'verified-steps.jsonl', 'results.jsonl', 'end.json')


def identity(request):
    return {key: request[key] for key in FIELDS}


def packet(request, kind, **details):
    return {**details, **identity(request), 'kind': kind}


def send(value):
    print(json.dumps(value, sort_keys=True), flush=True)


@contextmanager
def lock(path, *, nonblocking=False):
    with path.open('ab') as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | (fcntl.LOCK_NB if nonblocking else 0))
        yield


def unit_state(request):
    result = subprocess.run(['systemctl', 'show', '--property=LoadState,ActiveState,SubState,MainPID', unit_name(request)],
                            text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    return dict(line.split('=', 1) for line in result.stdout.splitlines() if '=' in line)


def status(directory, request):
    properties = unit_state(request)
    facts = identity(request)
    # A detached observer may have missed source_ready. Regression archives stay restricted.
    receipt = directory / 'source-verified.json'
    if request.get('checkout_layout') == 'fixed' and receipt.is_file() and not receipt.is_symlink():
        try:
            source = read_json(receipt)
            if (source['sha'] == request['sha'] and source['tree'] == request['tree']
                    and type(source['members_verified']) is int and source['members_verified'] > 0):
                facts['verified_source'] = {k: source[k] for k in ('sha', 'tree', 'members_verified')}
        except (OSError, ValueError, KeyError, TypeError):
            # An unusable receipt cannot attest to an import or hide the native exit.
            pass
    active, sub = properties.get('ActiveState'), properties.get('SubState')
    if active in ('activating', 'deactivating') or active == 'active' and sub != 'exited':
        state = 'running'
    elif (directory / 'end.json').is_file() and (sub == 'exited' or active in ('failed', 'inactive')):
        end = read_json(directory / 'end.json')
        return {**facts, 'state': 'terminal', 'end': end, 'unit': properties}
    elif properties.get('LoadState') == 'not-found' and not (directory / 'start.json').exists():
        state = 'cancelled_before_start' if (directory / 'cancelled.json').exists() else 'not_started'
    else:
        state = 'unknown'
    return {**facts, 'state': state, 'unit': properties}


def privileged(directory, name):
    helper = Path(__file__).resolve().with_name('dev_privileged.py')
    subprocess.run(['sudo', '-n', '/usr/bin/python3', '-I', helper, name, '--round-dir', directory], check=True)


def start(directory, request):
    with lock(directory / '.start.lock'):
        if (directory / 'cancelled.json').exists():
            raise RuntimeError('original request was cancelled before launch')
        if (directory / 'start.json').exists():
            result = status(directory, request)
            if result['state'] == 'unknown':
                raise RuntimeError('original systemd launch has an unknown disposition')
            return result
        write_json(directory / 'start.json', {**identity(request), 'unit': unit_name(request)})
        privileged(directory, 'start')
    return status(directory, request)


def cancel(directory, request):
    with lock(directory / '.start.lock'):
        original = status(directory, request)
        if original['state'] == 'not_started' and request['test'] == 'regression':
            # The controller may have recorded dispatch before systemd-run arrived.
            write_json(directory / 'cancelled.json', identity(request))
            return status(directory, request)
        if original['state'] != 'running':
            return original
        privileged(directory, 'cancel')
    for _ in range(160):
        result = status(directory, request)
        if result['state'] != 'running':
            return result
        time.sleep(.25)
    return status(directory, request)


def work(directory, request):
    managed = request['test'] == 'regression'
    if managed:
        regression.check_request(request)

    def event(kind, **details):
        with (directory / 'events.jsonl').open('a') as out:
            row = packet(request, kind, **details, guest_monotonic_ns=time.monotonic_ns(),
                         guest_utc=datetime.now(timezone.utc).isoformat())
            out.write(json.dumps(row, sort_keys=True) + '\n')

    def stopped(signum, _frame):
        # systemd delivers TERM to the entire cgroup. Let the worker wait for
        # the script's real exit and independent cleanup report.
        if managed and not workload.writers_exited:
            return
        raise InterruptedError(f'round received signal {signum}')

    workload = Workload(request, directory, event)
    signal.signal(signal.SIGTERM, stopped)
    signal.signal(signal.SIGINT, stopped)
    with lock(directory.parent.parent / '.worker.lock', nonblocking=True):
        if (directory / 'end.json').exists():
            raise RuntimeError('round has already exited')
        code = 1
        with (directory / 'workload.log').open('xb') as logs:
            workload.log = logs
            try:
                with workspace(Path.home()):
                    event('guest_start')
                    code = workload.execute() or 0
            except InterruptedError:
                workload.cleanup = 'unknown'
                workload.writers_exited = False
                logs.write(traceback.format_exc().encode())
                code = 130
            except Exception:
                logs.write(traceback.format_exc().encode())
        end = packet(request, 'end', exit_code=code, sql=workload.sql, cleanup=workload.cleanup,
                     writers_exited=workload.writers_exited, sdk_probe=workload.sdk_probe)
        if managed:
            end.update(test='regression', request_id=request['request_id'], input_sha256=request['input_sha256'],
                       script_exit=getattr(workload, 'script_exit', None), native=getattr(workload, 'native', None),
                       cleanup_sha256=getattr(workload, 'cleanup_digest', None))
            if not end['native']:
                end.update(writers_exited=False, cleanup='unknown')
        write_json(directory / 'end.json', end)
    return code


def read_lines(path, offset):
    """Advance only past complete original JSONL records, including across partial writes."""
    if not path.exists():
        return [], offset
    with path.open('rb') as source:
        source.seek(offset)
        records = []
        for line in source:
            if not line.endswith(b'\n'):
                break
            records.append(json.loads(line))
            offset += len(line)
    return records, offset


def observe(directory, request):
    libc = ctypes.CDLL(None, use_errno=True)
    fd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
    if fd < 0:
        raise OSError(ctypes.get_errno(), 'inotify_init1')
    try:
        # IN_MODIFY, IN_CLOSE_WRITE, IN_MOVED_TO and IN_CREATE on this round only.
        if libc.inotify_add_watch(fd, os.fsencode(directory), 0x002 | 0x008 | 0x080 | 0x100) < 0:
            raise OSError(ctypes.get_errno(), 'inotify_add_watch')
        with selectors.DefaultSelector() as selector:
            selector.register(fd, selectors.EVENT_READ)
            offsets = {'events.jsonl': 0, 'verified-steps.jsonl': 0}
            send(packet(request, 'ready'))
            while True:
                if (directory / 'cancelled.json').exists():
                    raise RuntimeError('original request was cancelled before launch')
                finished = (directory / 'end.json').is_file()
                for filename in offsets:
                    rows, offsets[filename] = read_lines(directory / filename, offsets[filename])
                    for row in rows:
                        if filename == 'verified-steps.jsonl':
                            if row.get('kind') != 'verified_step':
                                raise ValueError('unexpected SQL step record')
                            row = {**row, **identity(request)}
                        send(row)
                if finished:
                    send(read_json(directory / 'end.json'))
                    return
                if selector.select(timeout=3):
                    os.read(fd, 65536)
                elif (directory / 'start.json').exists() and status(directory, request)['state'] == 'unknown':
                    raise RuntimeError('original worker exited without an observable terminal decision')
    finally:
        os.close(fd)


def collect(directory, request):
    if status(directory, request)['state'] != 'terminal':
        raise ValueError('an evidence archive requires the original worker to have exited')
    archive = directory / 'evidence.tar.gz'
    with lock(directory / '.archive.lock'):
        if not archive.exists():
            temporary = directory / '.evidence.tar.gz.tmp'
            # All archives use stable headers, exact original contents and relative names.
            managed = request.get('test') == 'regression'
            if managed:
                end = read_json(directory / 'end.json')
                regression.check_end(request, end)
                allowed = regression.PUBLIC if end.get('native') else {'request.json', 'end.json'}
                files = [directory / name for name in sorted(allowed)]
            else:
                files = [directory / name for name in ARCHIVE_FILES]
            failures = directory / 'failures'
            if not managed and failures.is_dir() and not failures.is_symlink():
                files.extend(sorted(failures.rglob('*')))
            with temporary.open('wb') as raw, gzip.GzipFile(fileobj=raw, filename='', mode='wb', mtime=0) as gz:
                with tarfile.open(fileobj=gz, mode='w|') as out:
                    for path in files:
                        if not path.is_file() or path.resolve() != path:
                            continue
                        with path.open('rb') as data:
                            header = tarfile.TarInfo(str(path.relative_to(directory)))
                            header.size, header.mode = os.fstat(data.fileno()).st_size, 0o600
                            out.addfile(header, data)
            os.replace(temporary, archive)
    with archive.open('rb') as data:
        shutil.copyfileobj(data, sys.stdout.buffer)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('operation', choices=('start', 'work', 'status', 'observe', 'cancel', 'collect'))
    parser.add_argument('--round-dir', type=Path, required=True)
    args = parser.parse_args()
    directory = args.round_dir.resolve(strict=True)
    request = read_json(directory / 'request.json')
    if os.geteuid() == 0 or str(directory) != request['round_dir']:
        raise ValueError('guest operations must run as the development account in the original round directory')
    os.umask(0o077)
    if args.operation == 'work':
        return work(directory, request)
    if args.operation == 'observe':
        observe(directory, request)
    elif args.operation == 'collect':
        collect(directory, request)
    else:
        send({'start': start, 'status': status, 'cancel': cancel}[args.operation](directory, request))
    return 0


if __name__ == '__main__':
    sys.exit(main())
