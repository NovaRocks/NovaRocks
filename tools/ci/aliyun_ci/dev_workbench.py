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

"""Alibaba Cloud Workbench's official SSH sessions, file transfer and live observer."""
from __future__ import annotations

from contextlib import contextmanager
import errno
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import pty
import re
import secrets
import selectors
import shlex
import shutil
import struct
import subprocess
import tempfile
import termios
import threading
import time


def cli_path(settings):
    binary = os.path.expanduser(settings.get('workbench_binary', 'workbench'))
    path = shutil.which(binary)
    if not path:
        raise ValueError('official workbench CLI executable is unavailable')
    return path


def marker():
    return 'NOVAROCKS_' + secrets.token_hex(18)


def emit_marker(value):
    # The interactive shell may echo the input. The completed marker is absent
    # from the command, including when a terminal wraps or redraws that command.
    return "printf '\\n%s%s\\n' " + value[:16] + ' ' + value[16:]


class Terminal:
    def __init__(self, service):
        self.service, self.session_id = service, None
        master, slave = pty.openpty()
        self.master, self.pending = master, b''
        try:
            fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack('HHHH', 32, 240, 0, 0))
            self.process = subprocess.Popen(service.command('connect', '--new'), stdin=slave, stdout=slave,
                                            stderr=slave, start_new_session=True)
        except BaseException:
            os.close(master)
            raise
        finally:
            os.close(slave)
        self.selector = selectors.DefaultSelector()
        self.selector.register(master, selectors.EVENT_READ)

    def send(self, command):
        data = memoryview((command + '\n').encode())
        while data:
            data = data[os.write(self.master, data):]

    def lines(self, tick=None):
        while True:
            while b'\n' in self.pending:
                row, self.pending = self.pending.split(b'\n', 1)
                yield row.rstrip(b'\r'), time.monotonic_ns()
            if tick:
                tick()
            if not self.selector.select(timeout=min(1, self.service.timeout())):
                continue
            try:
                chunk = os.read(self.master, 65536)
            except OSError as error:
                if error.errno != errno.EIO:
                    raise
                chunk = b''
            if not chunk:
                raise ConnectionError('official Workbench terminal closed before its verified boundary')
            self.pending += chunk

    def identify(self):
        nonce = marker()
        self.send(emit_marker(nonce))
        # The new session's own banner precedes the shell challenge. Do not
        # infer the session from whichever entry in a shared daemon is newest.
        for line, _ in self.lines():
            match = re.search(rb'\b(s-[A-Za-z0-9-]+)\s+\(SSH\)', line)
            if match:
                value = match[1].decode()
                if self.session_id and self.session_id != value:
                    raise ValueError('Workbench reported conflicting session identities')
                self.session_id = value
            if line == nonce.encode():
                if not self.session_id:
                    raise ValueError('Workbench did not identify its new SSH session')
                self.service.check_session(self.session_id)
                return self.session_id

    def discard_output(self, stop):
        # The control terminal reserves a fresh login. Noninteractive exec
        # and file commands use its handle and have their own output channels.
        while not stop.is_set():
            if self.selector.select(timeout=.25):
                try:
                    if not os.read(self.master, 65536):
                        return
                except OSError:
                    return

    def release(self):
        self.selector.close()
        os.close(self.master)
        if self.process.poll() is None:
            self.process.terminate()
        try:
            self.process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()


class WorkbenchSSH:
    def __init__(self, settings, region, instance_id, user, home, addresses, timeout):
        self.region, self.instance_id, self.user, self.home = region, instance_id, user, home
        self.profile, self.addresses, self.timeout = settings['workbench_profile'], addresses, timeout
        self.cli = [cli_path(settings), '-P', self.profile, '-r', region]
        self.control_id = self.control_terminal = self.drainer = None
        self.stop_drain = threading.Event()
        self.pending_start = None

    def command(self, operation, *arguments, session=None):
        if operation != 'connect' and not session:
            raise ValueError('Workbench commands and transfers require the original dedicated session')
        target = ['--instance-id', self.instance_id, '--product', 'ecs', '--user-name', self.user, '--auth-type', 'none']
        if session:
            target.extend(['--session-id', session])
        output = [] if operation == 'connect' else ['-o', 'json']
        return [*self.cli, *output, operation, *arguments, *target]

    def sessions(self, timeout=None):
        result = subprocess.run([*self.cli, '-o', 'json', 'session', 'list'], capture_output=True,
                                check=True, timeout=self.timeout() if timeout is None else timeout)
        rows = json.loads(result.stdout)
        # The CLI prints JSON null when the last session has closed.
        if rows is None:
            return []
        if not isinstance(rows, list):
            raise ValueError('invalid Workbench session inventory')
        return rows

    def check_session(self, sid):
        rows = [r for r in self.sessions() if r.get('session_id') == sid]
        if len(rows) != 1:
            raise ValueError('Workbench session identity was not found exactly once')
        row = rows[0]
        expected = self.instance_id, self.region, self.profile, 'SSH', 'OPEN'
        actual = tuple(row.get(key) for key in ('instance_id', 'region', 'profile', 'protocol', 'state'))
        if actual != expected or (row.get('private_ip') and row['private_ip'] not in self.addresses):
            raise ValueError('Workbench session differs from the original ECS, private address or profile')

    def close_session(self, sid):
        # Close only a handle issued by our own --new connection. The daemon is shared.
        subprocess.run([*self.cli, '-o', 'json', 'session', 'close', sid], capture_output=True, timeout=15)
        rows = [r for r in self.sessions(timeout=15) if r.get('session_id') == sid and r.get('state') != 'CLOSED']
        if rows:
            raise ConnectionError('could not confirm closure of the original Workbench session')

    def open(self):
        # v1.0.6 may select an existing root session even when --user-name
        # names another account. Only our own --new handle may receive work.
        self.control_terminal = Terminal(self)
        try:
            self.control_id = self.control_terminal.identify()
            self.stop_drain.clear()
            self.drainer = threading.Thread(target=self.control_terminal.discard_output, args=(self.stop_drain,), daemon=True)
            self.drainer.start()
            self.run(['true'])
        except BaseException:
            self.close()
            raise

    def close(self):
        try:
            self.check_start(interrupt=True)
        finally:
            if self.control_terminal:
                self.stop_drain.set()
                if self.drainer:
                    self.drainer.join()
                session = self.control_terminal.session_id
                self.control_terminal.release()
                self.control_terminal = self.control_id = self.drainer = None
                if session:
                    self.close_session(session)

    def identity_guard(self):
        # Some CLI releases omit private_ip in session list. Also verify the
        # actual guest interface, original cloud-init identity and login account.
        address = shlex.quote(self.addresses[0])
        return (f'hostname -I | tr " " "\\n" | grep -Fxq -- {address} && '
                f'test "$(id -un)" = {shlex.quote(self.user)} && test "$HOME" = {shlex.quote(self.home)} && '
                f'test "$(cat /var/lib/cloud/data/instance-id)" = {shlex.quote(self.instance_id)}')

    def exec_request(self, args):
        begin, end = marker(), marker()
        # Use the CLI's documented structured exit and both remote output fences.
        # A timeout, a stale daemon result and truncated output are distinguishable.
        script = (f'{self.identity_guard()} || exit 82; printf "%s\\n" {begin}; '
                  f'( {shlex.join([str(v) for v in args])} ); code=$?; printf "\\n%s %s\\n" {end} "$code"; exit "$code"')
        seconds = math.ceil(self.timeout())
        call = self.command('exec', '--timeout', str(seconds), '--command', script, session=self.control_id)
        return call, (self.control_id, script, begin, end)

    def receipt(self, request, stdout, exit_code):
        session, script, begin, end = request
        try:
            reply = json.loads(stdout)
            code = reply['exit_code']
            if (reply['instance_id'], reply['session_id'], reply['command']) != (self.instance_id, session, script):
                raise ValueError('Workbench command receipt identity differs')
            if type(code) is not int or exit_code != code:
                raise ValueError('Workbench process and remote status disagree')
            output = reply['stdout'].removesuffix('\n')
            prefix, suffix = begin + '\n', '\n' + end + ' ' + str(code)
            if not output.startswith(prefix) or not output.endswith(suffix):
                raise ValueError('Workbench command lacks its complete verified output boundaries')
        except (ValueError, KeyError, TypeError, AttributeError) as error:
            raise ConnectionError('invalid Workbench exec receipt or remote account/instance identity') from error
        if code:
            raise subprocess.CalledProcessError(code, 'Workbench remote command')
        return output[len(prefix):-len(suffix)].encode()

    def run(self, args):
        call, request = self.exec_request(args)
        result = subprocess.run(call, stdin=subprocess.DEVNULL, capture_output=True, timeout=self.timeout())
        return self.receipt(request, result.stdout, result.returncode)

    def start(self, args):
        # The live reader must keep sampling while the official CLI awaits the
        # acceptance receipt. Its local waiter never owns the detached guest job.
        if self.pending_start:
            raise ValueError('Workbench already has an original start in flight')
        call, request = self.exec_request(args)
        output = tempfile.TemporaryFile()
        try:
            process = subprocess.Popen(call, stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.DEVNULL)
        except BaseException:
            output.close()
            raise
        self.pending_start = process, output, request

    def check_start(self, *, interrupt=False):
        if not self.pending_start:
            return
        process, output, request = self.pending_start
        if process.poll() is None and not interrupt:
            return
        try:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
            else:
                output.seek(0)
                self.receipt(request, output.read(), process.returncode)
        finally:
            output.close()
            self.pending_start = None

    def transfer(self, operation, first, second):
        # v1.0.6 transfer commands do not return the exec JSON envelope. Verify
        # the actual file separately at its destination, using the same session.
        call = self.command(operation, str(first), str(second), session=self.control_id)
        result = subprocess.run(call, stdin=subprocess.DEVNULL, capture_output=True, timeout=self.timeout())
        if result.returncode:
            raise subprocess.CalledProcessError(result.returncode, 'Workbench ' + operation)

    def upload(self, directory, name, path):
        path = path.resolve(strict=True)
        with path.open('rb') as source:
            digest = hashlib.file_digest(source, 'sha256').hexdigest()
        temporary = directory + '/.workbench-' + secrets.token_hex(16)
        destination = directory + '/' + name
        self.run(['sh', '-ec', 'umask 077; mkdir -p -- "$1"; mkdir -- "$2"', 'stage', directory, temporary])
        # The provider distinguishes a new destination file from a directory
        # by its filename extension, including for opaque archives.
        staged = temporary + '/payload.bin'
        try:
            self.transfer('upload', path, staged)
            self.run(['sh', '-ec', 'test "$(sha256sum "$1" | cut -d" " -f1)" = "$3"; '
                      'chmod 0600 "$1"; ln "$1" "$2" 2>/dev/null || test "$(sha256sum "$2" | cut -d" " -f1)" = "$3"',
                      'publish', staged, destination, digest])
        finally:
            self.run(['sh', '-ec', 'rm -f -- "$1"; rmdir -- "$2"', 'cleanup', staged, temporary])
        return digest

    def read_file(self, remote, directory):
        digest = self.run(['sha256sum', '--', remote]).decode().split()[0]
        with tempfile.TemporaryDirectory(dir=directory) as work:
            target = Path(work).resolve() / 'download.bin'
            self.transfer('download', remote, target)
            payload = target.read_bytes()
        if hashlib.sha256(payload).hexdigest() != digest:
            raise ValueError('Workbench download differs from its original SHA-256')
        return payload

    @contextmanager
    def observe(self, args, tick):
        term = Terminal(self)
        try:
            term.identify()
            begin, end = marker(), marker()
            command = shlex.join([str(v) for v in args])
            # Keep the terminal connected to the actual guest observer. No
            # saved file, polling API, PTY banner or echoed input is a live row.
            term.send('stty -echo; ' + self.identity_guard() + ' && { ' + emit_marker(begin) + '; '
                      + command + '; }; code=$?; printf "\\n%s%s %s\\n" ' + end[:16] + ' ' + end[16:] + ' "$code"')
            def events():
                live = False
                terminal = None
                for row, stamp in term.lines(tick):
                    if not live:
                        if row == begin.encode():
                            live = True
                        elif row.startswith(end.encode()):
                            raise ConnectionError('Workbench refused the original observation identity')
                        continue
                    if row.startswith(end.encode() + b' '):
                        if row != end.encode() + b' 0' or terminal is None:
                            raise ConnectionError('Workbench observation ended without the original terminal')
                        yield terminal
                        return
                    if not row:
                        continue
                    if terminal is not None:
                        raise ValueError('unexpected output after Workbench guest terminal')
                    value = json.loads(row)
                    if not isinstance(value, dict):
                        raise ValueError('Workbench guest did not emit a JSON event object')
                    if value.get('kind') == 'end':
                        terminal = value, stamp
                    else:
                        yield value, stamp
            yield events()
        finally:
            term.release()
            if term.session_id:
                self.close_session(term.session_id)
