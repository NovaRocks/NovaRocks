# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file for additional
# information. Licensed under the Apache License, Version 2.0.
"""Exercise the released Trino CLI as the foreground job of a real terminal."""
from contextlib import ExitStack
import errno
import fcntl
import os
from pathlib import Path
import pty
import re
import select
import signal
import struct
import termios
import time

import client_cancellation_handoff
import fixture_runtime as runtime


TERMINAL_CONTROL = re.compile(rb"\x1b(?:\[[0-?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\)|[ -/]*[0-~])|\x07")


class Terminal:
    def __init__(self, argv, directory, budget):
        self.argv, self.directory, self.budget = argv, directory, budget
        self.output = bytearray()
        self.input_events = []
        self.exit = None
        self.eof = False
        self.pid = self.fd = None
        self.files = ExitStack()
        self.record = {"argv": argv, "pid": None, "child_waited": False, "returncode": None}

    def save(self):
        runtime.atomic_json(self.directory / "exec.json", self.record)

    def __enter__(self):
        try:
            self.sent = self.files.enter_context((self.directory / "terminal-input.bin").open("xb", buffering=0))
            self.received = self.files.enter_context((self.directory / "terminal-output.bin").open("xb", buffering=0))
            self.save()
            environment = {**runtime.controlled_environment(), "TERM": "xterm"}
            self.pid, self.fd = pty.fork()
            if self.pid == 0:
                try:
                    os.execvpe(self.argv[0], self.argv, environment)
                except BaseException as error:
                    os.write(2, (str(error) + "\n").encode())
                finally:
                    os._exit(127)
            self.record["pid"] = self.pid
            self.save()
            # Keep the PTY's initial signal handling. The foreground client
            # manages its own raw input while editing and restores cooked
            # input while a query is running.
            os.set_blocking(self.fd, False)
            fcntl.ioctl(self.fd, termios.TIOCSWINSZ, struct.pack("HHHH", 24, 240, 0, 0))
        except BaseException as error:
            self.__exit__(type(error), error, error.__traceback__)
            raise
        return self

    def __exit__(self, _, error, traceback):
        try:
            if self.pid is not None:
                self.stop()
        except BaseException as cleanup:
            self.record["cleanup_error"] = str(cleanup)
            self.save()
            if error is not None:
                raise BaseExceptionGroup("released CLI operation and terminal cleanup failed", [error, cleanup])
            raise
        finally:
            if self.fd is not None:
                os.close(self.fd)
            self.files.close()

    def remaining(self, *, work=True):
        return self.budget.remaining_seconds(work=work)

    def poll(self):
        if self.exit is None:
            child, status = os.waitpid(self.pid, os.WNOHANG)
            if child:
                self.exit = os.waitstatus_to_exitcode(status)
                self.record.update(child_waited=True, returncode=self.exit)
                self.save()
        return self.exit

    def read(self, timeout):
        if self.eof:
            time.sleep(timeout)
            return
        if not select.select([self.fd], [], [], timeout)[0]:
            return
        try:
            data = os.read(self.fd, 65536)
        except BlockingIOError:
            return
        except OSError as error:
            if error.errno != errno.EIO:
                raise
            # A Linux PTY master reports EIO when its slave has closed.
            data = b""
        if not data:
            self.eof = True
            return
        self.received.write(data)
        self.output.extend(data)

    def pump(self):
        self.budget.check()
        self.read(min(0.05, self.remaining()))
        if self.poll() is not None or self.eof:
            raise RuntimeError(f"released CLI terminal exited early (local exec status {self.exit})")

    def send(self, data, action):
        self.budget.check()
        if self.poll() is not None or self.eof:
            raise RuntimeError(f"released CLI exited before {action}")
        begin = self.sent.tell()
        view = memoryview(data)
        while view:
            wait = self.remaining()
            if wait <= 0 or not select.select([], [self.fd], [], wait)[1]:
                raise TimeoutError(f"deadline sending {action} to the CLI terminal")
            try:
                written = os.write(self.fd, view)
            except BlockingIOError:
                continue
            self.sent.write(view[:written])
            view = view[written:]
        self.input_events.append({"action": action, "begin": begin, "end": self.sent.tell(),
                                  "output_offset": len(self.output)})
        runtime.atomic_json(self.directory / "input-events.json", self.input_events)

    def visible(self, begin):
        return TERMINAL_CONTROL.sub(b"", self.output[begin:])

    def wait_for_prompt(self, prompt, begin):
        while not self.visible(begin).endswith(prompt):
            self.pump()
        return self.visible(begin)

    def wait_exit(self, deadline):
        while self.poll() is None and self.budget.monotonic() < deadline:
            self.read(min(0.05, max(0, deadline - self.budget.monotonic())))
        # An available PTY can still contain bytes after waitpid returned.
        while not self.eof and self.budget.monotonic() < deadline:
            self.read(min(0.05, max(0, deadline - self.budget.monotonic())))
        return self.exit

    def stop(self):
        if self.poll() is None:
            for sig, deadline in (
                (signal.SIGTERM, min(self.budget.deadline, self.budget.monotonic() + 1)),
                (signal.SIGKILL, self.budget.deadline),
            ):
                try:
                    os.kill(self.pid, sig)
                except ProcessLookupError:
                    pass
                if self.wait_exit(deadline) is not None:
                    break
        if self.poll() is None:
            raise RuntimeError("released CLI local exec exit was not observed")


def completed_rows(output, prompt, expected):
    # The transcript contains the edited command's echo, the TSV rows
    # without a header, and the prompt. An error or extra row fails.
    _, newline, body = output.partition(b"\n")
    actual = body.removesuffix(prompt).replace(b"\r", b"").splitlines()
    if not newline or not body.endswith(prompt) or actual != expected:
        raise RuntimeError(f"released CLI result differed: expected {expected}, got {actual}")
    return [int(value) for value in actual]


def complete_table(terminal):
    prefix = b"SELECT id FROM cli_d"
    terminal.send(prefix, "table-name-prefix")
    while True:
        begin = len(terminal.output)
        terminal.send(b"\t", "table-name-tab")
        # JLine can emit only the changed suffix. Redraw the same edit
        # buffer to observe the complete name without supplying its letters.
        terminal.send(b"\x0c", "redraw-edited-line")
        retry = terminal.budget.monotonic() + 0.25
        while terminal.budget.monotonic() < retry:
            if b"SELECT id FROM cli_ddl" in terminal.visible(begin):
                return
            terminal.pump()


def option(arguments, name):
    position = arguments.index(name)
    return arguments[position + 1]


def exercise(identity, directory, budget, cli_arguments, handoff, source, query):
    """Run Tab completion, one foreground Ctrl-C, and a post-cancel query."""
    if not re.fullmatch(r"[0-9a-f]{64}", identity):
        raise RuntimeError("released CLI requires an exact Docker container ID")
    if not query or query.strip() != query or query.endswith(";") or any(ord(c) < 32 or ord(c) == 127 for c in query):
        raise RuntimeError("released CLI cancellation requires one exact terminal input line")
    arguments = list(cli_arguments)
    schema = option(arguments, "--schema")
    if "--source" not in arguments:
        arguments.extend(["--source", source])
    if option(arguments, "--source") != source:
        raise RuntimeError("released CLI source differs from the cancellation handoff")
    prompt = ("trino:" + schema + "> ").encode()
    argv = ["docker", "exec", "-it", "--env", "TERM=xterm", identity, "/usr/bin/trino", *arguments,
            "--history-file=", "--disable-auto-suggestion", "--pager=", "--theme", "NONE",
            "--no-progress", "--output-format-interactive", "TSV"]
    directory, handoff = Path(directory), Path(handoff)
    directory.mkdir()
    with Terminal(argv, directory, budget) as terminal:
        terminal.wait_for_prompt(prompt, 0)
        complete_table(terminal)
        begin = len(terminal.output)
        terminal.send(b" ORDER BY id;\r", "completed-table-query")
        rows = completed_rows(terminal.wait_for_prompt(prompt, begin), prompt, [b"7", b"9"])

        client_cancellation_handoff.publish(handoff, "begin", {"source": source, "sql": query})
        ready = client_cancellation_handoff.wait_for(handoff, "submit", terminal.remaining, terminal.pump)
        if ready.get("source") != source:
            raise RuntimeError("native observer released a different CLI source")
        terminal.send(query.encode() + b";\r", "submit-cancellable-query")
        request = client_cancellation_handoff.wait_for(handoff, "cancel", terminal.remaining, terminal.pump)
        query_id = request.get("id")
        if not isinstance(query_id, str) or not query_id:
            raise RuntimeError("native observer omitted the original CLI query ID")
        begin = len(terminal.output)
        try:
            terminal.send(b"\x03", "ctrl-c")
        except BaseException as error:
            client_cancellation_handoff.publish(handoff, "action", {"id": query_id, "error": str(error)})
            raise
        client_cancellation_handoff.publish(handoff, "action", {"id": query_id, "error": None})
        confirmed = client_cancellation_handoff.wait_for(handoff, "confirmed", terminal.remaining, terminal.pump)
        if confirmed.get("id") != query_id:
            raise RuntimeError("native observer confirmed a different CLI query")
        terminal.wait_for_prompt(prompt, begin)
        begin = len(terminal.output)
        terminal.send(b"SELECT 9229;\r", "post-cancel-query")
        sentinel = completed_rows(terminal.wait_for_prompt(prompt, begin), prompt, [b"9229"])
        terminal.send(b"exit\r", "exit")
        exit_code = terminal.wait_exit(budget.deadline - budget.cleanup_grace_seconds)
        if exit_code != 0 or not terminal.eof:
            raise RuntimeError(f"released CLI did not exit normally (local exec status {exit_code})")
    runtime.atomic_json(directory / "result.json", {
        "status": "PASS", "source": source, "query_id": query_id, "completed_table": "cli_ddl",
        "rows": rows, "post_cancel": sentinel, "local_exec_exit": exit_code,
    })
