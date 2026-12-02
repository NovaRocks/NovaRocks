# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file for additional
# information. Licensed under the Apache License, Version 2.0.
"""The released CLI terminal retains real local I/O and child exit."""
import json
import os
from pathlib import Path
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from trino_cli_terminal import Terminal, complete_table, completed_rows


class Budget:
    monotonic = staticmethod(time.monotonic)

    def __init__(self):
        self.deadline = time.monotonic() + 7
        self.cleanup_grace_seconds = 2

    def remaining_seconds(self, *, work=True):
        return max(0, self.deadline - (self.cleanup_grace_seconds if work else 0) - time.monotonic())

    def check(self):
        if self.remaining_seconds() <= 0:
            raise TimeoutError("test terminal work deadline")


class TerminalTests(unittest.TestCase):
    def test_uses_foreground_controlling_pty_and_retains_exact_bytes(self):
        script = """
import os
import tty
assert all(os.isatty(fd) for fd in (0, 1, 2))
assert os.tcgetpgrp(0) == os.getpgrp()
tty.setraw(0)
os.write(1, b"\\x1b[?2004htrino:example> ")
assert os.read(0, 1) == b"\\x03"
os.write(1, b"\\x1b>released\\n")
"""
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            budget = Budget()
            with Terminal([sys.executable, "-c", script], root, budget) as terminal:
                terminal.wait_for_prompt(b"trino:example> ", 0)
                terminal.send(b"\x03", "ctrl-c")
                self.assertEqual(terminal.wait_exit(budget.deadline - budget.cleanup_grace_seconds), 0)
                self.assertTrue(terminal.eof)
                self.assertEqual(terminal.visible(0), b"trino:example> released\n")
            raw = (root / "terminal-output.bin").read_bytes()
            self.assertIn(b"\x1b[?2004htrino:example> \x1b>released\n", raw)
            self.assertEqual((root / "terminal-input.bin").read_bytes(), b"\x03")
            exit_fact = json.loads((root / "exec.json").read_bytes())
            self.assertTrue(exit_fact["child_waited"])
            self.assertEqual(exit_fact["returncode"], 0)

    def test_failing_operation_stops_and_reaps_original_local_exec(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            script = "import os, time; os.write(1, b'ready'); time.sleep(120)"
            with self.assertRaisesRegex(ValueError, "assertion failed"):
                with Terminal([sys.executable, "-c", script], root, Budget()) as terminal:
                    terminal.wait_for_prompt(b"ready", 0)
                    raise ValueError("assertion failed")
            exit_fact = json.loads((root / "exec.json").read_bytes())
            self.assertTrue(exit_fact["child_waited"])
            self.assertLess(exit_fact["returncode"], 0)
            with self.assertRaises(ProcessLookupError):
                os.kill(exit_fact["pid"], 0)

    def test_foreground_ctrl_c_signals_client_after_editing_restores_its_terminal(self):
        script = """
import os
import signal
import termios
import tty

def interrupted(signum, frame):
    os.write(1, b'interrupted')
    os._exit(0)

signal.signal(signal.SIGINT, interrupted)
initial = termios.tcgetattr(0)
tty.setraw(0)
os.write(1, b'editing')
assert os.read(0, 1) == b'\\r'
termios.tcsetattr(0, termios.TCSANOW, initial)
os.write(1, b'running')
signal.pause()
"""
        with tempfile.TemporaryDirectory() as root:
            budget = Budget()
            with Terminal([sys.executable, "-c", script], Path(root), budget) as terminal:
                terminal.wait_for_prompt(b"editing", 0)
                terminal.send(b"\r", "submit")
                terminal.wait_for_prompt(b"running", 0)
                terminal.send(b"\x03", "ctrl-c")
                self.assertEqual(terminal.wait_exit(budget.deadline - budget.cleanup_grace_seconds), 0)
                self.assertTrue(terminal.eof)
                self.assertTrue(terminal.visible(0).endswith(b"interrupted"))

    def test_completion_retries_with_only_tab_and_redraw_until_cache_is_ready(self):
        class EditableLine:
            def __init__(self):
                self.output, self.inputs = bytearray(), []
                self.time, self.tabs = 0, 0
                self.budget = SimpleNamespace(monotonic=lambda: self.time)

            def send(self, value, _):
                self.inputs.append(value)
                if value == b"\t":
                    self.tabs += 1

            def visible(self, start):
                return self.output[start:]

            def pump(self):
                self.time += 0.1
                self.output.extend(b"SELECT id FROM cli_ddl" if self.tabs >= 2 else b"SELECT id FROM cli_d")

        terminal = EditableLine()
        complete_table(terminal)
        self.assertEqual(terminal.inputs, [b"SELECT id FROM cli_d", b"\t", b"\x0c", b"\t", b"\x0c"])

    def test_terminal_rows_exclude_echo_and_must_match_exactly(self):
        prompt = b"trino:example> "
        self.assertEqual(completed_rows(b"SELECT 9229;\r\n9229\r\n" + prompt, prompt, [b"9229"]), [9229])
        for rows in (b"7\r\n8\r\n9\r\n", b"7\r\n9\r\nQuery failed\r\n"):
            with self.subTest(rows=rows), self.assertRaisesRegex(RuntimeError, "differed"):
                completed_rows(b"ORDER BY id;\r\n" + rows + prompt, prompt, [b"7", b"9"])
