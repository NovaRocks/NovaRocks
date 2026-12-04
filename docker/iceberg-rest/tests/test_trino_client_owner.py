# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file for additional
# information. Licensed under the Apache License, Version 2.0.
"""Client intent uses an exact process and image-local programs, never guessed PIDs."""
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import tempfile
from unittest.mock import Mock, patch
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import trino_client_owner as owner
import fixture_runtime


class ClientIntentTests(unittest.TestCase):
    def test_waits_after_docker_creates_an_empty_cidfile(self):
        identity = "a" * 64
        cidfile = Mock()
        cidfile.read_text.side_effect = [FileNotFoundError, "", identity]
        child = Mock()
        child.poll.return_value = None
        budget = Mock()
        with patch.object(owner.time, "sleep"):
            self.assertEqual(owner._wait_for_container_id(cidfile, child, budget), identity)
        self.assertEqual(child.poll.call_count, 2)
        self.assertEqual(budget.check.call_count, 2)

    def test_empty_cidfile_after_docker_exit_leaves_identity_unknown(self):
        cidfile = Mock()
        cidfile.read_text.return_value = ""
        child = Mock()
        child.poll.return_value = 1
        with self.assertRaisesRegex(fixture_runtime.RuntimeFailure, "ContainerCreationUnknown"):
            owner._wait_for_container_id(cidfile, child, Mock())

    def test_cli_file_and_literal_arguments_keep_image_local_program(self):
        with patch.object(owner, "run", return_value="result") as run:
            result = owner.cli("fixture.env", "exact-image", "evidence", ["--probe-sql-file", "/original/session.sql", "--execute", "SELECT '$(literal)'"], "original-metrics")
        self.assertEqual(result, "result")
        args, kwargs = run.call_args
        self.assertEqual(args[:3], ("fixture.env", "exact-image", "evidence"))
        command = args[3]
        self.assertEqual(command[:2], ["/bin/sh", "-c"])
        self.assertIn('exec "$@"', command[2])
        self.assertIn('/tmp/trc1-cli.pid', command[2])
        self.assertEqual(command[4:], ["/usr/bin/trino", "--execute", "SELECT '$(literal)'"])
        self.assertEqual(kwargs["mounts"], [("/original/session.sql", "/probe/session.sql")])
        self.assertIsNone(kwargs["interrupt_metrics"])

    def test_interrupt_requires_original_metrics_before_any_child_side_effect(self):
        with patch.object(owner, "run") as run:
            with self.assertRaisesRegex(fixture_runtime.RuntimeFailure, "original FE metrics"):
                owner.cli("fixture.env", "exact-image", "evidence", ["--probe-interrupt", "--execute", "SELECT 1"], None)
            run.assert_not_called()
        with patch.object(owner, "run") as run:
            owner.cli("fixture.env", "exact-image", "evidence", ["--probe-interrupt", "--execute", "SELECT 1"], "original-metrics")
        self.assertEqual(run.call_args.kwargs["interrupt_metrics"], "original-metrics")
        self.assertEqual(run.call_args.args[3][4:], [
            "/usr/bin/env", "--default-signal=INT", "--", "/usr/bin/trino", "--execute", "SELECT 1",
        ])

    def test_interrupt_restores_sigint_in_the_same_recorded_background_pid(self):
        env = shutil.which("genv") or "/usr/bin/env"
        capability = subprocess.run([env, "--default-signal=INT", "--", "/bin/sh", "-c", ":"],
                                    capture_output=True, timeout=5)
        if capability.returncode != 0:
            self.skipTest("host has no GNU env with --default-signal")

        payload = r"""
import os
from pathlib import Path
import signal
import sys

assert int(Path(sys.argv[1]).read_text()) == os.getpid()
expected = {"ignored": signal.SIG_IGN, "restored": signal.default_int_handler}[sys.argv[2]]
assert signal.getsignal(signal.SIGINT) == expected
"""
        with tempfile.TemporaryDirectory() as directory:
            pidfile = Path(directory) / "cli.pid"
            for interrupt, expected in ((False, "ignored"), (True, "restored")):
                with self.subTest(interrupt=interrupt), patch.object(owner, "run") as run:
                    arguments = ["--probe-interrupt"] if interrupt else []
                    owner.cli("fixture.env", "exact-image", "evidence", arguments, "original-metrics")
                    command = run.call_args.args[3]
                    command[2] = command[2].replace("/tmp/trc1-cli.pid", shlex.quote(str(pidfile)))
                    command = [env if arg == "/usr/bin/env" else arg for arg in command]
                    command[command.index("/usr/bin/trino"):] = [sys.executable, "-c", payload, str(pidfile), expected]
                    result = subprocess.run(["/bin/sh", "-c", '"$@" & wait $!', "deadline-guard", *command],
                                            capture_output=True, timeout=5)
                    self.assertEqual(result.returncode, 0, result.stderr.decode())

    def test_jdbc_uses_only_recorded_image_driver_and_readonly_source(self):
        with patch.object(owner, "run") as run:
            owner.jdbc("fixture.env", "exact-image", "evidence", "/source/JdbcProbe.java", "/declared/trino-jdbc.jar", ["http://127.0.0.1:8080", "root"])
        self.assertEqual(run.call_args.args[3], ["java", "--class-path", "/probe/trino-jdbc.jar", "/probe/JdbcProbe.java", "http://127.0.0.1:8080", "root"])
        self.assertEqual(run.call_args.kwargs["mounts"], [("/source/JdbcProbe.java", "/probe/JdbcProbe.java"), ("/declared/trino-jdbc.jar", "/probe/trino-jdbc.jar")])


if __name__ == "__main__":
    unittest.main()
