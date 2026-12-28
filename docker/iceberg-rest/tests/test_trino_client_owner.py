# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file for additional
# information. Licensed under the Apache License, Version 2.0.
"""Client intent uses an exact process and image-local programs, never guessed PIDs."""
from pathlib import Path
import sys
from unittest.mock import Mock, patch
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import trino_client_owner as owner
import trino_fixture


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
        with self.assertRaisesRegex(trino_fixture.RuntimeFailure, "ContainerCreationUnknown"):
            owner._wait_for_container_id(cidfile, child, Mock())

    def test_client_containers_reach_the_host_without_its_network(self):
        self.assertEqual(owner.container_endpoint("http://127.0.0.1:18040"), "http://novarocks.test:18040")
        self.assertEqual(owner.SERVER_NETWORK, ("--add-host", "novarocks.test:host-gateway"))

    def test_cli_file_and_literal_arguments_keep_image_local_program(self):
        with patch.object(owner, "run", return_value="result") as run:
            result = owner.cli("fixture.env", "exact-image", "evidence", ["--probe-sql-file", "/original/session.sql", "--execute", "SELECT '$(literal)'"])
        self.assertEqual(result, "result")
        args, kwargs = run.call_args
        self.assertEqual(args[:3], ("fixture.env", "exact-image", "evidence"))
        command = args[3]
        self.assertEqual(command[0], "/usr/bin/trino")
        self.assertEqual(command[-2:], ["--execute", "SELECT '$(literal)'"])
        self.assertEqual(kwargs["mounts"], [("/original/session.sql", "/probe/session.sql")])
        self.assertNotIn("interact", kwargs)

    def test_interactive_cli_runs_in_original_kept_alive_container(self):
        from types import SimpleNamespace
        module = SimpleNamespace(exercise=Mock())
        with patch.dict(sys.modules, {"trino_cli_terminal": module}), patch.object(owner, "run") as run:
            owner.interactive_cli("fixture.env", "exact-image", "evidence", ["--source", "unique"],
                                  "/handoff", "unique", "SELECT 1")
            self.assertEqual(run.call_args.args, ("fixture.env", "exact-image", "evidence", ["sleep", "infinity"]))
            run.call_args.kwargs["interact"]("full-container-id", Path("evidence"), "original-budget")
        module.exercise.assert_called_once_with("full-container-id", Path("evidence/terminal"), "original-budget",
                                                ["--source", "unique"], "/handoff", "unique", "SELECT 1")

    def test_jdbc_uses_only_recorded_image_driver_and_readonly_source(self):
        with patch.object(owner, "run") as run:
            owner.jdbc("fixture.env", "exact-image", "evidence", "/source/JdbcProbe.java", "/declared/trino-jdbc.jar", ["http://127.0.0.1:8080", "root"])
        self.assertEqual(run.call_args.args[3], ["java", "--class-path", "/probe/trino-jdbc.jar", "/probe/JdbcProbe.java", "http://127.0.0.1:8080", "root"])
        self.assertEqual(run.call_args.kwargs["mounts"], [("/source/JdbcProbe.java", "/probe/JdbcProbe.java"), ("/declared/trino-jdbc.jar", "/probe/trino-jdbc.jar")])


if __name__ == "__main__":
    unittest.main()
