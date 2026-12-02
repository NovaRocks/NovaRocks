# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file for additional
# information. Licensed under the Apache License, Version 2.0.
import sys
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

PROBE = (Path(__file__).resolve().parents[3]
         / "tests/system-test-runner/src/scenarios/trino_interop")
sys.path.insert(0, str(PROBE))
from mysql_client_refusal import CLIENT_LABEL, classify_client, cleanup, runtime


WAITING = (
    "ERROR 2013 (HY000): Lost connection to MySQL server at "
    "'waiting for initial communication packet', system error: 110"
)


class MySqlClientRefusalTests(unittest.TestCase):
    def test_native_timeout_after_connect_and_before_any_read(self):
        self.assertEqual(classify_client(1, WAITING + "\n"), "connected-no-first-packet")

    def test_first_error_packet_and_reached_authentication_are_protocol(self):
        for stderr in [
            "ERROR 1040 (HY000): Too many connections",
            "ERROR 1045 (28000): Access denied for user 'probe'@'localhost' (using password: NO)",
            "ERROR 2026 (HY000): SSL connection error: TLS handshake failed",
            "ERROR 2059 (HY000): Authentication plugin cannot be loaded",
        ]:
            with self.subTest(stderr=stderr):
                self.assertEqual(classify_client(1, stderr), "mysql-protocol")
        self.assertEqual(classify_client(0, ""), "mysql-protocol")

    def test_failed_connect_read_in_progress_and_outer_deadline_are_unconfirmed(self):
        for code, stderr in [
            (1, "ERROR 2003 (HY000): Can't connect to MySQL server on '127.0.0.1:30303' (111)"),
            (1, WAITING.replace("waiting for", "reading")),
            (1, WAITING.replace("110", "0")),
            (1, "Docker transport lost\n" + WAITING),
            (124, WAITING),
        ]:
            with self.subTest(code=code, stderr=stderr):
                self.assertEqual(classify_client(code, stderr), "unconfirmed")

    def test_empty_cid_file_recovers_late_create_by_registered_name(self):
        token = "a" * 32
        name = "nr-trc9-mysql-" + token
        identity = "b" * 64
        args = SimpleNamespace(image="sha256:" + "c" * 64, image_alias="mysql:8.4.10",
                               nova="http://127.0.0.1:30303")
        context = {"schema": 1}
        deadline = time.monotonic() + 10
        owner = {"phase": "creating", "token": token, "name": name, "container_id": None,
                 "image_id": args.image, "image_alias": args.image_alias,
                 "target": args.nova, "run_context": context}
        late_container = {"Id": identity, "Name": "/" + name, "Image": args.image,
                          "Config": {"Labels": {CLIENT_LABEL: token}},
                          "HostConfig": {"NetworkMode": "host"}}

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "container-id").touch()
            runtime.atomic_json(root / "owner.json", owner)
            with patch("mysql_client_refusal.inspect", return_value=None) as inspect:
                self.assertFalse(cleanup(root, args, context, deadline))
                inspect.assert_called_once_with(root, name, deadline, required=False)
                self.assertEqual(runtime.read_json(root / "cleanup.json")["errors"],
                                 ["MySQL client creation outcome is unknown"])
            with patch("mysql_client_refusal.inspect", side_effect=[late_container, None]) as inspect, \
                 patch("mysql_client_refusal.docker", return_value=SimpleNamespace(returncode=0)) as docker:
                self.assertTrue(cleanup(root, args, context, deadline))
                self.assertEqual([call.args[1] for call in inspect.call_args_list], [name, identity])
                docker.assert_called_once_with(root, "remove", ["container", "rm", "--force", identity], deadline)
                self.assertEqual(runtime.read_json(root / "cleanup.json")["container_absent"], identity)
