# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file for additional
# information. Licensed under the Apache License, Version 2.0.
import sys
from pathlib import Path
import unittest

PROBE = (Path(__file__).resolve().parents[3]
         / "tests/system-test-runner/src/scenarios/trino_interop")
sys.path.insert(0, str(PROBE))
from mysql_client_refusal import classify_client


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
