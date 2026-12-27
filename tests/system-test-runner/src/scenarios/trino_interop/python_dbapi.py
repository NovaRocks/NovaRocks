# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file for additional
# information. Licensed under the Apache License, Version 2.0.
"""Released Trino Python DB-API: typed fetches and an original live cancellation."""
import argparse
from decimal import Decimal
from importlib.metadata import version
import os
from pathlib import Path
import platform
import re
import sys
import sysconfig
import time
from urllib.parse import urlsplit
from uuid import uuid4

import requests
from trino import dbapi

# Isolated mode skips the script directory. Add only the sibling test asset's
# explicit directory after importing the released distribution and its transport.
sys.path.insert(0, str(Path(__file__).resolve().parents[5] / "docker/iceberg-rest"))
from client_cancellation_handoff import publish, wait_for

POSITIVE_SQL = """SELECT id, amount
FROM (VALUES (BIGINT '7', DECIMAL '12.30'), (BIGINT '9', CAST(NULL AS DECIMAL(4,2)))) AS t(id, amount)
ORDER BY id"""
CANCEL_SQL = ("SELECT sequential_number, rpad('', 1024 + sequential_number, 'q') AS payload "
              "FROM TABLE(sequence(1, 8192)) ORDER BY sequential_number")
CONTINUATION_URI = re.compile(r"""(?:https?://[^/\s'"<>]+)?/v1/statement/(?:queued|executing)/[^\s'"<>]+""")


class Mismatch(Exception):
    pass


def compare(condition, message):
    if not condition:
        raise Mismatch(message)


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def failure_detail(error):
    return CONTINUATION_URI.sub("[Trino continuation URI]", str(error))


class ObservedSession(requests.Session):
    def __init__(self):
        super().__init__()
        self.trust_env = False
        self.requests = []

    def send(self, request, **kwargs):
        path = urlsplit(request.url).path.split("/")
        query_id = None
        if len(path) == 7 and path[1:3] == ["v1", "statement"] and path[3] in ("queued", "executing"):
            query_id = path[4]
        request_event = {"method": request.method, "query_id": query_id}
        self.requests.append(request_event)
        response = super().send(request, **kwargs)
        request_event["status"] = response.status_code
        return response

    def cancellation_receipts(self, query_id, since=0):
        return [{"is_original_query": query_id == event["query_id"], "status": event.get("status")}
                for event in self.requests[since:] if event["method"] == "DELETE"]


def run(args, remaining):
    observed = {
        "abi": sysconfig.get_config_var("SOABI"),
        "platform": platform.system().lower() + "/" + {"x86_64": "amd64", "aarch64": "arm64"}.get(platform.machine(), platform.machine()),
        "version": version("trino"),
        "interpreter": sys.executable,
        "python_version": platform.python_version(),
        "implementation": sys.implementation.name,
        "major_minor": ".".join(map(str, sys.version_info[:2])),
        "os": platform.freedesktop_os_release().get("PRETTY_NAME"),
    }
    expected = {key: getattr(args, key) for key in ("abi", "platform", "version", "interpreter")}
    expected.update(implementation="cpython", major_minor=args.python_version)
    publish(args.output, "interpreter", {"expected": expected, "observed": observed})
    require(all(observed[key] == value for key, value in expected.items()),
            "actual released-client interpreter does not match its resolved input")
    endpoint = urlsplit(args.nova)
    source = "trc9-python-" + uuid4().hex
    session = ObservedSession()
    connection = dbapi.connect(host=endpoint.hostname, port=endpoint.port, http_scheme=endpoint.scheme,
                               user=args.user, source=source, http_session=session, max_attempts=1,
                               request_timeout=min(30, remaining()))
    cursor = None
    action_id = None
    primary, cleanup_errors, failures = None, [], []
    try:
        with connection.cursor() as positive:
            positive.execute(POSITIVE_SQL)
            first = positive.fetchmany(1)
            second = positive.fetchmany(1)
            end = positive.fetchmany(1)
            expected_rows = [[7, Decimal("12.30")], [9, None]]
            compare(first + second == expected_rows and end == []
                    and type(first[0][0]) is int and type(second[0][0]) is int
                    and type(first[0][1]) is Decimal and first[0][1].as_tuple().exponent == -2,
                    "released Python cursor returned different values, types, order or exhaustion")
            publish(args.output, "positive", {"id": positive.query_id, "rows": [[7, str(first[0][1])], second[0]],
                                               "types": ["int", "Decimal"], "exhausted": True})
        publish(args.handoff, "begin", {"source": source, "sql": CANCEL_SQL})
        permit = wait_for(args.handoff, "submit", remaining)
        require(permit["source"] == source, "submit permit belongs to another original source")
        cursor = connection.cursor()
        cursor.execute(CANCEL_SQL)
        row = cursor.fetchone()
        compare(row == [1, "q" * 1025], "original released-client cursor did not yield its expected first row")
        action_id = cursor.query_id
        require(bool(action_id), "original released-client cursor did not report its query ID")
        publish(args.handoff, "cursor", {"id": action_id, "first_row": [row[0], {"length": len(row[1]), "fill": "q"}]})
        permit = wait_for(args.handoff, "cancel", remaining)
        require(permit["id"] == action_id, "cancel permit belongs to another original cursor")
        request_offset = len(session.requests)
        publish(args.output, "cancel-started", {"id": action_id})
        error = None
        try:
            cursor.cancel()
            receipts = session.cancellation_receipts(action_id, request_offset)
            require(len(receipts) == 1 and receipts[0]["is_original_query"]
                    and receipts[0]["status"] == 204,
                    "explicit cancel did not issue one successful DELETE for its original query")
        except Exception as cause:
            error = failure_detail(cause)
        publish(args.handoff, "action", {"id": action_id, "error": error,
                                         "deletes": session.cancellation_receipts(action_id, request_offset)})
        # Even a failed explicit call must remain separate from the closing
        # cursor. The observer records failure before releasing this wait.
        confirmation = wait_for(args.handoff, "confirmed", remaining)
        require(error is None and confirmation["id"] == action_id,
                "explicit cancellation did not produce the original terminal result")
    except Exception as error:
        primary = failure_detail(error)
        source = "assertion" if isinstance(error, Mismatch) else "service" if isinstance(
            error, requests.RequestException) else "driver"
        failures.append({"phase": "cursor", "source": source})
    finally:
        cleanup_offset = len(session.requests)
        for owner in (cursor, connection, session):
            if owner is not None:
                try:
                    owner.close()
                except Exception as error:
                    cleanup_errors.append(failure_detail(error))
        publish(args.output, "cleanup", {"complete": not cleanup_errors, "errors": cleanup_errors,
                                         "deletes": session.cancellation_receipts(action_id, cleanup_offset) if action_id else []})
    return primary, cleanup_errors, failures


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in ("version", "python-version", "platform", "abi", "interpreter", "nova", "user"):
        parser.add_argument("--" + argument, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--handoff", type=Path, required=True)
    parser.add_argument("--remaining", type=float, required=True)
    args = parser.parse_args()
    deadline = time.monotonic() + args.remaining
    args.output.mkdir(exist_ok=False)
    try:
        primary, cleanup, failures = run(args, lambda: max(0, deadline - time.monotonic()))
    except Exception as error:
        primary, cleanup, failures = failure_detail(error), [], [{"phase": "setup", "source": "preparation"}]
        if not (args.output / "cleanup.json").is_file():
            cleanup.append("cursor cleanup was not observed")
            publish(args.output, "cleanup", {"complete": False, "errors": ["cursor cleanup was not observed"]})
    if cleanup:
        failures.append({"phase": "client-close", "source": "cleanup"})
    status = "FAIL" if primary or cleanup else "PASS"
    publish(args.output, "result", {"status": status, "exit": int(status != "PASS"), "failures": failures, "error": primary, "cleanup_errors": cleanup})
    if primary:
        print(primary, file=sys.stderr)
    return int(status != "PASS")


if __name__ == "__main__":
    raise SystemExit(main())
