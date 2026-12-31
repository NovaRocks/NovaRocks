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

"""Read the same immutable fixture in the pinned Trino reference."""
from collections import Counter
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import time
from urllib.parse import urlsplit


REPO = Path(__file__).resolve().parents[4]
HELPERS = REPO / "docker" / "iceberg-rest"
CONFIG = REPO / "tests" / "datasketches-tck" / "interop" / "trino" / "rest-catalog"
ORIGIN = "http://localhost:8080"


class QueryFailure(Exception):
    def __init__(self, error):
        self.name = error["errorName"]
        super().__init__(json.dumps(error, sort_keys=True))


def pages(owner, container, sql):
    request = [*owner, "protocol", "--container", container, "--"]
    args = ["--request", "POST", "--header", "X-Trino-User: trc10", "--data-binary", sql]
    url = f"{ORIGIN}/v1/statement"
    while True:
        raw = subprocess.check_output([*request, *args, url])
        headers, separated, body = raw.partition(b"\r\n\r\n")
        if not separated or headers.splitlines()[0].split()[1] != b"200":
            raise RuntimeError(f"Trino HTTP response: {raw[:512]!r}")
        page = json.loads(body)
        if "error" in page:
            raise QueryFailure(page["error"])
        yield page
        if "nextUri" not in page:
            break
        next_uri = urlsplit(page["nextUri"])
        if not next_uri.path.startswith("/v1/statement/"):
            raise RuntimeError(f"Unexpected Trino page URI: {next_uri.path}")
        url = ORIGIN + next_uri.path
        if next_uri.query:
            url += "?" + next_uri.query
        args = ["--header", "X-Trino-User: trc10"]


def query(owner, container, sql):
    columns, rows, terminal = None, [], None
    for page in pages(owner, container, sql):
        if "columns" in page:
            described = page["columns"]
            if columns is not None and columns != described:
                raise RuntimeError("Trino changed the result declaration between pages")
            columns = described
        rows.extend(page.get("data", []))
        terminal = page
    if not terminal or terminal["stats"]["state"] != "FINISHED":
        raise RuntimeError(f"Trino has no successful terminal page: {terminal}")
    return columns, rows


def verify(owner, container, phase, namespace, table):
    function = f"iceberg.system.table_changes('{namespace}', '{table}'"
    metadata = f'iceberg.{namespace}."{table}$snapshots"'
    if phase == "normal":
        expected_columns = [
            ("id", "bigint"), ("business", "varchar"), ("kind", "varchar"),
            ("commit", "bigint"), ("at", "timestamp with time zone"), ("ord", "integer"),
        ]
        _, timestamps = query(owner, container, f"""
            SELECT snapshot_id, committed_at FROM {metadata} WHERE snapshot_id IN (96, 104)
        """)
        times = dict(timestamps)
        expected = Counter({(7, "paid", "insert", 96, times[96], 0): 2,
                            (7, "paid", "delete", 104, times[104], 1): 2})
        named = ("iceberg.system.table_changes(end_snapshot_id => BIGINT '104', "
                 f"schema_name => '{namespace}', start_snapshot_id => BIGINT '101', "
                 f"table_name => '{table}')")
        positional = f"{function}, BIGINT '101', BIGINT '104')"
        for invocation in [positional, named]:
            sql = f'SELECT * FROM TABLE({invocation}) t("id", "business", "kind", "commit", "at", "ord")'
            columns, rows = query(owner, container, sql)
            observed_columns = [(column["name"], column["type"]) for column in columns]
            if observed_columns != expected_columns or Counter(map(tuple, rows)) != expected:
                raise RuntimeError(f"Trino event result differs: columns={columns}, rows={rows}")
            print(json.dumps({"columns": columns, "rows": rows}, sort_keys=True))
        # This server omits the default datetime precision from the HTTP signature.
        columns, rows = query(owner, container, f"""
            SELECT DISTINCT typeof(_change_timestamp) FROM TABLE({positional})
        """)
        if rows != [["timestamp(3) with time zone"]]:
            raise RuntimeError(f"Trino event timestamp precision differs: {rows}")
        print(json.dumps({"timestamp_type": rows[0][0]}, sort_keys=True))
        _, rows = query(owner, container, f"SELECT count(*) FROM TABLE({function}, BIGINT '96', BIGINT '103'))")
        if rows != [[0]]:
            raise RuntimeError(f"Replace-only window is not empty: {rows}")
        bag = f"iceberg.{namespace}.{table}_trino_bag"
        totals = f"iceberg.{namespace}.{table}_trino_totals"
        source = f"TABLE({positional}) AS e(id, business, kind, commit_id, event_time, ord)"
        try:
            for sql in (f"CREATE TABLE {bag} AS SELECT * FROM {source}",
                        f"INSERT INTO {bag} SELECT * FROM {source}"):
                _, rows = query(owner, container, sql)
                if rows != [[4]]:
                    raise RuntimeError(f"Expected four loaded events: {rows}")
            _, rows = query(owner, container, f"""
                SELECT id, business, kind, commit_id, s.committed_at, ord
                FROM {bag} e JOIN {metadata} s ON e.commit_id=s.snapshot_id
                WHERE e.event_time=s.committed_at AND typeof(event_time)='timestamp(6) with time zone'
            """)
            if Counter(map(tuple, rows)) != expected + expected:
                raise RuntimeError(f"Unexpected Trino load: {rows}")
            query(owner, container, f"CREATE TABLE {totals} (id BIGINT, n BIGINT)")
            _, merged = query(owner, container, f"""
                MERGE INTO {totals} t USING (
                    SELECT id, count(*) n FROM {source} WHERE kind='insert' GROUP BY id
                ) s ON s.id=t.id WHEN NOT MATCHED THEN INSERT (id,n) VALUES (s.id,s.n)
            """)
            _, rows = query(owner, container, f"SELECT * FROM {totals}")
            if merged != [[1]] or rows != [[7, 2]]:
                raise RuntimeError(f"Unexpected Trino merge: {merged}, {rows}")
        finally:
            for target in [totals, bag]:
                query(owner, container, f"DROP TABLE IF EXISTS {target}")
    elif phase == "history":
        try:
            columns, rows = query(owner, container, f"""
                SELECT order_key, _change_version_id FROM TABLE({function}, BIGINT '104', BIGINT '170'))
            """)
            print(json.dumps({"columns": columns, "rows": rows}, sort_keys=True))
        except QueryFailure as error:
            print(json.dumps({"historical_reference_error": error.name, "detail": str(error)}))
    else:
        windows = ([(170, 182, "NOT_SUPPORTED"), (170, 170, "INVALID_FUNCTION_ARGUMENT"),
                    (182, 170, "INVALID_FUNCTION_ARGUMENT"), (0, 182, "INVALID_FUNCTION_ARGUMENT"),
                    (190, 182, "INVALID_FUNCTION_ARGUMENT")] if phase == "rejected"
                   else [(190, 182, "INVALID_FUNCTION_ARGUMENT")])
        for start, end, expected in windows:
            try:
                query(owner, container, f"""
                    SELECT _change_ordinal FROM TABLE({function}, BIGINT '{start}', BIGINT '{end}')) LIMIT 1
                """)
            except QueryFailure as error:
                print(json.dumps({"start": start, "end": end, "error": error.name}))
                if error.name != expected:
                    raise
            else:
                raise RuntimeError(f"Trino accepted the {start}, {end} window")


def main():
    phase, namespace, table = sys.argv[1:]
    if phase not in {"normal", "history", "rejected", "expire"}:
        raise ValueError(f"Unknown phase: {phase}")
    if not all(re.fullmatch(r"[a-z0-9_]+", name) for name in [namespace, table]):
        raise ValueError("Invalid fixture table name")
    env_file = Path(os.environ["NOVA_ENV_REST_ENV_FILE"]).resolve(strict=True)
    owner = [sys.executable, str(HELPERS / "trino_run.py"), "--env-file", str(env_file)]
    container = subprocess.check_output([
        *owner, "start", "--image", os.environ["NOVA_TRINO_REFERENCE_IMAGE"],
        "--name", "nr-trc10-" + secrets.token_hex(8), "--config-dir", str(CONFIG),
    ], text=True).strip()
    try:
        deadline = time.monotonic() + 120
        while True:
            healthy = subprocess.run(
                ["docker", "inspect", "--format", "{{.State.Health.Status}}", container],
                check=True, text=True, capture_output=True,
            ).stdout.strip()
            if healthy == "healthy":
                break
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Trino startup did not become healthy: {healthy}")
            time.sleep(1)
        verify(owner, container, phase, namespace, table)
    finally:
        subprocess.run([*owner, "stop", "--container", container], check=True)
    print("TRC10_TRINO_OK")


if __name__ == "__main__":
    main()
