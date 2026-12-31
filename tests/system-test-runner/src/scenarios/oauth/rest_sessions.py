# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Run the same assertions against disjoint private REST catalogs."""
import base64
import hashlib
import hmac
import http.client
import json
from pathlib import Path
import secrets
import socket
import ssl
import subprocess
import sys
import time
from urllib.parse import urlsplit
import uuid


root, phase, nova = Path(sys.argv[1]), sys.argv[2], int(sys.argv[3])
record = root / "reference.json"


def check(ok, label):
    if not ok:
        raise AssertionError(label)


def encoded(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=")


def token(user):
    key = base64.b64decode((root / "jwt.key").read_bytes())
    claims = {"sub": user, "exp": int(time.time()) + 1800}
    unsigned = encoded(b'{"alg":"HS256"}') + b"." + encoded(json.dumps(claims).encode())
    return (unsigned + b"." + encoded(hmac.digest(key, unsigned, hashlib.sha256))).decode()


def configure():
    (root / "jwt.key").write_bytes(base64.b64encode(secrets.token_bytes(32)))
    (root / "monitor.jwt").write_text(token("monitor"))
    subprocess.run(["openssl", "req", "-newkey", "rsa:2048", "-nodes", "-x509", "-days", "1",
                    "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1",
                    "-keyout", root / "key.pem", "-out", root / "ca.pem"],
                   check=True, capture_output=True, timeout=30)
    (root / "server.pem").write_bytes((root / "ca.pem").read_bytes() +
                                      (root / "key.pem").read_bytes())


def docker(*args):
    return subprocess.run(["docker", *args], check=True, timeout=90,
                          capture_output=True).stdout.decode().strip()


def start():
    # Both catalog proxies and the private S3 endpoint listen on loopback.
    # Use a host-network Linux container and an already resolved local image.
    image = (root / "image").read_text()
    catalogs = root / "catalog"
    catalogs.mkdir()
    for name, props in json.loads((root / "inputs.json").read_text()).items():
        (catalogs / (name + ".properties")).write_text(
            "".join(f"{k}={v}\n" for k, v in props.items()))
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    name = "nr-rest-" + uuid.uuid4().hex
    record.write_text(json.dumps({"name": name, "port": port}))
    entry = f"""set -eu
cp -R /etc/trino /tmp/rest-484
cd /tmp/rest-484
rm -rf catalog
cp -R /inputs catalog
cat >config.properties <<EOF
coordinator=true
node-scheduler.include-coordinator=true
http-server.http.port={port}
node.bind-ip=127.0.0.1
node.internal-address=127.0.0.1
discovery.uri=http://127.0.0.1:{port}
EOF
cd /usr/lib/trino
exec bin/launcher run --etc-dir /tmp/rest-484
"""
    rules = root / "rules.json"
    mounts = []
    if rules.exists():
        mounts = ["--mount", f"type=bind,src={rules},dst=/rules.json,readonly"]
        entry = entry.replace("cd /usr/lib/trino", """
printf 'access-control.name=file\\nsecurity.config-file=/rules.json\\n' > access-control.properties
cd /usr/lib/trino""")
    docker("run", *mounts, "--name", name, "--pull=never", "--network", "host", "-d",
           "--mount", f"type=bind,src={catalogs},dst=/inputs,readonly",
           "--entrypoint", "/bin/bash", image, "-ec", entry)
    for _ in range(120):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
        try:
            conn.request("GET", "/v1/info")
            info = json.loads(conn.getresponse().read())
            if not info["starting"]:
                check(info["nodeVersion"]["version"] == "484", "reference version")
                return
        except (OSError, http.client.HTTPException, ValueError):
            pass
        finally:
            conn.close()
        time.sleep(1)
    raise TimeoutError("reference server")


def stop():
    if record.exists():
        name = json.loads(record.read_text())["name"]
        if name in docker("ps", "-a", "--format", "{{.Names}}").splitlines():
            docker("rm", "-f", "-v", name)
        record.unlink()


def sql(user, query, *, stock=False, denied=False, catalog=None, extra=None, markers=()):
    port = json.loads(record.read_text())["port"] if stock else nova
    headers = {"X-Trino-User": user, "X-Trino-Source": "rest-session-check"}
    if catalog:
        headers.update({"X-Trino-Catalog": catalog, "X-Trino-Schema": "personal"})
    if not stock:
        headers["Authorization"] = "Bearer " + token(user)
    rows = []
    method, path, body = "POST", "/v1/statement", query.encode()
    while True:
        if stock:
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=40)
        else:
            tls = ssl.create_default_context(cafile=str(root / "ca.pem"))
            conn = http.client.HTTPSConnection("127.0.0.1", port, context=tls, timeout=40)
        try:
            sent = headers.copy()
            if method == "POST" and extra is not None:
                sent["X-Trino-Extra-Credential"] = extra
            conn.request(method, path, body, sent)
            res = conn.getresponse()
            check(res.status == 200, "statement transport")
            data = res.read()
            for marker in markers:
                check(marker.encode() not in data and marker not in str(res.headers), "private result")
            page = json.loads(data)
        finally:
            conn.close()
        if page.get("error"):
            check(denied and page["error"].get("errorName"), "unexpected SQL failure")
            return []
        rows.extend(page.get("data", []))
        if not page.get("nextUri"):
            check(not denied, "expected SQL rejection")
            return rows
        nxt = urlsplit(page["nextUri"])
        check(nxt.port == port and nxt.path.startswith("/v1/statement/"), "statement continuation")
        path = nxt.path + ("?" + nxt.query if nxt.query else "")
        method, body = "GET", None


orders = "peruser.personal.orders"
view = "peruser.personal.by_bob"
join = f"SELECT a.v FROM {orders} a JOIN {view} b ON a.v=b.v ORDER BY 1"


def change_joins():
    start, end = json.loads((root / "window.json").read_text())
    changes = (f"TABLE(peruser.system.table_changes('personal', 'orders', "
               f"BIGINT '{start}', BIGINT '{end}'))")
    saved = "peruser.personal.changes_by_bob"
    for left, right in [(changes, saved), (saved, changes)]:
        yield f"SELECT a.v FROM {left} a JOIN {right} b ON a.v=b.v ORDER BY 1"


def seed():
    sql("etl", f"INSERT INTO {orders} VALUES (101), (102)")
    sql("bob", f"CREATE VIEW {view} SECURITY DEFINER AS SELECT v FROM {orders}")
    check(sql("alice", join) == [[101], [102]], "definer join")
    check(["orders"] in sql("alice", "SHOW TABLES FROM peruser.personal"), "visible orders")
    sql("alice", f"SHOW STATS FOR {orders}")
    snapshots = sql("alice", 'SELECT snapshot_id FROM peruser.personal."orders$snapshots"')
    check(len(snapshots) == 1, "first snapshot")
    sql("etl", f"INSERT INTO {orders} VALUES (103)")
    check(sql("alice", f"SELECT v FROM {orders} FOR VERSION AS OF {snapshots[0][0]} ORDER BY 1")
          == [[101], [102]], "historical selection")
    start = snapshots[0][0]
    newer = sql("alice", 'SELECT snapshot_id FROM peruser.personal."orders$snapshots" '
                         f"WHERE snapshot_id <> BIGINT '{start}'")
    check(len(newer) == 1, "second snapshot")
    end = newer[0][0]
    (root / "window.json").write_text(json.dumps([start, end]))
    sql("bob", "CREATE VIEW peruser.personal.changes_by_bob SECURITY DEFINER AS "
               "SELECT v FROM TABLE(peruser.system.table_changes('personal', 'orders', "
               f"BIGINT '{start}', BIGINT '{end}'))")
    for query in change_joins():
        check(sql("alice", query) == [[103]], "same window through both readers")
    sql("etl", f"CREATE MATERIALIZED VIEW peruser.personal.material AS SELECT v FROM {orders}",
        catalog="peruser")
    sql("etl", "REFRESH MATERIALIZED VIEW peruser.personal.material", catalog="peruser")
    check(sql("alice", "SELECT v FROM peruser.personal.material ORDER BY 1", catalog="peruser")
          == [[101], [102], [103]], "materialized read")
    for n in range(6):
        sql("etl", f"INSERT INTO shared.publicdata.vend VALUES ({n})")
    check(sql("alice", "SELECT v FROM shared.publicdata.vend ORDER BY 1")
          == [[n] for n in range(6)], "worker file access")


def views():
    step, name = phase.split("-", 1)
    ns = {"peruser": "personal", "shared": "publicdata",
          "stockuser": "stocka", "stockshared": "stockb"}[name]
    target = f"{name}.{ns}.chosen"
    select = f"SELECT n FROM {target}"
    replace = f"CREATE OR REPLACE VIEW {target} AS SELECT 2 AS n"

    def execute(query, denied=False, user="bob"):
        return sql(user, query, stock=name.startswith("stock"), denied=denied)

    if step == "create":
        execute(f"CREATE VIEW {target} AS SELECT 1 AS n", True)
    elif step == "old":
        check(execute(select, user="alice") == [[1]], "committed creation")
    elif step == "deny":
        execute(select, True, "alice")
        execute(replace, True)
    else:
        check(step == "replace" and execute(select, user="carol") == [[1]], "old definition")
        execute(replace)
        check(execute(select, user="alice") == [[2]], "replacement")


def files():
    refund = "peruser.personal.refunds"
    joined = f"SELECT a.v, b.amount FROM {orders} a JOIN {refund} b ON a.v=b.v"
    if phase == "files-seed":
        for value in [101, 102]:
            sql("etl", f"INSERT INTO {orders} VALUES ({value})")
        sql("etl", f"INSERT INTO {refund} VALUES (102,20)")
        sql("etl", "INSERT INTO shared.personal.batch VALUES (20)")
        sql("bob", f"CREATE VIEW {view} SECURITY DEFINER AS SELECT v FROM {orders}")
    elif phase == "files-join":
        for query in [joined, f"SELECT a.v, b.amount FROM {refund} b JOIN {orders} a ON a.v=b.v"]:
            check(sql("alice", query) == [[102, 20]], "cross-table join")
    elif phase == "files-revoke":
        sql("alice", joined, denied=True)
        check(sql("alice", f"SELECT v FROM {orders} ORDER BY v") == [[101], [102]], "independent orders")
    elif phase == "files-unavailable":
        sql("alice", joined, denied=True)
    elif phase == "files-replaced":
        sql("alice", f"SELECT v FROM {refund}", denied=True)
    elif phase == "files-definer":
        for query in [join, f"SELECT b.v FROM {view} a JOIN {orders} b ON a.v=b.v ORDER BY 1"]:
            check(sql("alice", query) == [[101], [102]], "same-table reader scopes")
    elif phase == "files-many":
        for catalog in ("shared", "bycredential"):
            check(sql("alice", joined.replace("peruser.", catalog + ".")) == [[102, 20]], "endpoint join")
    elif phase == "files-sets":
        sql("etl", "INSERT INTO shared.batchset.part_64 VALUES (65)")
        query = " UNION ALL ".join(f"SELECT v FROM shared.batchset.part_{i}" for i in range(65))
        check(sql("alice", query) == [[65]], "65 table grants")
    elif phase == "files-stage":
        sql("etl", "CREATE TABLE shared.personal.copied AS SELECT v FROM shared.personal.batch")
        check(sql("alice", "SELECT v FROM shared.personal.copied") == [[20]], "staged write")
        sql("etl", "CREATE TABLE shared.personal.unusable AS SELECT 1 AS v", denied=True)
        sql("etl", "CREATE TABLE shared.personal.local_only AS SELECT 1 AS v", denied=True)
        sql("etl", "CREATE TABLE shared.personal.empty (v bigint)", denied=True)
        sql("etl", "CREATE TABLE peruser.personal.empty (v bigint)", denied=True)
        sql("etl", "CREATE TABLE peruser.personal.no_stage AS SELECT 1 AS v", denied=True)
    elif phase == "files-restricted":
        sql("alice", "SELECT v FROM shared.personal.orders", denied=True)
    else:
        table, expected = {"files-root": ("orders", [[101], [102]]),
                           "files-prefix": ("refunds", [[102]]),
                           "files-inherit": ("batch", [[20]])}[phase]
        check(sql("alice", f"SELECT v FROM stockshared.personal.{table} ORDER BY v",
                  stock=True) == expected, "484 file provider")


if phase.startswith("explicit-"):
    from explicit_catalog_credentials import probe
    probe(root, phase.removeprefix("explicit-"), nova, sql, token, check)
elif phase.startswith("files-"):
    files()
elif phase in ("configure", "start", "stop", "seed"):
    globals()[phase]()
elif phase in ("alice", "bob"):
    sql("alice", join, denied=True)
    sql("alice", f"SELECT b.v FROM {view} a JOIN {orders} b ON a.v=b.v", denied=True)
    for query in change_joins():
        sql("alice", query, denied=True)
    if phase == "alice":
        check(["orders"] not in sql("alice", "SHOW TABLES FROM peruser.personal"), "listing")
        check(sql("alice", f"SELECT count(*) FROM {view}") == [[3]], "owner authorization")
    else:
        check(sql("alice", f"SELECT count(*) FROM {orders}") == [[3]], "reader authorization")
elif phase == "reject-write":
    sql("etl", f"INSERT INTO {orders} VALUES (104)", denied=True)
elif phase == "read-back":
    check(sql("alice", join) == [[101], [102], [103]], "commit refusal")
else:
    views()
