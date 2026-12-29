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

"""Read-only management, two independent remote policies and local Iceberg refresh."""
from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
import hashlib
import json
import os
from pathlib import Path
import ssl
import subprocess
import threading
import time

from client import Client, access, check, table, wait_for


def serve(p):
    from probe import plugin, write

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            source = self.server.source
            with (p.files / "requests").open("a") as log:
                print(source, file=log)
            if (p.files / ("hold-" + source)).exists():
                wait_for(lambda: not (p.files / ("hold-" + source)).exists(), "release rules")
            if (p.files / ("fail-" + source)).exists():
                self.send_error(503)
                return
            content = (p.files / (source + ".json")).read_bytes()
            if self.path == "/invalid":
                content = b'{"missing":{}}'
            if self.path == "/catalog":
                with (p.files / "catalog-requests").open("a") as log:
                    print(source, file=log)
                content = (p.files / "catalog.json").read_bytes()
            self.send_response(200)
            self.send_header("Content-Length", str(len(content)))
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(content)

    servers = []
    try:
        for source in ("http", "https"):
            server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
            server.source = source
            if source == "https":
                context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
                context.load_cert_chain(p.files / "server.pem")
                server.socket = context.wrap_socket(server.socket, server_side=True)
            (p.files / (source + ".json")).write_bytes((p.files / "system.json").read_bytes())
            plugin(p.files, source, f"{source}://127.0.0.1:{server.server_port}/rules")
            threading.Thread(target=server.serve_forever, daemon=True).start()
            servers.append(server)
        write(p.files / "servers.json", {s.source: s.server_port for s in servers})
        threading.Event().wait()
    except KeyboardInterrupt:
        pass
    finally:
        for server in servers:
            server.shutdown()
            server.server_close()


def sources(p):
    from probe import write
    counts = (p.files / "requests").read_text().splitlines()
    check(all(counts.count(k) >= 4 for k in ("http", "https")), "each role loads both policies")
    loads = (p.files / "catalog-requests").read_text().splitlines()
    check(loads == ["https"], "catalog FILE must load only on the FE")
    p.log(system_loads=counts, catalog_loads=loads)
    p.nova.sql("CREATE SCHEMA lake.sources")
    p.nova.sql("CREATE TABLE lake.sources.sample AS SELECT 7 AS id")
    p.nova.expect("SELECT id FROM lake.sources.sample", [[7]])
    p.policy(catalog=access())
    p.nova.denied("SELECT id FROM lake.sources.sample")
    p.policy()
    p.nova.expect("SELECT id FROM lake.sources.sample", [[7]])
    for role in p.roles:
        actor = Client(p, "nova", role["ready"]["http_port"])
        for path in ["/metrics"] + (["/novarocks/v1/workers"] if role == p.roles[0] else []):
            actor.status("GET", path, 401, anonymous=True)
            actor.status("GET", path, 403)
            actor.as_user("novarocks-test").status("GET", path, 200)
        actor.status("GET", "/v1/info", 200, anonymous=True)
    for name in ("https", "http"):
        rule = p.files / (name + ".json")
        good = json.loads(rule.read_text())
        write(rule, {"rules": {"queries": []}})
        time.sleep(.15)
        p.nova.denied("SELECT 1")
        write(rule, good)
        time.sleep(.15)
        p.nova.expect("SELECT 1", [[1]])
        fail = p.files / ("fail-" + name)
        fail.touch()
        time.sleep(.15)
        p.nova.submit("SHOW CATALOGS", status=503)
        fail.unlink()
        time.sleep(.15)
        p.nova.expect("SELECT 1", [[1]])
    page = p.nova.submit("SELECT 1")
    old = p.nova.submit("SELECT 2")
    time.sleep(.15)
    hold = p.files / "hold-http"
    hold.touch()
    count = lambda: (p.files / "requests").read_text().splitlines().count("http")
    before = count()
    with ThreadPoolExecutor(max_workers=3) as pool:
        try:
            jobs = [pool.submit(p.nova.finish, page),
                    pool.submit(p.nova.detail, old[0], 200),
                    pool.submit(p.nova.status, "GET", "/metrics", 403)]
            wait_for(lambda: count() > before, "expired source was not requested")
            p.nova.status("GET", "/v1/info", 200, anonymous=True)
            p.nova.status("HEAD", old[0]["nextUri"], 200)
            check(count() == before + 1 and all(not job.done() for job in jobs),
                  "refresh waiters failed to share the in-flight request")
        finally:
            hold.unlink(missing_ok=True)
        for job in jobs:
            job.result()
    p.nova.finish(old)


def invalid(p):
    root = p.files / "invalid"
    root.mkdir()
    (root / "node.properties").write_text(f"node.environment=g2\nnode.id=invalid\n"
        f"node.internal-address=127.0.0.1\nnode.bind-ip=127.0.0.1\nnode.data-dir={root}\n")
    (root / "config.properties").write_text("coordinator=true\nhttp-server.http.port=0\n"
        "internal-communication.shared-secret=0123456789abcdef0123456789abcdef\n")
    (root / "novarocks.properties").write_text("")
    (root / "access-control.properties").write_text(
        f"access-control.name=file\nsecurity.config-file={root}/rules.json\nsecurity.json-pointer=/rules\n")
    binary = json.loads((p.files / "reference.json").read_text())["binary"]
    env = dict(os.environ, SSL_CERT_FILE=str(p.files / "ca.pem"),
               AUTH_S3_KEY=p.fixture["access"], AUTH_S3_SECRET=p.fixture["secret"])

    def rejected(case, reason):
        out = subprocess.run([binary, "run", "--etc-dir", root],
                             env=env, capture_output=True, timeout=30)
        output = out.stderr + out.stdout
        p.log(invalid=case, exit=out.returncode, cause=reason.decode() if reason in output else None)
        check(out.returncode != 0 and reason in output, "unexpected startup outcome " + case)

    for rules in [{"filter": False}, {"columns": [{"name": "secret", "mask": 0}]}]:
        (root / "rules.json").write_text(json.dumps(
            {"rules": {"tables": [dict(privileges=["SELECT"], **rules)]}}))
        rejected(next(iter(rules)), b"system access control")
    plugin_file = root / "access-control.properties"
    endpoints = json.loads((p.files / "servers.json").read_text())
    invalid_urls = {proto: f"{proto}://127.0.0.1:{port}/invalid"
                    for proto, port in endpoints.items()}
    for name, url in invalid_urls.items():
        plugin_file.write_text(f"access-control.name=file\nsecurity.config-file={url}\n"
                               "security.json-pointer=/rules\nsecurity.refresh-period=100ms\n")
        rejected("system-" + name, b"system access control")
    plugin_file.unlink()
    base = (Path(p.roles[0]["ready"]["etc_dir"]) / "catalog/lake.properties").read_text()
    catalog = root / "catalog/lake.properties"
    catalog.parent.mkdir()
    catalog.write_text(base + "\niceberg.security=SYSTEM\n")
    rejected("SYSTEM", b"iceberg.security")
    (root / "rules.json").write_text(json.dumps(
        {"rules": {"tables": [{"privileges": ["SELECT"], "filter_environment": {"user": 1}}]}}))
    for name, url in dict(local=root / "rules.json", **invalid_urls).items():
        catalog.write_text(base + f"\niceberg.security=FILE\nsecurity.config-file={url}\n"
                           "security.json-pointer=/rules\nsecurity.refresh-period=100ms\n")
        rejected("catalog-" + name, b"access control for catalog lake")


def declarations(p):
    configs = [(Path(item["ready"]["etc_dir"]) / "catalog/lake.properties").read_bytes()
               for item in p.roles]
    check(len(configs) == 4 and len(set(configs)) == 1, "unequal role catalog declarations")
    check(b"iceberg.security=FILE" in configs[0], "missing connector FILE")
    digest = hashlib.sha256(configs[0]).hexdigest()
    p.log(role_declarations=digest)
    return digest


def run(p):
    if p.stage == "sources":
        sources(p)
        return
    if p.stage == "read-only":
        for c in p.clients:
            c.expect("SELECT 1", [[1]])
            c.denied("CREATE SCHEMA lake.forbidden")
        invalid(p)
        return
    before = declarations(p)
    stock = p.clients[1]
    stock.sql("SHOW SCHEMAS FROM lake", "GENERIC_INTERNAL_ERROR")
    from stock import install
    install(p.stock, "catalog", p.files / "catalog.json")
    time.sleep(.15)
    stock.sql("SHOW SCHEMAS FROM lake")
    admin = p.nova.as_user("admin")
    admin.sql("CREATE SCHEMA lake.sales")
    admin.sql("CREATE TABLE lake.sales.orders AS SELECT 42 AS amount")
    for c in p.clients:
        c.sql("PREPARE amount_query FROM SELECT amount FROM lake.sales.orders")
        headers = {"X-Trino-Prepared-Statement": c.changes["x-trino-added-prepare"]}
        c.expect("EXECUTE amount_query", [[42]], headers)
        initial = c.submit("SELECT amount FROM lake.sales.orders")
        _, first, _ = c.request("GET", initial[0]["nextUri"])
        # The access checks belong to the analysis, which ends with planning.
        analyzing = ("QUEUED", "WAITING_FOR_RESOURCES", "PLANNING")
        while first.get("nextUri") and (first.get("stats") or {}).get("state") in analyzing:
            _, first, _ = c.request("GET", first["nextUri"])
        p.policy(catalog=access(table(denied=["amount"])))
        c.denied("EXECUTE amount_query", headers)
        check(c.finish((first, {})) == [[42]], "old result changed")
        p.policy()
        c.expect("EXECUTE amount_query", [[42]], headers)
    path = p.files / "catalog.json"
    path.write_text('{"missing":{}}')
    time.sleep(.15)
    p.nova.sql("SELECT amount FROM lake.sales.orders", "GENERIC_INTERNAL_ERROR")
    p.policy()
    p.nova.expect("SELECT amount FROM lake.sales.orders", [[42]])
    check(declarations(p) == before, "rules changed the role catalog declaration")
