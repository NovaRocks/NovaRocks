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

"""Check effective readers with disposable inputs, never export their values."""
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
import os
from pathlib import Path
import shutil
import ssl
import subprocess
import tempfile
from urllib.parse import quote_plus, urlsplit
import uuid


def official(root, port, client, key, value, jwt, check):
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        directory = Path(tmp)
        shutil.copyfile(root / "ca.pem", directory / "ca.pem")
        image = (root / "image").read_text()

        def execute(entry, *args, success=True):
            name = "nr-extra-" + uuid.uuid4().hex
            command = ["docker", "run", "--name", name, "--rm", "--pull=never",
                       "--network", "host", "--user", str(os.getuid()),
                       "--mount", f"type=bind,src={directory},dst=/probe,readonly",
                       "--env", "TRINO_CONFIG=/probe/cli.properties", "--entrypoint", entry, image]
            try:
                result = subprocess.run([*command, *args], timeout=90, capture_output=True)
            finally:
                subprocess.run(["docker", "rm", "-fv", name], capture_output=True, timeout=30)
                names = subprocess.check_output(["docker", "ps", "-a", "--format", "{{.Names}}"],
                                                timeout=30).decode().splitlines()
                check(name not in names, "client remained")
            check((result.returncode == 0) == success, "official client exit")
            for marker in (value, jwt):
                check(marker.encode() not in result.stdout + result.stderr, "client disclosure")
            return result.stdout.decode().strip()

        if client == "cli":
            config = directory / "cli.properties"
            config.write_text(f"access-token={jwt}\nextra-credential={key}={value}\n")
            args = ["--server", f"https://127.0.0.1:{port}", "--user", "alice",
                    "--truststore-path", "/probe/ca.pem", "--output-format", "TSV",
                    "--execute", "SELECT v FROM peruser.personal.orders ORDER BY v"]
            check(execute("/usr/bin/trino", *args).splitlines() == ["101", "102"], "CLI rows")
            config.write_text(f"access-token={jwt}\n")
            for bad in [["a="], ["a=x", "a=y"], ["a=with space"], ["a=ñ"]]:
                flags = [part for item in bad for part in ("--extra-credential", item)]
                execute("/usr/bin/trino", *args, *flags, success=False)
        else:
            (directory / "jwt").write_text(jwt)
            (directory / "input").write_text(f"{key}:{value}")
            shutil.copyfile(root / "driver.jar", directory / "driver.jar")
            java = "CatalogCredentialsProbe.java"
            shutil.copyfile(Path(__file__).with_name(java), directory / java)
            check(execute("java", "--class-path", "/probe/driver.jar", "/probe/" + java,
                          str(port)) == "ok", "JDBC rows")


def transport(root, port, jwt, check):
    for stock in (False, True):
        target = json.loads((root / "reference.json").read_text())["port"] if stock else port

        def request(method, path, extra, authenticated=True):
            headers = {"X-Trino-User": "blocked", "X-Trino-Original-User": "alice",
                       "X-Trino-Client-Capabilities": "SESSION_AUTHORIZATION"}
            if method == "POST":
                headers["X-Trino-Extra-Credential"] = extra
            if stock:
                conn = http.client.HTTPConnection("127.0.0.1", target, timeout=30)
            else:
                if authenticated:
                    headers["Authorization"] = "Bearer " + jwt
                tls = ssl.create_default_context(cafile=str(root / "ca.pem"))
                conn = http.client.HTTPSConnection("127.0.0.1", target, timeout=30, context=tls)
            try:
                conn.request(method, path, b"SELECT 1" if method == "POST" else None, headers)
                response = conn.getresponse()
                return response.status, response.read()
            finally:
                conn.close()

        submit = "/v1/statement"
        if not stock:
            check(request("POST", submit, "a=%", False)[0] == 401, "authentication priority")
        check(request("POST", submit, "a=%")[0] == 400, "malformed extra before denial")
        status, data = request("POST", submit, "a=%FF")
        check(status == 200, "proxy transport")
        page = json.loads(data)
        check(page["stats"]["state"] == ("QUEUED" if stock else "FAILED"), "first proxy page")
        while page.get("nextUri"):
            uri = urlsplit(page["nextUri"])
            check(stock and uri.port == target, "unexpected proxy continuation")
            status, data = request("GET", uri.path + ("?" + uri.query if uri.query else ""), "")
            check(status == 200, "proxy continuation")
            page = json.loads(data)
        check(page["error"]["errorName"] == "PERMISSION_DENIED", "proxy refusal")


def probe(root, phase, port, sql, token, check):
    inputs = json.loads((root / "explicit.json").read_text())
    east, west = ["token=" + inputs[k] for k in ("east", "west")]
    credential = "credential=" + quote_plus(inputs["client"])
    urn = "urn:ietf:params:oauth:token-type:"
    typed = [f"{urn}{key}_token={inputs[key]}" for key in ("id", "access")]
    markers = tuple(inputs.values())
    step, _, name = phase.partition("-")
    stock = name.startswith("stock")
    orders = f"{name}.personal.orders"
    notes = f"{name}.personal.east_notes"
    rows = [[101], [102]]

    def execute(statement, extra=None, denied=False, user="alice"):
        return sql(user, statement, extra=extra, stock=stock, denied=denied, markers=markers)

    def read(table, extra=None, denied=False, expected=rows):
        data = execute(f"SELECT v FROM {table} ORDER BY 1", extra, denied)
        if not denied:
            check(data == expected, "unexpected orders")

    if step == "transport":
        transport(root, port, token("alice"), check)
        for reference in (True, False):
            check(sql("alice", "SELECT 1", stock=reference, extra="=,key=,bad=%FF") == [[1]],
                  "unused keys")
    elif step == "seed":
        execute("INSERT INTO peruser.personal.orders VALUES (101), (102)", east)
        execute("INSERT INTO peruser.personal.east_notes VALUES (101), (102)", east)
        for catalog in ("peruser", "cacheduser", "stockuser", "stockcacheduser"):
            for view, owner, table, mode in (("other", "alice", "east_notes", "DEFINER"),
                                             ("same", "alice", "orders", "DEFINER"),
                                             ("bob_view", "bob", "orders", "DEFINER"),
                                             ("nested", "alice", "bob_view", "INVOKER")):
                prefix = f"{catalog}.personal."
                sql(owner, f"CREATE VIEW {prefix}{view}_{catalog} SECURITY {mode} AS SELECT v "
                    f"FROM {prefix}{table}" + (f"_{catalog}" if table == "bob_view" else ""),
                    stock=catalog.startswith("stock"), markers=markers)
    elif step == "anonymous":
        read(orders, east)
    elif step == "materialized":
        def mv(statement, reader, extra):
            return sql(reader, statement, extra=extra, catalog="peruser", markers=markers)
        view = "peruser.personal.explicit_mv"
        mv(f"CREATE MATERIALIZED VIEW {view} AS SELECT v FROM peruser.personal.orders",
           "etl", east)
        mv(f"REFRESH MATERIALIZED VIEW {view}", "etl", east)
        check(mv(f"SELECT v FROM {view} ORDER BY 1", "alice", west) == rows, "stored rows")
    elif step == "matrix":
        for extra in (None, west, east, f"{west},{east}", f"{east},{credential}",
                      credential, *typed, "unselected=value"):
            read(orders, extra)
        read(orders, "token=unissued," + credential, denied=True)
        read(notes, f"{east},{west}", denied=True)
        read(notes, f"{west},{east}")
        read(notes, east + "," + credential)
        execute(f"SHOW STATS FOR {orders}", east)
        check(["orders"] in execute(f"SHOW TABLES FROM {name}.personal", east), "listing")
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(read, notes, extra, extra == west)
                       for extra in (east, west, west, east)]
            for future in futures:
                future.result()
        read(("stockshared" if stock else "shared") + ".personal.orders", east)
    elif step == "conflict":
        read(orders, f"{east},{urn}jwt=conflict", denied=True)
    elif step in ("first", "last", "refuse"):
        refused = step == "refuse"
        if refused:
            step, name = name.split("-", 1)
            orders = f"{name}.personal.orders"
        for view in (["same"] if refused else ["other", "same", "nested"]):
            sources = [orders, f"{name}.personal.{view}_{name}"]
            if step == "last":
                sources.reverse()
            joined = f"{sources[0]} a JOIN {sources[1]} b ON a.v = b.v"
            data = execute(f"SELECT a.v FROM {joined} ORDER BY 1", east, refused)
            if not refused:
                check(data == rows, "mixed readers")
    elif step in ("cli", "jdbc"):
        official(root, port, step, "token" if name == "east" else "credential",
                 inputs[name], token("alice"), check)
    elif phase == "cross":
        check(execute("SELECT a.v FROM peruser.personal.orders a JOIN "
                      "cacheduser.personal.east_notes b ON a.v=b.v ORDER BY 1", east) == rows,
              "independent catalogs")
        check(execute("SELECT current_user, v FROM peruser.personal.orders ORDER BY v",
                      east, user="bob") == [["bob", 101], ["bob", 102]], "SQL user change")
    elif phase == "independent":
        read("loaduser.personal.orders", "unselected=ok")
    elif phase == "stockfileuser":
        check(sql("alice", "SELECT v FROM stockfileuser.personal.orders ORDER BY 1",
                  stock=True, extra=east, markers=markers) == rows, "reference storage")
    elif phase in ("endpoint", "reject-get", "fe-only"):
        read("endpoint.personal.orders", east, denied=phase != "endpoint")
    elif phase == "stage":
        execute("CREATE TABLE endpoint.personal.missing_endpoint AS SELECT 1 AS v",
                east, denied=True)
    elif phase == "delegation":
        read("loaduser.personal.orders", east, denied=True)
    elif phase == "reject-write":
        execute("INSERT INTO peruser.personal.orders VALUES (103)", east, denied=True)
    elif phase == "verify-write":
        read("peruser.personal.orders", east)
        read("peruser.personal.orders")
    else:
        raise AssertionError("Unknown credential phase")
