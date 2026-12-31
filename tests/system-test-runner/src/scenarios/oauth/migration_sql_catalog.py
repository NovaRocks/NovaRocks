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

"""Exercise both installations without exporting headers or driver diagnostics."""
import json
import os
from pathlib import Path
import socket
import sys
import tempfile
import time
import traceback
from urllib.parse import urlsplit

from clients import Probe, check, cleanup, configure, docker, edge, request
from idp import read, token, write


def prepare(directory):
    configure(directory, "local")
    # Probe's client containers join the loopback network of the catalog
    # proxies. TLS still checks auth.test and the private CA on every hop.
    write(directory / "lake.json", {"network": "host"})
    (directory / "groups").write_text(
        "east:alice\nreports:reporter\nanalysis:analyst\nobservers:monitor\nloaders:etl\n")
    write(directory / "rules.json", {
        "principals": [
            dict(principal="monitor(@example[.]com)?", user="monitor", allow=True),
            dict(principal="proxy@example[.]com", user="proxy|alice|reporter|admin", allow=True),
            dict(principal="alice@example[.]com", user="alice|reporter|analyst", allow=True),
            dict(principal="bob@example[.]com", user="bob", allow=True),
            dict(principal="etl@example[.]com", user="etl", allow=True),
        ],
        "impersonation": [
            dict(original_user="proxy", new_user="alice", allow=True),
            dict(original_user="alice", new_user="reporter|analyst", allow=True),
        ],
        "schemas": [dict(user="monitor", owner=True)],
        "tables": [
            dict(user="monitor", privileges=["SELECT", "GRANT_SELECT", "INSERT", "DELETE",
                                             "UPDATE", "OWNERSHIP"]),
            dict(group="east", table="orders", privileges=["SELECT"], filter="region = 'east'"),
            dict(group="reports", table="orders", privileges=["SELECT"],
                 columns=[dict(name="amount", mask="CAST(NULL AS BIGINT)")]),
            dict(user="alice|reporter", table="east_notes", privileges=["SELECT"]),
            dict(user="bob", table="orders", privileges=["SELECT"]),
            dict(group="loaders", table="orders", privileges=["SELECT", "INSERT"]),
            dict(catalog="system", privileges=["SELECT"]),
        ],
        "queries": [dict(user="monitor", allow=["execute", "view", "kill"]), dict(allow=["execute"])],
        "system_information": [dict(user="monitor", allow=["read"])],
    })
    write(directory / "resources.json", {
        "rootGroups": [dict(name=name, hardConcurrencyLimit=4, maxQueued=4, softMemoryLimit="100%")
                       for name in ("east", "reports", "other")],
        "selectors": [dict(userGroup="east", group="east"), dict(userGroup="reports", group="reports"),
                      dict(group="other")],
    })


def start_reference(probe):
    directory = probe.directory
    mount = directory / "reference"
    mount.mkdir()
    for name in ("server.pem", "groups", "rules.json", "internal.secret", "server.secret", "resources.json"):
        (mount / name).write_bytes((directory / name).read_bytes())
    for name, fields in read(directory / "stock.json").items():
        (mount / (name + ".properties")).write_text("".join(f"{k}={v}\n" for k, v in fields.items()))
    with socket.socket() as http, socket.socket() as https:
        http.bind(("127.0.0.1", 0))
        https.bind(("127.0.0.1", 0))
        plain = http.getsockname()[1]
        port = https.getsockname()[1]
    properties = read(directory / "properties.json")
    properties.update({
        "coordinator": "true",
        "node-scheduler.include-coordinator": "true",
        "node.bind-ip": "127.0.0.1",
        "node.internal-address": "127.0.0.1",
        "discovery.uri": f"http://127.0.0.1:{plain}",
        "http-server.http.port": plain,
        "http-server.https.enabled": "true",
        "http-server.https.port": port,
        "http-server.https.keystore.path": "/probe/server.pem",
        "http-server.authentication.allow-insecure-over-http": "false",
        "internal-communication.shared-secret": "$" + "{ENV:INTERNAL_SECRET}",
        "web-ui.enabled": "false",
    })
    (mount / "config").write_text("".join(f"{k}={v}\n" for k, v in properties.items()))
    mount.chmod(0o755)
    for path in mount.iterdir():
        path.chmod(0o444)
    boot = """cp -R /etc/trino /tmp/migration
cd /tmp/migration
rm -rf catalog
mkdir catalog
cp /probe/*.properties catalog/
cp /probe/config config.properties
printf 'group-provider.name=file\\nfile.group-file=/probe/groups\\n' > group-provider.properties
printf 'access-control.name=file\\nsecurity.config-file=/probe/rules.json\\n' > access-control.properties
printf 'resource-groups.configuration-manager=file\\nresource-groups.config-file=/probe/resources.json\\n' > resource-groups.properties
export INTERNAL_SECRET=$(cat /probe/internal.secret)
export SQL_OAUTH_CLIENT_SECRET=$(cat /probe/server.secret)
cd /usr/lib/trino
exec bin/launcher run --etc-dir /tmp/migration"""
    cid = docker(*probe.run_args, "--log-driver=none", "-d", "--entrypoint", "/bin/bash",
                 "--mount", f"type=bind,src={mount},dst=/probe,readonly",
                 probe.image, "-ec", boot).stdout.decode().strip()
    while docker("inspect", "-f", "{{.State.Running}}", cid).stdout.strip() == b"true":
        try:
            status, _, data = request(directory, port, "GET", "/v1/info")
            if status == 200 and json.loads(data)["starting"] is False:
                check(json.loads(data)["nodeVersion"]["version"] == "484", "reference version")
                (directory / "reference-port").write_text(str(port))
                return
        except OSError:
            pass
        time.sleep(0.5)
    raise AssertionError("reference start")


def submit(probe, user, sql, failure=False):
    login = token(probe.directory, "first", user=user)
    response = probe.request("POST", bearer=login, sql=sql, headers={"X-Trino-User": user})
    rows = []
    while True:
        code, _, data = response
        check(code == 200, "SQL transport")
        page = json.loads(data)
        rows.extend(page.get("data") or [])
        if not page.get("nextUri"):
            break
        uri = urlsplit(page["nextUri"])
        response = probe.request("GET", uri.path + ("?" + uri.query if uri.query else ""), login)
    if failure is None:
        check(page["stats"]["state"] in ("FAILED", "FINISHED"), "missing write outcome")
        probe.report["client_after_503"] = "error" if page.get("error") else "success"
    else:
        check(bool(page.get("error")) == failure, "SQL outcome")
    probe.report.setdefault("statements", []).append(
        dict(user=user, query=page["id"], state=page["stats"]["state"], rowCount=len(rows)))
    return rows


def command(probe, origin, schema, mode, files):
    private = probe.directory
    root = files["login"].parent
    files["login"].write_text(token(private, "first", user="alice" if mode.startswith("repeat-") else "proxy"))
    if mode == "cli":
        files.update({"cli.properties": root / "cli.properties", "batch.sql": root / "batch.sql"})
        files["cli.properties"].write_text("access-token=" + files["login"].read_text() + "\n")
        who = "SELECT current_user, array_join(current_groups(), ',')"
        listing = "SHOW TABLES FROM " + schema
        amounts = "SELECT order_id, coalesce(amount, -1) FROM " + schema + ".orders ORDER BY order_id"
        commands = [who, listing, amounts, "SET SESSION AUTHORIZATION 'reporter'", who, listing, amounts,
                    "SET SESSION AUTHORIZATION 'admin'", who, "RESET SESSION AUTHORIZATION", who, listing, amounts]
        files["batch.sql"].write_text(";\n".join(commands) + ";\n")
        return "/bin/sh", ["-ec", 'export TRINO_CONFIG=/probe/cli.properties; exec /usr/bin/trino "$@"', "trino",
                           "--server", origin, "--user", "proxy", "--session-user", "alice",
                           "--truststore-path", "/probe/ca.pem", "--output-format", "CSV",
                           "--file", "/probe/batch.sql", "--ignore-errors"]
    files.update({"driver.jar": probe.jar,
                  "MigrationSqlCatalog.java": Path(__file__).with_name("MigrationSqlCatalog.java").resolve()})
    if mode in ("east", "west"):
        files["grant"] = root / "grant"
        files["grant"].write_text(read(private / "explicit.json")[int(mode == "west")])
    return "java", ["--class-path", "/probe/driver.jar", "/probe/MigrationSqlCatalog.java",
                    urlsplit(origin).netloc, schema, mode]


def driver(probe, schema, mode):
    requests = []

    def observe(method, path, headers, body):
        if method == "POST":
            fields = {k.lower(): v for k, v in headers.items()}
            entry = dict(user=fields.get("x-trino-user"), original=fields.get("x-trino-original-user"),
                         extra=bool(fields.get("x-trino-extra-credential")))
            requests.append(entry)

            def received(status, _, data):
                check(status == 200, "statement registration")
                entry["query"] = json.loads(data)["id"]

            return received

    probe.calls = []
    probe.observe = observe
    with tempfile.TemporaryDirectory(dir=probe.directory) as tmp, edge(probe) as origin:
        files = {"ca.pem": probe.directory / "ca.pem", "login": Path(tmp) / "login"}
        entry, args = command(probe, origin, schema, mode, files)
        mounts = [arg for name, source in files.items()
                  for arg in ("--mount", f"type=bind,src={source},dst=/probe/{name},readonly")]
        proc = docker(*probe.run_args, "--rm", "--log-driver=none", "--user", str(os.getuid()),
                      *mounts, "--entrypoint", entry, probe.image, *args, required=False)
    probe.report[mode] = dict(exit=proc.returncode, requests=requests)
    check(not probe.leaked and all(c["method"] != "error" for c in probe.calls), "edge failure")
    if mode == "cli":
        check(proc.returncode == 1, "CLI failure exit")
        failures = [line for line in proc.stderr.splitlines() if b"failed:" in line.lower()]
        check(len(failures) == 1 and b"Access Denied" in failures[0], "unexpected CLI failures")
        alice = [b'"alice","east"', b'"east_notes"', b'"orders"', b'"101","80"']
        reporter = [b'"reporter","reports"']
        tables = [b'"east_notes"', b'"orders"'] if schema.startswith("shared.") else [b'"orders"']
        expected = alice + reporter + tables + [b'"101","-1"', b'"102","-1"'] + reporter + alice
        check([row for row in proc.stdout.splitlines() if row.startswith(b'"')] == expected, "CLI results")
    else:
        check(proc.returncode == 0 and b"JDBC_OK" in proc.stdout, "JDBC outcomes")
        check([c["status"] for c in probe.calls if c["method"] == "HEAD"] == [200], "JDBC validation")
    check(all("query" in r for r in requests) and len({r["query"] for r in requests}) == len(requests),
          "missing or repeated query")
    if not mode.startswith("repeat-"):
        check([r["user"] for r in requests] == ["alice"] * 4 + ["reporter"] * 6 + ["alice"] * 3,
              "effective driver user")
        check(all(r["original"] == "alice" and r["extra"] == (mode in ("east", "west")) for r in requests),
              "driver changed the original identity or grant")
        # One read after the batch sees the registrations of the actual
        # statements, including the rejected SET, before history eviction.
        ids = ", ".join("'" + r["query"].replace("'", "''") + "'" for r in requests)
        history = submit(probe, "monitor",
                         'SELECT query_id, "user", resource_group_id, state FROM system.runtime.queries '
                         f'WHERE query_id IN ({ids})')
        observed = {row[0]: row[1:] for row in history}
        for index, item in enumerate(requests):
            user = item["user"]
            group = "reports" if user == "reporter" else "east"
            actual = observed.get(item["query"])
            check(actual == [user, [group], "FAILED" if index == 7 else "FINISHED"],
                  "statement registration, owner, resource group or denial")
            item.update(owner=actual[0], group=actual[1], state=actual[2])


def exercise(probe, phase):
    side, stage = phase.split("-", 1)
    probe.nova = side == "candidate"
    if not probe.nova:
        if stage == "seed":
            start_reference(probe)
        probe.port = int((probe.directory / "reference-port").read_text())
    namespace = "sales" if probe.nova else "sales_reference"
    seed = "localuser." + namespace
    orders = "lake." + namespace + ".orders"
    read_orders = "SELECT order_id, amount FROM " + orders + " ORDER BY order_id"
    initial = [[101, 80], [102, 120]]
    if stage == "seed":
        version = docker(*probe.run_args, "--rm", "--entrypoint", "/usr/bin/trino", probe.image, "--version")
        check(b"484" in version.stdout, "client version")
        probe.report["client_version"] = "484"
        submit(probe, "monitor", "CREATE SCHEMA " + seed)
        submit(probe, "monitor", f"CREATE TABLE {seed}.orders (order_id BIGINT, region VARCHAR, amount BIGINT)")
        submit(probe, "monitor", f"INSERT INTO {seed}.orders VALUES (101, 'east', 80), (102, 'west', 120)")
        submit(probe, "monitor", f"CREATE TABLE {seed}.east_notes (note VARCHAR)")
        for mode in ("repeat-user", "repeat-session", "repeat-omitted"):
            driver(probe, "lake." + namespace, mode)
    elif stage == "auth":
        login = token(probe.directory, "first", user="etl", exp=1)
        status, headers, _ = probe.request("POST", bearer=login,
                                            sql=f"INSERT INTO {orders} VALUES (103, 'east', 40)",
                                            headers={"X-Trino-User": "etl"})
        check(status == 401 and "WWW-Authenticate" in headers, "expired login reached SQL")
        probe.report["status"] = status
    elif stage == "bob":
        submit(probe, "bob", read_orders, failure=True)
        check(submit(probe, "bob", read_orders.replace("lake.", "shared.")) == initial, "shared read")
    elif stage in ("deny", "write"):
        check(submit(probe, "etl", read_orders) == initial, "ETL input")
        submit(probe, "etl", f"INSERT INTO {orders} VALUES (103, 'east', 40)", failure=stage == "deny")
        expected = initial if stage == "deny" else initial + [[103, 40]]
        check(submit(probe, "monitor", read_orders.replace("lake.", "localuser.")) == expected, "ETL readback")
    elif stage == "lost":
        # No client retry. Inspect the independent copy after the proxy has
        # discarded the successful publication response.
        scratch = namespace + "_lost"
        source = f"localuser.{scratch}.orders"
        submit(probe, "monitor", "CREATE SCHEMA localuser." + scratch)
        submit(probe, "monitor", f"CREATE TABLE {source} (order_id BIGINT, region VARCHAR, amount BIGINT)")
        submit(probe, "monitor", f"INSERT INTO {source} VALUES (101, 'east', 80), (102, 'west', 120)")
        submit(probe, "etl", f"INSERT INTO shared.{scratch}.orders VALUES (103, 'east', 40)", failure=None)
        rows = submit(probe, "monitor", f"SELECT order_id, amount FROM {source} ORDER BY order_id")
        check(rows == initial + [[103, 40]], "response loss publication effects")
        probe.report["independent_read"] = rows
        submit(probe, "monitor", f"DROP TABLE {source}")
        submit(probe, "monitor", "DROP SCHEMA localuser." + scratch)
    elif stage == "drop":
        for name in ("orders", "east_notes"):
            submit(probe, "monitor", f"DROP TABLE {seed}.{name}")
        submit(probe, "monitor", "DROP SCHEMA " + seed)
    else:
        catalog, mode = stage.split("-")
        driver(probe, catalog + "." + namespace, mode)


def main(directory, root, phase, port):
    os.umask(0o077)
    report = dict(phase=phase, passed=False)
    try:
        if phase == "configure":
            prepare(directory)
        elif phase == "cleanup":
            cleanup(directory)
        else:
            probe = Probe(directory, root, phase, int(port), report)
            probe.run_args = ["run", "--pull=never", "--network", "host",
                              "--label", (directory / "label").read_text(),
                              "--add-host", "auth.test:127.0.0.1"]
            exercise(probe, phase)
        report["passed"] = True
    except Exception as error:
        report["failure"] = type(error).__name__
        report["lines"] = [frame.lineno for frame in traceback.extract_tb(error.__traceback__)
                           if Path(frame.filename).parent == Path(__file__).parent]
        raise SystemExit(1) from None
    finally:
        write(root / f"migration-{phase}.json", report)


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]), *sys.argv[3:])
