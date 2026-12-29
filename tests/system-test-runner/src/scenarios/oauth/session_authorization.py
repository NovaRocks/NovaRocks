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

"""Exercise SQL session state with stock drivers and independent HTTP requests."""
import json
import os
from pathlib import Path
import tempfile
from urllib.parse import urlsplit

from clients import PATH, check, docker
from idp import token, write

SET = "SET SESSION AUTHORIZATION"
RESET = "RESET SESSION AUTHORIZATION"
WHO = "SELECT current_user, array_join(current_groups(), ',')"
SWITCH = SET + " 'reporter'"
DENIED = SET + " admin"
CHANGE_HEADERS = ("X-Trino-Set-Authorization-User", "X-Trino-Set-Original-Roles",
                  "X-Trino-Reset-Authorization-User")
PRIVILEGES = ["SELECT", "GRANT_SELECT", "INSERT", "DELETE", "UPDATE", "OWNERSHIP"]


def configure(directory, root):
    # JWT authentication makes no calls to the fixture issuer.
    (root / "provider.jsonl").touch()
    write(directory / "properties.json", {
        "http-server.authentication.type": "JWT",
        "http-server.authentication.jwt.key-file": str(directory / "monitor.pem"),
    })
    (directory / "groups").write_text("east:alice\nreports:reporter\nanalysis:analyst\nobservers:monitor\n")
    write(directory / "rules.json", {
        "principals": [
            dict(principal="monitor", user="monitor", allow=True),
            dict(principal="proxy", user="proxy|alice|reporter|admin|analyst", allow=True),
            dict(principal="alice", user="alice|reporter|analyst", allow=True),
        ],
        "impersonation": [
            dict(original_user="proxy", new_user="alice", allow=True),
            dict(original_user="alice", new_user="reporter|analyst", allow=True),
        ],
        "tables": [
            dict(user="monitor", privileges=PRIVILEGES),
            dict(group="east", table="orders", privileges=["SELECT"], filter="region = 'east'"),
            dict(group="reports", table="orders", privileges=["SELECT"],
                 columns=[dict(name="amount", mask="CAST(NULL AS BIGINT)")]),
            dict(user="alice|reporter", table="inv_view|def_view", privileges=["SELECT"]),
            dict(catalog="system", privileges=["SELECT"]),
        ],
        "queries": [dict(user="monitor", allow=["execute", "view", "kill"]), dict(allow=["execute"])],
        "system_information": [dict(user="monitor", allow=["read"])],
    })
    write(root / "resources.json", {
        "rootGroups": [dict(name=name, hardConcurrencyLimit=4, maxQueued=4, softMemoryLimit="100%")
                       for name in ("east", "reports", "other")],
        "selectors": [dict(userGroup="east", group="east"), dict(userGroup="reports", group="reports"),
                      dict(group="other")],
    })


def path(uri):
    parts = urlsplit(uri)
    return parts.path + ("?" + parts.query if parts.query else "")


def changed(headers):
    return {key: headers.get_all(key) for key in CHANGE_HEADERS if key in headers}


def submit(probe, jwt, sql, user, capability=True):
    headers = {"X-Trino-User": user, "X-Trino-Original-User": "alice"}
    if capability:
        headers["X-Trino-Client-Capabilities"] = "SESSION_AUTHORIZATION"
    if user == "reporter":
        headers["X-Trino-Original-Roles"] = "NONE"
    return probe.request("POST", PATH, jwt, sql, headers)


def finish(probe, jwt, response, *, failure=None, effect=None):
    rows, schema = [], []
    previous = None
    while True:
        status, headers, body = response
        check(status == 200 and "WWW-Authenticate" not in headers, "statement transport")
        page = json.loads(body)
        rows.extend(page.get("data") or [])
        schema = page.get("columns") or schema
        if not page.get("nextUri"):
            break
        check(not changed(headers), "premature identity change")
        previous = path(page["nextUri"])
        response = probe.request("GET", previous, jwt)
    error = page.get("error")
    if failure:
        check(error and page["stats"]["state"] == "FAILED", "expected statement failure")
        check(failure is True or error["errorName"] == failure, "wrong rejection")
    else:
        check(not error and page["stats"]["state"] == "FINISHED", "expected statement success")
    expected = {}
    if effect:
        check(not rows and page.get("updateCount") is None, "unexpected command rows or count")
        if effect == RESET:
            expected = {CHANGE_HEADERS[2]: ["true"]}
            label = RESET
        else:
            expected = {CHANGE_HEADERS[0]: [effect], CHANGE_HEADERS[1]: ["NONE"]}
            label = SET
        check(page.get("updateType") == label, "command label")
        check(previous is not None, "missing terminal cursor")
        code, replay, payload = probe.request("GET", previous, jwt)
        check(code == 200 and changed(replay) == expected and json.loads(payload) == page,
              "terminal replay changed")
    check(changed(headers) == expected, "incorrect authorization effects")
    return page["id"], rows, schema


def protocol(probe, jwt, table, report):
    def statement(sql, user="alice", **expected):
        return finish(probe, jwt, submit(probe, jwt, sql, user), **expected)

    for sql in (SWITCH, RESET):
        finish(probe, jwt, submit(probe, jwt, sql, "alice", False), failure="NOT_SUPPORTED")
    statement(SET + " ''", failure=True)
    statement(RESET, effect=RESET)
    statement(SET + " alice", effect="alice")
    illegal = submit(probe, jwt, RESET, "admin")
    posted = json.loads(illegal[2])
    check(bool(posted.get("nextUri")) != probe.nova, "proxy rejection phase")
    rejected, _, _ = finish(probe, jwt, illegal, failure="PERMISSION_DENIED")
    status, _, _ = probe.request("GET", "/v1/query/" + rejected, probe.monitor)
    check(status == (410 if probe.nova else 200), "proxy rejection registration")
    report["proxy_rejection"] = dict(first=posted["stats"]["state"], detail=status)

    # Hold the original cursor across a successful change. Every continuation
    # still belongs to the initial submission, independent of client state.
    sql = "SELECT order_id, amount FROM " + table + " ORDER BY order_id"
    old = submit(probe, jwt, sql, "alice")
    check(old[0] == 200 and json.loads(old[2]).get("nextUri"), "missing original query")
    set_id, _, _ = statement(SWITCH, effect="reporter")
    old_id, rows, _ = finish(probe, jwt, old)
    check(rows == [[101, 80]], "original query changed identity")
    visible = f"SELECT query_id FROM system.runtime.queries WHERE query_id = '{old_id}'"
    check(not statement(visible, "reporter")[1], "old query visible to new user")
    status, _, _ = probe.request("GET", "/v1/query/" + old_id, jwt, headers={
        "X-Trino-User": "reporter", "X-Trino-Original-User": "alice"})
    check(status == 403, "new user can manage the original query")
    statement(DENIED, "reporter", failure="PERMISSION_DENIED")
    check(statement(WHO, "reporter")[1] == [["reporter", "reports"]], "denial changed user")
    schema = table.rsplit(".", 1)[0]
    for relation, expected in [("orders", [[101, None], [102, None]]),
                               ("inv_view", [[101, None], [102, None]]),
                               ("def_view", [[101, 80], [102, 90]])]:
        _, rows, columns = statement(sql.replace(table, schema + "." + relation), "reporter")
        check(rows == expected and columns[1]["type"] == "bigint", "policy identity or type")
    reset_id, _, _ = statement(RESET, "reporter", effect=RESET)
    check(statement(sql)[1] == [[101, 80]], "reset did not restore the original filter")
    ownership = {}
    for kind, query_id, owner, group in [("old", old_id, "alice", "east"),
                                         ("set", set_id, "alice", "east"),
                                         ("reset", reset_id, "reporter", "reports")]:
        query = f"""SELECT "user", resource_group_id FROM system.runtime.queries WHERE query_id = '{query_id}'"""
        seen = probe.pages(query, probe.monitor)
        check(seen == [[owner, [group]]], "incorrect statement owner or queue")
        ownership[kind] = seen
    report["ownership"] = ownership
    # Cancel a fresh command before the client claims its first cursor.
    status, headers, body = submit(probe, jwt, SWITCH, "alice")
    check(status == 200 and not changed(headers), "change on unclaimed command")
    status, headers, _ = probe.request("DELETE", path(json.loads(body)["nextUri"]), jwt)
    check(status == 204 and not changed(headers), "change on cancellation")


def driver(probe, origin, table, mode, report):
    cli = mode.startswith("cli")
    proxy = cli or mode == "proxy"
    jwt = token(probe.directory, "monitor", user="proxy" if proxy else "alice")
    observed = []

    def record(method, _path, headers, _body):
        if method in ("HEAD", "POST"):
            lower = {k.lower(): v for k, v in headers.items()}
            observed.append([method, lower.get("x-trino-user"), lower.get("x-trino-original-user"),
                             lower.get("x-trino-original-roles")])

    with tempfile.TemporaryDirectory(dir=probe.directory) as tmp:
        root = Path(tmp)
        files = {"ca.pem": probe.directory / "ca.pem"}
        if cli:
            files.update({"cli.properties": root / "cli.properties", "batch.sql": root / "batch.sql"})
            files["cli.properties"].write_text("access-token=" + jwt + "\n")
            orders = f"SELECT order_id, coalesce(amount, -1) FROM {table} ORDER BY order_id"
            commands = [WHO, SWITCH, orders]
            if mode == "cli-denied":
                commands.append(DENIED)
            commands.extend([WHO, RESET, orders])
            files["batch.sql"].write_text(";\n".join(commands) + ";\n")
            args = ["-ec", 'export TRINO_CONFIG=/probe/cli.properties; exec /usr/bin/trino "$@"', "trino",
                    "--server", origin, "--user", "proxy", "--session-user", "alice",
                    "--truststore-path", "/probe/ca.pem", "--output-format", "CSV",
                    "--file", "/probe/batch.sql", "--ignore-errors"]
            entry = "/bin/sh"
        else:
            files.update({"jwt": root / "jwt", "driver.jar": probe.jar,
                          "SessionAuthorizationProbe.java": Path(__file__).with_name(
                              "SessionAuthorizationProbe.java").resolve()})
            files["jwt"].write_text(jwt)
            entry = "java"
            args = ["--class-path", "/probe/driver.jar", "/probe/SessionAuthorizationProbe.java",
                    urlsplit(origin).netloc, mode, table]
        mounts = [arg for name, source in files.items()
                  for arg in ("--mount", f"type=bind,src={source},dst=/probe/{name},readonly")]
        probe.observe = record
        try:
            proc = docker(*probe.run_args, "--rm", "--log-driver=none", "--user", str(os.getuid()),
                          *mounts, "--entrypoint", entry, probe.image, *args, required=False)
        finally:
            probe.observe = None
    if cli:
        failed = mode == "cli-denied"
        check((proc.returncode != 0) == failed, "CLI exit")
        errors = [line for line in proc.stderr.splitlines() if b"failed:" in line.lower()]
        check(len(errors) == int(failed) and (not failed or b"Access Denied" in errors[0]),
              "unexpected CLI errors")
        check([line for line in proc.stdout.splitlines() if line.startswith(b'"')] ==
              [b'"alice","east"', b'"101","-1"', b'"102","-1"', b'"reporter","reports"', b'"101","80"'],
              "CLI connection state")
    else:
        check(proc.returncode == 0 and b"JDBC_OK" in proc.stdout, "JDBC connection state")
    posts = [r[1:] for r in observed if r[0] == "POST"]
    check(all(not any(r[1:]) for r in observed if r[0] == "HEAD"), "HEAD supplied a statement identity")
    original = None if mode == "omitted" else "alice"
    initial = [original, original, None]
    after = ["reporter", original, "NONE"]
    last = initial.copy()
    if cli:
        last[2] = "NONE"
    if proxy:
        expected = [initial, initial] + [after] * (3 if mode == "cli-success" else 4) + [last]
    else:
        again = after if not original else ["analyst", original, "NONE"]
        expected = [initial, initial, after, after, again, again, last]
    check(posts == expected, "unexpected driver identity headers")
    report[mode] = dict(exit=proc.returncode, requests=observed)


def exercise(probe, origin, report):
    schema = "lake.sales_nova" if probe.nova else "lake.sales_reference"
    table = schema + ".orders"

    def admin(sql):
        return probe.pages(sql, probe.monitor)

    version = docker(*probe.run_args, "--rm", "--entrypoint", "/usr/bin/trino", probe.image, "--version")
    check(b"484" in version.stdout, "CLI reference version")
    admin("CREATE SCHEMA " + schema)
    try:
        admin(f"CREATE TABLE {table} (order_id BIGINT, region VARCHAR, amount BIGINT)")
        admin(f"INSERT INTO {table} VALUES (101, 'east', 80), (102, 'west', 90)")
        for security in ("INVOKER", "DEFINER"):
            name = "inv_view" if security == "INVOKER" else "def_view"
            admin(f"CREATE VIEW {schema}.{name} SECURITY {security} AS SELECT order_id, amount FROM {table}")
        protocol(probe, token(probe.directory, "monitor", user="proxy"), table, report)
        for mode in ("cli-success", "cli-denied", "proxy", "user", "session", "omitted"):
            driver(probe, origin, table, mode, report)
        check(not probe.leaked, "unexpected client credential type")
    finally:
        for view in ("inv_view", "def_view"):
            admin(f"DROP VIEW IF EXISTS {schema}.{view}")
        admin("DROP TABLE IF EXISTS " + table)
        admin("DROP SCHEMA " + schema)
