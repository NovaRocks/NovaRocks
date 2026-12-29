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
        "schemas": [dict(user="monitor", owner=True)],
        "tables": [
            dict(user="monitor", privileges=PRIVILEGES),
            dict(group="east", table="orders", privileges=["SELECT"], filter="region = 'east'"),
            dict(group="reports", table="orders", privileges=["SELECT"],
                 columns=[dict(name="amount", mask="CAST(NULL AS BIGINT)")]),
            dict(user="alice|reporter", table="inv_view|def_view", privileges=["SELECT"]),
            dict(user="alice", table="private_notes", privileges=["SELECT"]),
            dict(user="alice", table="note_counts", privileges=["SELECT", "UPDATE"]),
            dict(user="reporter", table="note_counts", privileges=["SELECT"]),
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
    headers = {"X-Trino-User": user, "X-Trino-Original-User": "alice",
               "X-Trino-Catalog": "lake", "X-Trino-Schema": "sales_nova" if probe.nova else "sales_reference"}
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


def switch_while_running(probe, jwt, statement):
    # Force dispatch before SET. Keep the running query under the first identity.
    sql = ("SELECT sleep(60)" if probe.nova else
           "SELECT sum(rand()) FROM UNNEST(sequence(1,10000)) a(i) "
           "CROSS JOIN UNNEST(sequence(1,10000)) b(j) CROSS JOIN UNNEST(sequence(1,10000)) d(k)")
    response = submit(probe, jwt, sql, "alice")
    page = json.loads(response[2])
    detail = "/v1/query/" + page["id"]
    owner = {"X-Trino-User": "alice", "X-Trino-Original-User": "alice"}
    other = {**owner, "X-Trino-User": "reporter"}
    try:
        while True:
            check(page.get("nextUri"), "query ended before SET")
            response = probe.request("GET", path(page["nextUri"]), jwt)
            page = json.loads(response[2])
            check(page.get("nextUri") and not changed(response[1]), "missing active cursor")
            code, _, info = probe.request("GET", detail, jwt, headers=owner)
            if code == 200 and json.loads(info)["state"] == "RUNNING":
                break
        set_id, _, _ = statement(SWITCH, effect="reporter")
        for method in ("GET", "DELETE"):
            check(probe.request(method, detail, jwt, headers=other)[0] == 403,
                  "new user can manage old query")
        code, _, info = probe.request("GET", detail, jwt, headers=owner)
        check(code == 200 and json.loads(info)["state"] == "RUNNING", "denied cancellation took effect")
        check(probe.request("DELETE", detail, jwt, headers=owner)[0] == 204, "owner cancellation")
        finish(probe, jwt, response, failure="USER_CANCELED")
        return set_id
    finally:
        if page.get("nextUri"):
            probe.request("DELETE", path(page["nextUri"]), jwt)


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

    schema = table.rsplit(".", 1)[0]

    def listing(user):
        names = {row[0] for row in statement("SHOW TABLES FROM " + schema, user)[1]}
        check("orders" in names and ("private_notes" in names) == (user == "alice"), "table visibility")

    listing("alice")
    sql = "SELECT order_id, amount FROM " + table + " ORDER BY order_id"
    large = (f"SELECT order_id, amount, sequential_number, rpad('', 65536, 'x') FROM {table} "
             "CROSS JOIN TABLE(sequence(1, 64)) ORDER BY sequential_number")
    old = submit(probe, jwt, large, "alice")
    try:
        while not json.loads(old[2]).get("data"):
            check(old[0] == 200 and json.loads(old[2]).get("nextUri"), "missing original cursor")
            old = probe.request("GET", path(json.loads(old[2])["nextUri"]), jwt)
        check(json.loads(old[2]).get("nextUri"), "expected more original query results")
        set_id = switch_while_running(probe, jwt, statement)
        old_id, rows, _ = finish(probe, jwt, old)
    finally:
        cursor = json.loads(old[2]).get("nextUri")
        if cursor:
            probe.request("DELETE", path(cursor), jwt)
    check([r[:3] for r in rows] == [[101, 80, n] for n in range(1, 65)], "original query changed identity")
    visible = f"SELECT query_id FROM system.runtime.queries WHERE query_id = '{old_id}'"
    check(not statement(visible, "reporter")[1], "old query visible to new user")
    listing("reporter")
    statement(DENIED, "reporter", failure="PERMISSION_DENIED")
    check(statement(WHO, "reporter")[1] == [["reporter", "reports"]], "denial changed user")
    for relation, expected in [("orders", [[101, None], [102, None]]),
                               ("inv_view", [[101, None], [102, None]]),
                               ("def_view", [[101, 80], [102, 120]])]:
        _, rows, columns = statement(sql.replace(table, schema + "." + relation), "reporter")
        check(rows == expected and columns[1]["type"] == "bigint", "policy identity or type")
    read_mv = f"SELECT region, n FROM {schema}.note_counts"
    refresh = f"REFRESH MATERIALIZED VIEW {schema}.note_counts"
    if probe.nova:
        check(statement(read_mv, "reporter")[1] == [["east", 1]], "stored MV read")
        statement(refresh, "reporter", failure="PERMISSION_DENIED")
    reset_id, _, _ = statement(RESET, "reporter", effect=RESET)
    listing("alice")
    if probe.nova:
        statement(refresh)
        check(statement(read_mv)[1] == [["east", 1]], "MV refresh after RESET")
        report["nova_mv"] = dict(reporter_read=True, reporter_refresh=False, alice_refresh=True)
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
    if probe.nova:
        finish(probe, jwt, probe.request("GET", path(json.loads(body)["nextUri"]), jwt), failure="USER_CANCELED")


def driver(probe, origin, table, mode, report):
    cli = mode.startswith("cli")
    proxy = cli or mode == "proxy"
    jwt = token(probe.directory, "monitor", user="proxy" if proxy else "alice")
    observed = []
    start = len(probe.calls)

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
        heads = [item for item in probe.calls[start:] if item["method"] == "HEAD"]
        check(len(heads) == 1 and heads[0]["status"] == 200, "missing JDBC connection validation")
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
        fields = {"X-Trino-Catalog": "lake", "X-Trino-Schema": schema.split(".")[1]}
        response = probe.request("POST", PATH, probe.monitor, sql, fields)
        return finish(probe, probe.monitor, response)[1]

    version = docker(*probe.run_args, "--rm", "--entrypoint", "/usr/bin/trino", probe.image, "--version")
    check(b"484" in version.stdout, "CLI reference version")
    admin("CREATE SCHEMA " + schema)
    try:
        admin(f"CREATE TABLE {table} (order_id BIGINT, region VARCHAR, amount BIGINT)")
        admin(f"INSERT INTO {table} VALUES (101, 'east', 80), (102, 'west', 120)")
        admin(f"CREATE TABLE {schema}.private_notes (region VARCHAR)")
        admin(f"INSERT INTO {schema}.private_notes VALUES ('east')")
        if probe.nova:
            admin(f"CREATE MATERIALIZED VIEW {schema}.note_counts GRACE PERIOD INTERVAL '0' SECOND "
                  f"AS SELECT region, count(*) AS n FROM {schema}.private_notes GROUP BY region")
            admin(f"REFRESH MATERIALIZED VIEW {schema}.note_counts")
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
        if probe.nova:
            admin(f"DROP MATERIALIZED VIEW IF EXISTS {schema}.note_counts")
        admin(f"DROP TABLE IF EXISTS {schema}.private_notes")
        admin("DROP TABLE IF EXISTS " + table)
        admin("DROP SCHEMA " + schema)
