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

"""Independent object permission, disclosure and snapshot-window assertions."""
from collections import Counter
import re
import time
from urllib.request import Request, urlopen
import json
from mvs import ddl, totals, version

from client import ALL, check, wait_for
from g4_common import EAST, unchanged
from lake import rule
from probe import write
from query_controls import cancel, kill_sql, list_query, running, target_url, view
from https_client import Client as Listener

RUNTIME = rule("runtime|metadata|jdbc", ".*", user="alice|bob", catalog="system")


def queries(p):
    alice, bob = p.nova, p.nova.as_user("bob")

    def authorize(alice, bob=("execute",), procedure=True):
        p.policy(dict(queries=[dict(group="analysts", allow=alice),
                               dict(group="auditors", allow=bob)],
                      tables=[RUNTIME],
                      procedures=[dict(catalog="system", schema="runtime", procedure="kill_query",
                                       privileges=["EXECUTE"])] if procedure else []))

    for grant in (False, True):
        authorize(["execute", "view"], [] if grant else ["execute"])
        original = bob.submit("SELECT 1")
        check("nextUri" in original[0], "query was not pending")
        authorize(["execute", "view"], ["execute"] if grant else [])
        error = None if grant else "PERMISSION_DENIED"
        bob.sql("SELECT 1", error)
        check(bob.finish(original, error) == ([[1]] if grant else []), "dispatch result")
        view(alice, original[0], 200)
        list_query(alice, original[0], 1)
        check(bob.status("GET", bob.replay_url, 200)[0] == bob.last, "terminal replay")
        list_query(alice, original[0], 1)
        authorize(["execute"])
        view(alice, original[0], 403)
        list_query(alice, original[0], 0)
    p.policy(dict(impersonation=[]))
    failed, _ = alice.submit("SELECT 1", {"X-Trino-User": "bob"})
    check(failed["id"] and "nextUri" not in failed and failed["stats"]["state"] == "FAILED"
          and failed["error"]["errorName"] == "PERMISSION_DENIED", "impersonation failure")
    alice.status("GET", "/v1/query/" + failed["id"], 410)

    for method, reason in [("DELETE", "USER_CANCELED"), ("PUT", "ADMINISTRATIVELY_KILLED"),
                           ("SQL", "ADMINISTRATIVELY_KILLED")]:
        authorize(["execute", "view"])
        original = bob.submit("SELECT sleep(60)")
        page = original[0]
        cursor = original

        def active():
            nonlocal cursor
            next_page, additions = bob.status("GET", cursor[0]["nextUri"], 200)
            check("nextUri" in next_page, "query completed before cancellation")
            cursor = (next_page, additions)
            return bob.status("GET", target_url(bob, page), 200)[0]["state"] == "RUNNING"

        wait_for(active, "query never ran")
        view(alice, page, 200)
        list_query(alice, page, 1)
        if method == "SQL":
            for privileges, allowed in [(["execute"], True), (["execute", "kill"], False),
                                        (["kill"], True)]:
                authorize(privileges, procedure=allowed)
                alice.denied(kill_sql(page))
            authorize(["execute", "kill", "view"])
            alice.sql(kill_sql(page))
        else:
            cancel(alice, page, method, 403)
            check(bob.status("GET", target_url(bob, page), 200)[0]["state"] == "RUNNING",
                  "declined cancellation affected query")
            authorize(["kill"])
            view(alice, page, 403)
            cancel(alice, page, method, 204 if method == "DELETE" else 202)
        bob.finish(cursor, reason)
    p.policy()


def analyze(p, c):
    # No statistics on write. The first Theta blobs must be the result of
    # ANALYZE, including the unmasked values of rows hidden from its caller.
    table = f"lake.{p.schema}.facts"
    owner = p.nova.as_user("etl")
    owner.sql(f"CREATE TABLE {table} (id BIGINT,region varchar,amount BIGINT) "
              "WITH (format_version=3)")
    owner.sql(f"INSERT INTO {table} VALUES (1,'east',10),(2,'west',20),(3,'west',30)",
              headers={"X-Trino-Session": "lake.collect_extended_statistics_on_write=false"})
    start = p.snapshot("facts", p.schema)
    check(not p.metadata("facts", p.schema)["metadata"].get("statistics"), "unexpected initial Theta")
    stmt = f"ANALYZE {table} WITH (columns=ARRAY['amount'])"
    for layer in ("system", "catalog"):
        for denied, grants in [([], ["SELECT"]), (["_row_id", "$row_id"], ["SELECT", "INSERT"])]:
            permission = rule(p.schema, "facts", rights=grants, denied=denied)
            p.policy(**{layer: dict(tables=[permission])})
            with unchanged(p, "facts"):
                c.denied(stmt)
    p.policy(dict(tables=[rule(p.schema, "facts", rights=["SELECT", "INSERT"], where=EAST,
                                    masks={"amount": "CAST(0 AS bigint)"})]))
    c.sql(stmt)
    after = p.snapshot("facts", p.schema)
    check(start[0] != after[0] and start[1] == after[1], "ANALYZE publication")
    doc = p.metadata("facts", p.schema)["metadata"]
    schema = next(s for s in doc["schemas"] if s["schema-id"] == doc["current-schema-id"])
    field = next(f["id"] for f in schema["fields"] if f["name"] == "amount")
    observed = {b["fields"][0]: int(b["properties"]["ndv"])
                for entry in doc["statistics"] if entry["snapshot-id"] == start[1]
                for b in entry["blob-metadata"] if b["snapshot-id"] == start[1]
                and b["type"] == "apache-datasketches-theta-v1"}
    check(observed == {field: 3}, "ANALYZE collected filtered or masked statistics")
    p.log(theta=observed, snapshot=start[1])
    p.policy()


def columns(p, c):
    p.schema = "g5_objects_" + c.engine
    t = p.orders(c, partitioned=True)
    dest = f"lake.{p.schema}.copied"
    c.as_user("etl").sql(f"CREATE TABLE {dest} (id bigint)")
    analyze(p, c)
    for system in (True, False):
        def change(*entries):
            if system:
                p.policy(dict(tables=[*entries, RUNTIME]))
            else:
                p.policy(dict(tables=[RUNTIME]), dict(tables=list(entries)))

        actor = c.as_user("etl")
        copy = f"INSERT INTO {dest} SELECT id FROM {t} WHERE id=1"
        for source, target in [([], ["INSERT"]), (["SELECT"], []), (["SELECT"], ["INSERT"])]:
            change(rule(p.schema, "orders", rights=source), rule(p.schema, "copied", rights=target))
            if not (source and target):
                with unchanged(p, "copied"):
                    c.denied(copy)
            else:
                c.expect(copy, [[1]])
                actor.expect(f"SELECT id FROM {dest}", [[1]])
                actor.sql(f"TRUNCATE TABLE {dest}")

        change(rule(p.schema, "orders", denied=["phone"]))
        for stmt in ["SELECT * FROM " + t, f"SELECT id FROM {t} WHERE phone='1234'",
                     f"EXPLAIN SELECT phone FROM {t}", "SHOW STATS FOR " + t]:
            c.denied(stmt)
        check([r[0] for r in c.sql("SHOW COLUMNS FROM " + t)] == ["id", "region", "amount"],
              "hidden column in SHOW")
        for source, key in [("system.jdbc.columns", "table_schem"),
                            ("lake.information_schema.columns", "table_schema")]:
            c.expect(f"SELECT column_name FROM {source} WHERE {key}='{p.schema}' "
                     "AND table_name='orders' ORDER BY ordinal_position",
                     [["id"], ["region"], ["amount"]])
        with unchanged(p):
            c.denied(f"INSERT INTO {t} VALUES (4,'east',40,'4444')")
            c.denied(f"DELETE FROM {t}")
            c.denied(f"DROP TABLE {t}")
            c.denied(f"ALTER TABLE {t} EXECUTE optimize")
            c.denied(f"ANALYZE {t}")
        if c.nova:
            change(rule(p.schema, "orders", rights=ALL, denied=["_file"]))
            with unchanged(p):
                c.denied(f"ANALYZE {t} WITH (columns=ARRAY['amount'])")
        change(rule(p.schema, "orders", rights=ALL))
        c.expect(f"SELECT phone FROM {t} WHERE id=2", [["5678"]])
        actor.expect(f"SELECT count(*) FROM {t}", [[3]])

    for key, system, connector in [
            ("enable_dynamic_filtering", {"system_session_properties": []}, {}),
            ("lake.incremental_refresh_enabled", {"catalog_session_properties": []}, {}),
            ("lake.incremental_refresh_enabled", {}, {"session_properties": []})]:
        for allowed in (True, False, True):
            p.policy() if allowed else p.policy(system, connector)
            error = None if allowed else "PERMISSION_DENIED"
            statement = key + "=false"
            c.sql("SELECT 1", error, {"X-Trino-Session": statement})
            c.sql("SET SESSION " + statement, error)
            check(("x-trino-set-session" in c.changes) == allowed, "session mutation")
            c.sql("WITH SESSION " + statement + " SELECT 1", error)
            c.sql("RESET SESSION " + key)
            check("x-trino-clear-session" in c.changes, "RESET SESSION did not clear the value")
    c.sql(f"PREPARE by_id FROM SELECT id FROM {t} WHERE id>=?")
    headers = {"X-Trino-Prepared-Statement": c.changes["x-trino-added-prepare"]}
    for where, n in [(EAST, 1), ("id=2", 2)]:
        p.policy(dict(tables=[rule(p.schema, "orders", where=where)]))
        c.expect("EXECUTE by_id USING 1", [[n]], headers)

    restricted = rule(p.schema, "orders", where=EAST, rights=ALL, masks={"amount": "BIGINT '0'"})
    p.policy(dict(tables=[restricted]))
    c.sql("ANALYZE " + t)
    stats = c.sql("SHOW STATS FOR " + t)
    amount = next(r for r in stats if r[0] == "amount")
    check(amount[-2] != "10" and amount[-1] != "30", "leaked masked bounds")
    check("east" in str(c.sql(f"EXPLAIN SELECT amount FROM {t}")), "filter not planned")
    ordinary = actor.sql("SHOW STATS FOR " + t)
    check(next(r for r in ordinary if r[0] is None)[4] == 3, "incomplete table statistics")
    check(next(r for r in ordinary if r[0] == "amount")[-2:] == ["10", "30"],
          "ANALYZE read masked rows")
    files, parts, entries, manifests = [f'lake.{p.schema}."orders${s}"'
                                        for s in ("files", "partitions", "entries", "manifests")]
    c.expect(f"SELECT sum(record_count) FROM {files}", [[3]])
    c.expect(f'SELECT min(f.lower_bounds."1"),max(f.upper_bounds."1") FROM {files} f', [[1, 3]])
    paths = c.sql(f"SELECT file_path FROM {files}")
    check(paths and all(v[0] for v in paths), "no physical files")
    for suffix, denied, query in [
            ("files", "record_count", f"SELECT file_path FROM {files} WHERE record_count>0"),
            ("files", "record_count", f"SELECT sum(record_count) FROM {parts}"),
            ("entries", "data_file", f"SELECT sum(e.data_file.record_count) FROM {entries} e"),
            ("manifests", "partition_summaries", f"SELECT count(partition_summaries) FROM {manifests}")]:
        p.policy(catalog=dict(tables=[rule(p.schema, "orders[$]" + suffix, denied=[denied])]))
        c.denied(query)
        p.policy()
        check(c.sql(query), "suffix authorization failed to recover")
    p.policy(dict(tables=[rule(p.schema, "orders[$]files", where="FALSE")]))
    c.expect(f"SELECT count(*) FROM {parts}", [[0]])
    p.policy()


def windows(p):
    p.schema = "sales"
    p.fixture["spark"] = (p.files / "spark").read_text()
    p.nova.as_user("etl").sql("CREATE SCHEMA lake.sales")
    p.prepare_changes("normal")
    check(p.snapshot("orders")[1] == 104, "normal endpoint")
    normal = "TABLE(lake.system.table_changes('sales','orders',BIGINT '101',BIGINT '104'))"
    history = "TABLE(lake.system.table_changes('sales','orders',BIGINT '104',BIGINT '170'))"

    def rights(layer=None, deny=None):
        def source(side):
            revoked = side == layer
            rights = dict(schema="system", function="table_changes", privileges=["EXECUTE"])
            if side == "system":
                rights["catalog"] = "lake"
            grant = rule("sales", "orders", denied=[deny] if revoked and deny else [])
            return dict(tables=[grant], functions=[] if revoked and not deny else [rights])
        p.policy(source("system"), source("catalog"))

    for c in p.clients:
        for side in ("system", "catalog"):
            for denied in (None, "order_id", "_change_timestamp"):
                rights(side, denied)
                for projection in ("*", "count(*)", "_change_ordinal"):
                    c.denied(f"SELECT {projection} FROM {normal}")
        rights()
        times = dict(c.sql('SELECT snapshot_id,committed_at FROM lake.sales."orders$snapshots"'))
        rows = c.sql("SELECT * FROM " + normal + " t(id,business,kind,commit_id,at,ord)")
        expected = Counter({(7, "paid", "insert", 96, times[96], 0): 2,
                            (7, "paid", "delete", 104, times[104], 1): 2})
        check(Counter(map(tuple, rows)) == expected, "normal change bag or commit attribution")
        types = [kind for _, kind in c.columns]
        check(types[:4] == ["bigint", "varchar", "varchar", "bigint"] and
              types[4] in ("timestamp(3) with time zone", "timestamp with time zone")
              and types[5] == "integer", "change types")
    p.policy()
    p.prepare_changes("history")
    check(p.snapshot("orders")[1] == 170, "historical endpoint")
    for c in p.clients:
        p.policy(dict(tables=[rule("sales", "orders", denied=["order_id", "region"])]))
        sql = f"SELECT k,business,kind,commit_id FROM {history} t(k,business,kind,commit_id,at,ord)"
        try:
            result = c.sql(sql)
        except AssertionError:
            failure = getattr(c, "error", {})
            message = failure.get("message", "")
            if (c.nova or failure.get("errorName") != "GENERIC_INTERNAL_ERROR" or
                    not re.search(r"(?i)(iceberg.*type.*null|null.*iceberg.*type)", message)):
                raise
            p.log(stock_history="GENERIC_INTERNAL_ERROR", reason="missing Iceberg type",
                  exception=(failure.get("failureInfo") or {}).get("type"))
        else:
            expected = [[17, None, "insert", 160], [17, None, "delete", 169]]
            check(sorted(result, key=lambda r: r[-1]) == expected, "historical change bag")
        if c.nova:
            c.denied("SELECT count(*) FROM " + normal)
            rights("system", "order_key")
            c.denied(sql)
            c.expect("SELECT count(*) FROM " + normal, [[4]])
            rights()
            check(sorted(c.sql(sql), key=lambda r: r[-1]) == expected, "restored historical read")


def default(p):
    p.schema = "g5_probe"
    port = p.roles[0]["ready"]["http_port"]

    def named(user):
        actor = p.nova.as_user(user)
        actor.http = Listener(p.files, port, user, scheme="http", password=False)
        return actor

    for reader in (p.nova, named("alice")):
        origin = named("bob") if reader is p.nova else p.nova.as_user("bob")
        page, cursor = running(origin)
        for actor in (p.nova, named("alice")):
            view(actor, page, 200)
            list_query(actor, page, 1)
        cancel(reader, page, "PUT", 202)
        origin.finish(cursor, "ADMINISTRATIVELY_KILLED")
        view(reader, page, 200)
    bob = named("bob")
    page, cursor = running(bob)
    owner = p.nova.as_user("bob")
    view(owner, page, 200)
    cancel(owner, page, "DELETE", 204)
    bob.finish(cursor, "USER_CANCELED")


def fixed(p):
    actor = p.nova.as_user("gateway_monitor")
    query = "SELECT sys_id,local_id FROM lake.g5_probe.rules"
    actor.expect(query, [[0, 0]])
    for key in ("system", "lake"):
        write(p.files / f"fixed-{key}.json", {"tables": []})
    # Cross the same expiration used by the reloadable peer.
    time.sleep(.15)
    actor.expect(query, [[0, 0]])


def expiration(p):
    actor = p.nova.as_user("gateway_monitor")
    query = "SELECT sys_id,local_id FROM lake.g5_probe.rules"
    for key in ("system", "lake"):
        path = p.files / f"{key}.json"
        before = actor.sql(query)
        original = path.read_bytes()
        write(path, {"tables": "invalid"})
        try:
            # Both sources expire at 100 ms. The HTTP and statement error
            # surfaces differ and must not be satisfied by a stale grant.
            time.sleep(.15)
            if key == "system":
                actor.submit(query, status=503)
            else:
                actor.sql(query, "GENERIC_INTERNAL_ERROR")
        finally:
            restore = path.with_suffix(".restored")
            restore.write_bytes(original)
            restore.replace(path)
        actor.expect(query, before)


def orphans(p):
    p.schema = "g5_ownership"
    c = p.nova
    etl, bob = c.as_user("etl"), c.as_user("bob")
    p.orders(c)
    etl.sql("CREATE SCHEMA lake.g5_moved")
    name = "regional"
    storage, state = p.create_mv(c, ddl(c, name, totals(c, "orders")), name)
    etl.sql(f"REFRESH MATERIALIZED VIEW lake.{p.schema}.{name}")
    current = version(p, name)
    uuid = p.metadata(storage, p.schema)["metadata"]["table-uuid"]
    check(state and current["storage-table"]["name"] == storage, "missing physical owner")
    query = ("SELECT table_name,owner_storage_table,owner_storage_uuid "
             "FROM system.runtime.materialized_view_storage_orphans "
             f"WHERE catalog_name='lake' AND schema_name='{p.schema}'")

    def visible(physical):
        p.policy(dict(schemas=[dict(user="etl", owner=True)],
                      tables=[RUNTIME, rule(p.schema, physical, user="bob"),
                              rule(p.schema, ".*", user="bob", rights=[])]))

    visible(state)
    bob.expect(query, [])
    data = dict(source=dict(namespace=[p.schema], name=name),
                destination=dict(namespace=["g5_moved"], name=name))
    move = Request(p.fixture["rest"] + "/v1/views/rename", json.dumps(data).encode(),
                   {"Content-Type": "application/json"})
    with urlopen(move, timeout=20) as response:
        check(response.status in (200, 204), "view move")
    check(current in p.metadata(name, "g5_moved", "views")["metadata"]["versions"],
          "wrong public definition moved")
    bob.expect(query, [[state, storage, uuid]])
    visible(name)
    bob.expect(query, [])
    p.policy()


def run(p):
    expiration(p)
    orphans(p)
    queries(p)
    for client in p.clients:
        columns(p, client)
    windows(p)
