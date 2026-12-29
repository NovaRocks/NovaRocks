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

"""Change only a policy input, preserve the previous dependency after a rule edit."""
import base64
import json
import time
from datetime import datetime, timezone
import uuid

from client import check, wait_for
from g4_common import apply, refresh_plan, rule, run_each
from mvs import at, catalog, ddl, head, orders, refresh, rest, rows, steps, storage, unchanged


def sources(p, c):
    admin = c.as_user("admin")
    orders(c, "orders")
    allow = at(c, "allowed")
    admin.sql(f"CREATE TABLE {allow} (k bigint)")
    admin.sql(f"INSERT INTO {allow} VALUES (1)")
    admin.sql(ddl(c, "visible", rows(c, "orders")))
    sql = refresh(c, "visible")
    read = f"SELECT id FROM {at(c, 'visible')} ORDER BY id"
    predicate = "id IN (SELECT k FROM allowed)"
    apply(p, rule(where=predicate), rule("allowed"), rule("visible"))
    c.sql(sql)
    admin.expect(read, [[1]])
    admin.sql(f"INSERT INTO {allow} VALUES (2)")
    c.sql(sql)
    admin.expect(read, [[1], [2]])
    apply(p, rule(where="id=2"), rule("visible"))
    c.expect(sql, [[0]])
    admin.sql(f"INSERT INTO {allow} VALUES (3)")
    c.sql(sql)
    admin.expect(read, [[2]])
    expressions = [("random() >= 0", True), ("current_date IS NOT NULL", False)]
    if c.nova:
        expressions.append(("EXISTS (SELECT 1 FROM system.runtime.nodes)", True))
    for n, (expr, always) in enumerate(expressions):
        name = f"applied_{n}"
        p.policy()
        admin.sql(ddl(c, name, rows(c, "orders")))
        apply(p, rule(where=expr), rule(name),
              {"schema": "runtime", "table": "nodes", "privileges": ["SELECT"]})
        stmt = refresh(c, name)
        c.sql(stmt)
        before = head(p, storage(p, name)) if c.nova else None
        result = c.sql(stmt)
        check(result == [[2 if always else 0]], f"unexpected refresh count for {expr}")
        if c.nova:
            check((head(p, storage(p, name)) != before) == always, f"publication for {expr}")


def varint(number):
    out = bytearray()
    while number >= 128:
        out.append(128 | (number & 127))
        number >>= 7
    out.append(number)
    return bytes(out)


def field(tag, data):
    return varint(tag * 8 + 2) + varint(len(data)) + data


def point(endpoint):
    return b"\x08" + varint(endpoint * 2)


def source(p, name, identity, detail):
    return field(1, field(1, b"lake") + field(2, p.schema.encode())
                 + field(3, name.encode()) + field(4, uuid.UUID(identity).bytes) + detail)


def table_fact(p, name, identity, endpoint, selection=b"\x08\x01"):
    return source(p, name, identity, field(5, field(3, selection) + field(4, point(endpoint))))


def publication(p, table, base, facts):
    doc = p.metadata(table, p.schema)["metadata"]
    snap = next(s for s in doc["snapshots"] if s["snapshot-id"] == doc["current-snapshot-id"])
    summary = snap["summary"]
    version, binding, encoded = summary["novarocks.doc.v2.record.novarocks.mv~publication"].split(".")
    payload = base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4))
    check(version == "2" and binding != "-" and payload[0] == 9, "expected a bound row publication")
    original = p.metadata(base, p.schema)["metadata"]
    snapshot = original["current-snapshot-id"]
    check(json.loads(summary["refresh-state"])["source-states"] == [
        {"type": "table", "catalog": "lake", "namespace": [p.schema], "name": base,
         "uuid": original["table-uuid"], "ref": "main", "snapshot-id": snapshot}
    ], "a private policy dependency leaked into the public set")
    expected = field(1, point(snapshot)) + field(2, facts + b"\x18\x00")
    check(payload[25:] == expected, "ordered inputs, policy dependency or flags differ")
    p.log(storage=table, snapshot=doc["current-snapshot-id"], policy=facts.hex(), binding=binding)


def comparable_policy(p, table, dependency):
    facts = table_fact(p, *dependency) if dependency else b""
    publication(p, table, "history_orders", facts)


def stock_history_failure(error):
    # Only the 484 Iceberg single-source precondition is a reference outcome.
    info = error.get("failureInfo") or {}
    message = error.get("message", "")
    return (info.get("type") == "java.lang.IllegalStateException"
            and "to contain only single source table in snapshot summary" in message
            and "history_orders" in message and "history_allowed" in message
            and any("IcebergMetadata.beginRefreshMaterializedView(" in entry
                    for entry in info.get("stack", [])))


def history(p, c):
    admin = c.as_user("admin")
    orders(c, "history_orders")
    allow = at(c, "history_allowed")
    admin.sql(f"CREATE TABLE {allow} (k bigint)")
    admin.sql(f"INSERT INTO {allow} VALUES (1)")
    name = "history_mv"
    # Omitted grace keeps the last published content readable on a failed comparison.
    admin.sql(f"CREATE MATERIALIZED VIEW {at(c, name)} AS {rows(c, 'history_orders')}")
    sql = refresh(c, name)
    read = f"SELECT id FROM {at(c, name)} ORDER BY id"
    apply(p, rule("history_orders", where="id IN (SELECT k FROM history_allowed)"),
          rule("history_allowed"), rule(name))
    admin.sql(f"SHOW SESSION LIKE '{catalog(c)}.incremental_refresh_enabled'")
    c.expect(sql, [[1]])
    admin.expect(read, [[1]])
    if c.nova:
        table = storage(p, name)
        allowed = p.metadata("history_allowed", p.schema)["metadata"]
        dependency = ("history_allowed", allowed["table-uuid"], allowed["current-snapshot-id"])
        comparable_policy(p, table, dependency)
        old = head(p, table)
    admin.sql(f"INSERT INTO {at(c, 'history_orders')} VALUES (3,'west',30)")
    p.policy()
    if c.nova:
        refresh_plan(admin, sql, "AppendOnly", True)
        admin.expect(sql, [[1]])
        check(len(steps(p, table, old)) == 1, "append failed to publish once")
        comparable_policy(p, table, dependency)
        admin.expect(read, [[1], [3]])
    else:
        result = admin.finish(admin.submit(sql), observe_error=stock_history_failure)
        failed = "error" in admin.last
        visible = admin.sql(read)
        p.log(engine=c.engine, history_step="orders-only", result=result,
              visible=visible, subsequent_comparison=not failed)
        if failed:
            admin.expect(read, [[1]])
            return
    admin.sql(f"INSERT INTO {allow} VALUES (2)")
    if c.nova:
        old = head(p, table)
        refresh_plan(admin, sql, "FullReplace", True, "PolicyDependencyChanged")
        admin.expect(sql, [[3]])
        check(steps(p, table, old) == ["overwrite"],
              "changed historical dependency must replace S once")
        comparable_policy(p, table, None)
        admin.expect(read, [[1], [2], [3]])
        refresh_plan(admin, sql, "NoChange", False, "SourcesUnchanged")
        admin.sql(f"INSERT INTO {allow} VALUES (3)")
        old = head(p, table)
        admin.expect(sql, [[0]])
        check(head(p, table) == old, "obsolete policy source still triggered a write")
    else:
        result = admin.finish(admin.submit(sql), observe_error=stock_history_failure)
        p.log(engine=c.engine, history_step="allowed-only", result=result, visible=admin.sql(read))


def rules_for(p, case):
    if case["kind"] == "time":
        stamp = datetime.fromtimestamp(case["millis"] / 1000, timezone.utc)
        stamp = stamp.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        relation = f"{case['allowed']} FOR TIMESTAMP AS OF '{stamp}'"
    else:
        relation = case["upstream"]
    apply(p, rule(case["base"], where=f"id IN (SELECT k FROM {relation})"),
          rule(case["name"]), rule(case["allowed"]), rule(case["allowed"], user="etl"),
          rule(case["upstream"]))


def verify_policy(p, case, initial):
    endpoint = case["first" if initial else "second"]
    name, identity = case["allowed"], case["uuid"]
    if case["kind"] == "time":
        facts = table_fact(p, name, identity, endpoint, b"\x28" + varint(2 * case["millis"]))
    else:
        view = p.metadata(case["upstream"], p.schema, "views")["metadata"]
        check(view["current-version-id"] == case["version"] and view["view-uuid"] == case["view"],
              "upstream view changed")
        check(head(p, case["storage"]) == case["scan"], "upstream was refreshed")
        facts = source(p, case["upstream"], case["view"], b"\x30" + varint(2 * case["version"]))
        facts += table_fact(p, name, identity, endpoint)
        if initial:
            facts += source(p, case["storage"], case["storage_uuid"], field(7, point(case["scan"])))
    publication(p, case["target"], case["base"], facts)


def prepare_input(p, c, kind, suffix):
    admin = c.as_user("admin")
    p.policy()
    case = {k: f"{kind}_{k}_{suffix}" for k in ("base", "allowed", "name", "upstream")}
    case["kind"] = kind
    orders(c, case["base"])
    allowed = at(c, case["allowed"])
    admin.sql(f"CREATE TABLE {allowed} (k bigint) WITH (format_version=3)")
    admin.sql(f"INSERT INTO {allowed} VALUES (1)")
    original = p.metadata(case["allowed"], p.schema)["metadata"]
    case.update(first=original["current-snapshot-id"], uuid=original["table-uuid"])
    if kind == "nested":
        owner = c.as_user("etl")
        owner.sql(ddl(c, case["upstream"], f"SELECT k FROM {allowed}", inline=True))
        owner.sql(refresh(c, case["upstream"]))
        view = p.metadata(case["upstream"], p.schema, "views")["metadata"]
        table = storage(p, case["upstream"])
        doc = p.metadata(table, p.schema)["metadata"]
        case.update(version=view["current-version-id"], view=view["view-uuid"], storage=table,
                    storage_uuid=doc["table-uuid"], scan=doc["current-snapshot-id"])
    admin.sql(ddl(c, case["name"], rows(c, case["base"])))
    case["target"] = storage(p, case["name"])
    if kind == "time":
        case["millis"] = time.time_ns() // 1_000_000 + 5000 * (suffix + 1)
    rules_for(p, case)
    c.expect(refresh(c, case["name"]), [[1]])
    verify_policy(p, case, True)
    admin.expect(f"SELECT id FROM {at(c, case['target'])}", [[1]])
    admin.sql(f"INSERT INTO {allowed} VALUES (2)")
    case["second"] = head(p, case["allowed"])
    if kind == "time":
        wait_for(lambda: time.time_ns() // 1_000_000 > case["millis"], "cross the chosen timestamp")
        rest(p, f"namespaces/{p.schema}/tables/{case['allowed']}", {
            "requirements": [{"type": "assert-table-uuid", "uuid": case["uuid"]},
                             {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": case["second"]}],
            "updates": [{"action": "set-snapshot-ref", "ref-name": "main", "type": "branch",
                         "snapshot-id": case["first"]}]})
        log = p.metadata(case["allowed"], p.schema)["metadata"]["snapshot-log"]
        p.log(case=case, snapshot_log=log)
        check([s["snapshot-id"] for s in log] == [case["first"], case["second"], case["first"]],
              "main history is not complete")
        if not log[1]["timestamp-ms"] <= case["millis"] < log[2]["timestamp-ms"]:
            return None
    return case


def resume(p, c, case):
    rules_for(p, case)
    admin = c.as_user("admin")
    verify_policy(p, case, True)
    stmt = refresh(c, case["name"])
    with unchanged(p):
        admin.expect("SELECT freshness FROM system.metadata.materialized_views "
                     f"WHERE catalog_name='lake' AND schema_name='{p.schema}' AND name='{case['name']}'",
                     [["STALE"]])
        refresh_plan(c, stmt, "FullReplace", True, "PolicyDependencyChanged")
    c.expect(stmt, [[2]])
    verify_policy(p, case, False)
    admin.expect(f"SELECT id FROM {at(c, case['target'])} ORDER BY id", [[1], [2]])
    with unchanged(p):
        c.expect(stmt, [[0]])


def run(p):
    path = p.root / "policy-source-inputs.json"
    if p.stage == "g4-sources":
        run_each(p, sources)
        run_each(p, history)
        p.schema = "g4_nova"
        timed = None
        for attempt in range(3):
            timed = prepare_input(p, p.nova, "time", attempt)
            if timed:
                break
        check(timed, "could not establish both main switch times")
        path.write_text(json.dumps([timed, prepare_input(p, p.nova, "nested", 0)]))
    else:
        p.schema = "g4_nova"
        p.groups()
        for case in json.loads(path.read_text()):
            resume(p, p.nova, case)
