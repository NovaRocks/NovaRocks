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
import uuid

from client import check
from g4_common import apply, refresh_plan, rule, run_each
from mvs import at, catalog, ddl, head, orders, refresh, rows, steps, storage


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


def comparable_policy(p, table, dependency):
    """Independently check the exact single-table policy endpoint of this row MV."""
    doc = p.metadata(table, p.schema)["metadata"]
    snap = next(s for s in doc["snapshots"] if s["snapshot-id"] == doc["current-snapshot-id"])
    frame = snap["summary"]["novarocks.doc.v2.record.novarocks.mv~publication"]
    version, binding, encoded = frame.split(".")
    payload = base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4))
    check(version == "2" and binding != "-" and payload[0] == 7, "expected a bound row publication")

    def varint(number):
        out = bytearray()
        while number >= 128:
            out.append(128 | (number & 127))
            number >>= 7
        out.append(number)
        return bytes(out)

    def field(tag, data):
        return varint(tag * 8 + 2) + varint(len(data)) + data

    # P7 starts with the tag, 16-byte publication id and 8-byte row count.
    expected = b""
    if dependency:
        name, identity, endpoint = dependency
        check(endpoint > 0, "missing policy snapshot")
        main = b"\x08" + varint(endpoint * 2) + field(2, b"main")
        expected = field(1, field(1, b"lake") + field(2, p.schema.encode())
                         + field(3, name.encode()) + field(4, uuid.UUID(identity).bytes)
                         + field(5, main))
    check(payload[25:] == expected + b"\x18\x00", "P7 policy dependency or unknown flags differ")
    p.log(storage=table, snapshot=doc["current-snapshot-id"], policy=dependency, binding=binding)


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
        check(steps(p, table, old) == ["append", "delete"],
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


def run(p):
    run_each(p, sources)
    run_each(p, history)
