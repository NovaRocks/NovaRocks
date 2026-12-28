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

"""Actual order snapshots, independent rewrite economics and interrupted aggregate state."""
import json
import http.client

from client import ALL, check, wait_for
from g4_common import EAST, unchanged
from mvs import unchanged as unchanged_lake
from lake import rule
from mvs import at, catalog, ddl, head, refresh as refresh_sql, rows, totals, version


def orders_grant(p, where=EAST, **values):
    return rule(p.schema, "orders", rights=ALL, where=where, **values)


def restrict(p, *grants):
    p.policy(dict(tables=list(grants)))


def events(p, c, start, first, end):
    src = f"TABLE(lake.system.table_changes('{p.schema}','orders',BIGINT '{start}',BIGINT '{end}'))"
    normal = orders_grant(p, masks={"phone": "'****'"}, group="analysts")
    for layer in ("system", "catalog"):
        for column in (None, "phone", "_change_timestamp"):
            restriction = rule(p.schema, "orders", denied=[column] if column else [])
            change = dict(tables=[restriction])
            if not column:
                change["functions"] = []
            p.policy(**{layer: change})
            for projection in ("count(*)", "id"):
                c.denied(f"SELECT {projection} FROM {src}")
    fn = dict(schema="system", function="table_changes", privileges=["EXECUTE"])
    p.policy(dict(tables=[normal], functions=[dict(fn, catalog="lake")]), dict(functions=[fn]))
    c.expect(f"SELECT id,phone FROM lake.{p.schema}.orders WHERE id>3", [[4, "****"]])
    times = dict(c.sql(f'SELECT snapshot_id,committed_at FROM lake.{p.schema}."orders$snapshots"'))
    c.expect(f"SELECT * FROM {src} ORDER BY id", [
        [4, "east", 40, "4444", "insert", first, times[first], 0],
        [5, "west", 50, "5555", "insert", end, times[end], 1]])
    p.policy()


def orders(p, c):
    p.catalog, p.schema = catalog(c), "g5_orders_" + c.engine
    base = p.orders(c)
    etl, scheduler = c.as_user("etl"), c.as_user("scheduler")
    rel = at(c, "mv_region")
    pair = p.create_mv(c, ddl(c, "mv_region", totals(c, "orders")), "mv_region")
    if c.nova:
        check(pair[1], "missing order state")
        original = version(p, "mv_region")
        start = head(p, "orders")
    grant = orders_grant(p, masks={"phone": "'****'"}, group="analysts")
    restrict(p, grant)
    c.expect(f"SELECT id,phone FROM {base}", [[1, "****"]])
    c.expect(f"SELECT count(*) FROM {base} WHERE phone='1234'", [[0]])
    c.expect(f'SELECT sum(record_count) FROM {p.catalog}.{p.schema}."orders$files"', [[3]])
    sql = refresh_sql(c, "mv_region")
    read = f"SELECT region,s FROM {rel} ORDER BY region NULLS LAST"
    scheduler.sql(sql)
    etl.expect(read, [["east", 10], ["west", 20], [None, 30]])
    if c.nova:
        prior = p.bindings("mv_region", pair, False)
    for restriction in [rule(p.schema, "mv_region", rights=ALL, where=EAST),
                        rule(p.schema, "mv_region", rights=ALL, masks={"s": "0"})]:
        restrict(p, restriction)
        c.sql(f"ALTER MATERIALIZED VIEW {rel} EXECUTE optimize", "NOT_SUPPORTED")
        if c.nova:
            check(p.bindings("mv_region", pair, False) == prior, "maintenance changed S or T")
    restrict(p, grant)
    c.expect(sql, [[0]])
    etl.sql(f"INSERT INTO {base} VALUES (4,'east',40,'4444')")
    if c.nova:
        first = head(p, "orders")
    c.sql(sql)
    etl.expect(read, [["east", 50]])
    etl.expect(f"SELECT region,sum(amount) FROM {base} GROUP BY region ORDER BY region NULLS LAST",
               [["east", 50], ["west", 20], [None, 30]])
    if c.nova:
        partial = p.bindings("mv_region", pair, True)
    scheduler.expect(sql, [[0]])
    if c.nova:
        check(p.bindings("mv_region", pair, True) == partial, "no-op changed S or T")
    etl.sql(f"INSERT INTO {base} VALUES (5,'west',50,'5555')")
    if c.nova:
        end = head(p, "orders")
        check(len({start, first, end}) == 3, "order commits were coalesced")
    scheduler.sql(sql)
    etl.expect(read, [["east", 50], ["west", 70], [None, 30]])
    if c.nova:
        check(version(p, "mv_region") == original, "refresh changed V")
        complete = p.bindings("mv_region", pair, False)
        check(all(new != old for new, old in zip(complete, partial)), "missing S or T replacement")
    else:
        # Stock MV storage is local. Changes must use the versioned REST table.
        p.policy()
        p.catalog = "lake"
        base = p.orders(c)
        start = head(p, "orders")
        etl.sql(f"INSERT INTO {base} VALUES (4,'east',40,'4444')")
        first = head(p, "orders")
        etl.sql(f"INSERT INTO {base} VALUES (5,'west',50,'5555')")
        end = head(p, "orders")
    events(p, c, start, first, end)


def rewrite(p):
    p.catalog, p.schema = "lake", "g5_rewrite"
    c, etl = p.nova, p.nova.as_user("etl")
    base = at(c, "orders")
    etl.sql(f"CREATE SCHEMA lake.{p.schema}")
    etl.sql(f"CREATE TABLE {base} (id bigint NOT NULL,region varchar,amount bigint) "
            "WITH (format_version=3)")
    etl.sql(f"INSERT INTO {base} SELECT i,IF(i%2=0,'east','west'),BIGINT '1' "
            "FROM TABLE(sequence(1,1200)) t(i)")
    pair = p.create_mv(c, ddl(c, "mv_region", totals(c, "orders")), "mv_region")
    sql = refresh_sql(c, "mv_region")
    etl.sql(sql)
    restrict(p, orders_grant(p))
    query = f"SELECT region,sum(amount) FROM {base} GROUP BY region ORDER BY region"

    def matched(actor):
        return "rewritten with mv: mv_region" in str(actor.sql("EXPLAIN " + query))

    def compare(actor, expected, hit=True):
        if hit:
            wait_for(lambda: matched(actor), "complete candidate never selected")
        else:
            check(not matched(actor), "incomplete publication reused")
        actor.expect(query, expected, {"X-Trino-Session": "novarocks_enable_materialized_view_rewrite=false"})
        actor.expect(query, expected)

    compare(etl, [["east", 600], ["west", 600]])
    compare(c, [["east", 600]])
    etl.sql(f"INSERT INTO {base} VALUES (1201,'east',1)")
    c.sql(sql)
    p.bindings("mv_region", pair, True)
    etl.expect(f"SELECT region,s FROM {at(c, 'mv_region')}", [["east", 601]])
    compare(etl, [["east", 601], ["west", 600]], False)
    etl.sql(f"INSERT INTO {base} VALUES (1202,'west',1)")
    etl.sql(sql)
    p.bindings("mv_region", pair, False)
    compare(etl, [["east", 601], ["west", 601]])
    compare(c, [["east", 601]])
    p.policy()


def writes(p, c):
    p.catalog, p.schema = "lake", "g5_dml_" + c.engine
    etl = c.as_user("etl")
    base = p.orders(c)
    db = f"lake.{p.schema}"
    for name, mode in [("inv", "INVOKER"), ("defv", "DEFINER")]:
        etl.sql(f"CREATE VIEW {db}.{name} SECURITY {mode} AS SELECT id,region FROM {base}")
    restrict(p, orders_grant(p, denied=["region"]))
    c.denied(f"SELECT id FROM {base}")
    restrict(p, rule(p.schema, "orders", user="bob", group="auditors"),
             orders_grant(p, EAST + " AND current_user='alice'", denied=["region"],
                          filter_environment={"user": "bob"}, masks={"phone": ("region", "bob")}))
    c.expect(f"SELECT id,phone FROM {base}", [[1, "east"]])
    restrict(p, orders_grant(p), orders_grant(p, "id>=2", user="etl", group="loaders"),
             rule(p.schema, "inv", where="id>0"), rule(p.schema, "defv", where="id<=2"))
    for name, expected in [("inv", 1), ("defv", 2)]:
        c.expect(f"SELECT id FROM {db}.{name}", [[expected]])
    first = orders_grant(p, "id<3", masks={"id": "amount", "amount": "id"})
    p.policy(dict(tables=[first]), dict(tables=[orders_grant(p, "id>1")]))
    c.expect(f"SELECT id,amount FROM {base}", [[20, 2]])
    same = orders_grant(p, None, masks={"amount": "0"})
    p.policy(dict(tables=[same]), dict(tables=[same]))
    c.sql(f"SELECT id FROM {base}", "INVALID_COLUMN_MASK")
    restrict(p, orders_grant(p, None, masks={"id": "IF(id=1,NULL,id)"}))
    c.expect(f"SELECT count(id),count(*) FROM {base}", [[2, 3]])
    c.expect(f"SELECT id FROM {base} WHERE id IS NULL", [[None]])
    check(c.columns[0][1] == "bigint", "mask lost declared type")
    masked = f"lake.{p.schema}.masked"
    c.sql(f"CREATE TABLE {masked} AS SELECT id FROM {base}")
    etl.expect(f"SELECT count(id),count(*) FROM {masked}", [[2, 3]])
    restrict(p, orders_grant(p))
    before = head(p, "orders")
    c.sql(f"INSERT INTO {base} (id,region) VALUES (4,'east')")
    check(head(p, "orders") != before, "missing INSERT commit")
    for region in ("'west'", "NULL"):
        with unchanged(p):
            c.denied(f"INSERT INTO {base}(id,region) VALUES (5,'east'), (6,{region})")
    etl.expect(f"SELECT id FROM {base} ORDER BY id", [[1], [2], [3], [4]])
    projected = db + ".visible"
    etl.sql(f"CREATE TABLE {projected} (id bigint, phone varchar)")
    restrict(p, orders_grant(p, masks={"phone": "'****'"}))
    c.sql(f"INSERT INTO {projected} SELECT id,phone FROM {base}")
    etl.expect(f"SELECT id,phone FROM {projected} ORDER BY id", [[1, "****"], [4, "****"]])
    if c.nova:
        defaults = f"lake.{p.schema}.defaults"
        etl.sql(f"CREATE TABLE {defaults} (id bigint) WITH (format_version=3)")
        etl.sql(f"ALTER TABLE {defaults} ADD COLUMN region varchar DEFAULT 'east'")
        restrict(p, rule(p.schema, "defaults", where=EAST, rights=ALL))
        c.sql(f"INSERT INTO {defaults}(id) VALUES (9)")
        etl.expect(f"SELECT * FROM {defaults}", [[9, "east"]])
        restrict(p, orders_grant(p, '"_file" IS NOT NULL'))
        with unchanged(p):
            c.sql(f"INSERT INTO {base}(id) VALUES (7)", "NOT_SUPPORTED")
    mask = {"phone": "'****'"}
    restrict(p, rule(p.schema, "orders", rights=["INSERT"], masks=mask))
    with unchanged(p):
        c.sql(f"INSERT INTO {base}(id) VALUES (7)", "NOT_SUPPORTED")
    for grant in [orders_grant(p), orders_grant(p, None, masks=mask)]:
        restrict(p, grant)
        with unchanged(p):
            for sql in [f"UPDATE {base} SET amount=1 WHERE id=2",
                        f"MERGE INTO {base} a USING (SELECT 1 AS id) b ON a.id=b.id WHEN MATCHED THEN DELETE",
                        f"ALTER TABLE {base} EXECUTE optimize"]:
                c.sql(sql, "NOT_SUPPORTED")
    with unchanged(p):
        c.sql(f"DELETE FROM {base}", "NOT_SUPPORTED")
    for name, predicate in [("bare", ""), ("absorb", " WHERE region='east'")]:
        target = p.orders(c, name, partitioned=True)
        restrict(p, rule(p.schema, name, rights=ALL, where=EAST))
        c.expect(f"DELETE FROM {target}{predicate}", [[1]])
        etl.expect(f"SELECT id FROM {target} ORDER BY id", [[2], [3]])
    restrict(p, rule(p.schema, "orders", rights=["DELETE"], where=EAST, masks=mask))
    c.sql(f"TRUNCATE TABLE {base}")
    etl.expect(f"SELECT count(*) FROM {base}", [[0]])
    p.policy()


def append(p, c):
    p.schema, p.catalog = "g5_append_" + c.engine, catalog(c)
    base = p.orders(c)
    etl = c.as_user("etl")
    name = "published"
    pair = p.create_mv(c, ddl(c, name, rows(c, "orders")), name)
    sql = refresh_sql(c, name)
    read = f"SELECT id FROM {at(c, name)} ORDER BY id"
    restrict(p, orders_grant(p))
    c.sql(sql)
    etl.expect(read, [[1]])
    etl.sql(f"INSERT INTO {base} VALUES (4,'west',40,'4444')")
    etl.sql(sql)
    etl.expect(read, [[1], [4]])
    if c.nova:
        p.bindings(name, pair, True)
    restrict(p, orders_grant(p, "region='west'"))
    c.expect(sql, [[0]])
    etl.sql(f"INSERT INTO {base} VALUES (5,'west',50,'5555')")
    c.sql(sql)
    etl.expect(read, [[1], [4], [5]])
    etl.sql(f"INSERT INTO {base} VALUES (6,'east',60,'6666')")
    etl.sql(sql, headers={"X-Trino-Session": f"{p.catalog}.incremental_refresh_enabled=false"})
    etl.expect(read, [[n] for n in range(1, 7)])
    if c.nova:
        p.bindings(name, pair, False)
    restrict(p, orders_grant(p, None, masks={"id": "NULL"}))
    etl.sql(f"INSERT INTO {base} VALUES (7,'east',70,'7777')")
    c.sql(sql, headers={"X-Trino-Session": f"{p.catalog}.incremental_refresh_enabled=false"})
    etl.expect(f"SELECT count(*),count(id) FROM {at(c,name)}", [[7, 0]])
    if c.nova:
        p.bindings(name, pair, True)
    p.policy()
    allowed = at(c, "allowed")
    etl.sql(f"CREATE TABLE {allowed} (k bigint)")
    etl.sql(f"INSERT INTO {allowed} VALUES (1)")
    deps = p.create_mv(c, ddl(c, "by_id", rows(c, "orders")), "by_id")
    restrict(p, orders_grant(p, "id IN (SELECT k FROM allowed)"))
    etl_read = f"SELECT id FROM {at(c, 'by_id')} ORDER BY id"
    c.sql(refresh_sql(c, "by_id"))
    etl.expect(etl_read, [[1]])
    if c.nova:
        p.bindings("by_id", deps, True, source=head(p, "allowed"))
    etl.sql(f"INSERT INTO {allowed} VALUES (2)")
    c.sql(refresh_sql(c, "by_id"))
    etl.expect(etl_read, [[1], [2]])
    if c.nova:
        p.bindings("by_id", deps, True, source=head(p, "allowed"))
    for other, expression, count in [("random_each", "random()>=0", 7),
                                     ("today", "current_date IS NOT NULL", 0)]:
        p.policy()
        dynamic = p.create_mv(c, ddl(c, other, rows(c, "orders")), other)
        restrict(p, orders_grant(p, expression))
        c.sql(refresh_sql(c, other))
        c.expect(refresh_sql(c, other), [[count]])
        if c.nova:
            p.bindings(other, dynamic, True, freshness=1 if count else 0)
    p.policy()


def incompatible_output(p):
    p.catalog, p.schema = "lake", "g5_fixed_output"
    etl = p.nova.as_user("etl")
    etl.sql(f"CREATE SCHEMA lake.{p.schema}")
    base = at(etl, "source_rows")
    etl.sql(f"CREATE TABLE {base} (id integer) WITH (format_version=3)")
    etl.sql(f"INSERT INTO {base} VALUES (1)")
    p.create_mv(etl, ddl(etl, "fixed_rows", f"SELECT id FROM {base}"), "fixed_rows")
    query = refresh_sql(etl, "fixed_rows")
    etl.sql(query)
    etl.sql(f"ALTER TABLE {base} ALTER COLUMN id SET DATA TYPE BIGINT")
    etl.sql(f"INSERT INTO {base} VALUES (BIGINT '2147483648')")
    etl.expect(f"SELECT max(id) FROM {base}", [[2147483648]])
    with unchanged_lake(p):
        for prefix in ("EXPLAIN ", ""):
            etl.sql(prefix + query, "VIEW_IS_STALE")


def run(p):
    incompatible_output(p)
    for client in p.clients:
        orders(p, client)
        writes(p, client)
        append(p, client)
    rewrite(p)


def state_policy(p):
    restrict(p, orders_grant(p), rule(p.schema, "regional", rights=ALL),
             rule(p.schema, "orders|regional", user="scheduler", rights=ALL))


def seed(p):
    p.policy()
    etl = p.nova.as_user("etl")
    base = p.orders(p.nova)
    etl.sql(f"INSERT INTO {base} SELECT 1000+i,'bulk',i*7919%100003,'0000' "
            "FROM TABLE(sequence(1,20000)) t(i)")
    pair = p.create_mv(p.nova, ddl(p.nova, "regional", totals(p.nova, "orders")), "regional")
    check(pair[1], "missing private aggregate state")
    state_policy(p)
    writer = "scheduler" if p.schema.startswith("all_") else "alice"
    p.nova.as_user(writer).sql(refresh_sql(p.nova, "regional"))
    old = p.bindings("regional", pair, writer == "alice")
    etl.sql(f"INSERT INTO {base} VALUES (4,'east',40,'4444')")
    (p.files / f"{p.schema}.target").write_text(pair[1])
    (p.files / f"{p.schema}.json").write_text(json.dumps([pair, old, writer]))


def state(p):
    return json.loads((p.files / f"{p.schema}.json").read_text())


def refresh(p):
    _, _, writer = state(p)
    try:
        p.nova.as_user(writer).sql(refresh_sql(p.nova, "regional"))
    except (ConnectionResetError, ConnectionRefusedError, http.client.RemoteDisconnected):
        return
    raise AssertionError("interrupted refresh returned normally")


def held(p):
    pair, old, writer = state(p)
    served, current = p.bindings("regional", pair, writer == "alice", published=old[1])
    check(served == old[0] and current != old[1], "expected only T to advance")
    (p.files / f"{p.schema}.ahead").write_text(str(current))


def recover(p):
    pair, old, _ = state(p)
    ahead = int((p.files / f"{p.schema}.ahead").read_text())
    check([head(p, pair[0]), head(p, pair[1])] == [old[0], ahead], "restart changed S or T")
    state_policy(p)
    restricted = p.schema.endswith("_east")
    actor = p.nova if restricted else p.nova.as_user("scheduler")
    statement = refresh_sql(actor, "regional")
    plan = str(actor.sql("EXPLAIN " + statement))
    check("FullReplace" in plan and "Aggregate state write: None" not in plan,
          "policy-sensitive refresh reused a completed state")
    actor.sql(statement)
    served, current = p.bindings("regional", pair, restricted)
    check(served != old[0] and current != ahead, "recovery did not replace T and publish S")
    expected = [["east", 2, 50]] if restricted else [
        ["bulk", 20000, sum(i * 7919 % 100003 for i in range(1, 20001))],
        ["east", 2, 50], ["west", 1, 20], [None, 1, 30]]
    p.nova.as_user("etl").expect(f"SELECT region,c,s FROM {at(actor, 'regional')} "
                                "ORDER BY region NULLS LAST", expected)
