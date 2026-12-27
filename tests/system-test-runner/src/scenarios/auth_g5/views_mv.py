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

"""Ordinary view delegation and MV refresh identities, including a real storage reset."""
from contextlib import nullcontext
import json
import time

from client import ALL, PROVIDE, check, wait_for
import stock
from g4_common import EAST
from lake import rule, snapshot
from mvs import (at, catalog, ddl, head, lake, refresh as refresh_sql, rest, set_owner,
                 totals, transfer, unchanged, version)

SYSTEM = rule("jdbc|runtime|metadata", ".*", user="etl|bob", catalog="system")
TRANSFER = [dict(original_user="etl", new_user="bob")]
PUBLICATION = "novarocks.doc.v2.record.novarocks.mv~publication"
RESET = "novarocks.doc.v2.record.novarocks.mv~storage-reset"


def owner_groups(p, db):
    path = p.files / "groups"
    current = path.read_text()
    memberships = "analysts:alice\n"
    check(memberships in current, "missing analyst group")
    p.policy(dict(tables=[
        rule(p.schema, "orders", group="analysts", rights=PROVIDE),
        rule(p.schema, "orders", rights=[])]))
    direct = f"SELECT id FROM {db}.orders ORDER BY id"
    through = f"SELECT id FROM {db}.inner_v ORDER BY id"
    initial = [(c, c.submit(direct), c.submit(through)) for c in p.clients]

    def change(groups, expected):
        revised = path.with_suffix(".revised")
        revised.write_text(groups)
        revised.replace(path)
        stock.install(p.stock, "groups", path)
        for actor in p.clients:
            wait_for(lambda: actor.sql("SELECT current_groups()") == [[expected]],
                     "group provider did not publish updated memberships")
    try:
        change(current.replace(memberships, ""), [])
        for c, table, view in initial:
            check(c.finish(table) == [[1], [2], [3]], "statement lost its original groups")
            c.finish(view, "PERMISSION_DENIED")
            c.denied(direct)
    finally:
        change(current, ["analysts"])
    for c in p.clients:
        c.expect(through, [[1], [2], [3]])
    p.policy()


def delegated_function(p):
    # Use known real commits for a catalog function with a grant option.
    # The function arguments see the definer. The expression in its output
    # still sees the user who submitted the statement.
    p.schema = "g5_function"
    table = p.orders(p.nova)
    first = head(p, "orders")
    owner = p.nova.as_user("etl")
    owner.sql(f"INSERT INTO {table} VALUES (4,'east',40,'4444')")
    second = head(p, "orders")
    owner.sql(f"INSERT INTO {table} VALUES (5,'west',50,'5555')")
    end = head(p, "orders")
    check(len({first, second, end}) == 3, "missing separate function inputs")
    db = f"lake.{p.schema}"
    body = ("SELECT current_user AS who,id FROM TABLE(lake.system.table_changes("
            f"CURRENT_SCHEMA,'orders',IF(current_user='alice',BIGINT '{first}',"
            f"BIGINT '{second}'),BIGINT '{end}'))")

    def privileges(grant):
        fn = dict(user="alice", schema="system", function="table_changes",
                  privileges=["GRANT_EXECUTE"] if grant else ["EXECUTE"])
        protected = [rule(p.schema, "orders", rights=["GRANT_SELECT"]),
                     rule(p.schema, "orders|inv", user="bob", rights=[])]
        p.policy(dict(tables=protected, functions=[dict(fn, catalog="lake")]),
                 dict(tables=protected, functions=[fn]))

    privileges(True)
    author = p.clients[1]
    author.sql(f"CREATE VIEW {db}.inv SECURITY INVOKER AS {body}")
    author.sql(f"CREATE VIEW {db}.delegated SECURITY DEFINER AS SELECT * FROM {db}.inv")
    p.view("inv", None, p.schema)
    p.view("delegated", "alice", p.schema)
    sql = f"SELECT who,id FROM {db}.delegated ORDER BY id"
    for grant in (True, False, True):
        privileges(grant)
        for c in p.clients:
            c.expect(sql, [["alice", 4], ["alice", 5]])
            reader = c.as_user("bob")
            if grant:
                reader.expect(sql, [["bob", 4], ["bob", 5]])
            else:
                reader.reject(sql, "table_changes",
                              error="PERMISSION_DENIED" if c.nova else "INVALID_VIEW")
    p.policy()


def ordinary(p):
    p.schema = "g5_views"
    t = p.orders(p.nova)
    db = f"lake.{p.schema}"
    for author in p.clients:
        name = author.engine + "_def"
        view = f"{db}.{name}"
        body = f"SELECT id,CURRENT_USER AS who FROM {t}"
        author.as_user("etl").sql(f"CREATE VIEW {view} AS {body}")
        saved = p.view(name, "etl", p.schema)["metadata"]
        check("orders" in str(version(p, name)["representations"]), "missing view SQL")
        read = f"SELECT id,who FROM {view} ORDER BY id"
        p.policy(dict(tables=[rule(p.schema, "orders", user="bob", rights=[])]))
        for c in p.clients:
            c.as_user("bob").expect(read, [[1, "bob"], [2, "bob"], [3, "bob"]])
        for actor in reversed(p.clients):
            actor.as_user("etl").sql(f"CREATE OR REPLACE VIEW {view} SECURITY INVOKER AS {body}")
            actual = p.view(name, None if actor.nova else "etl", p.schema)["metadata"]
            check(saved["view-uuid"] == actual["view-uuid"], "replacement changed view UUID")
            for c in p.clients:
                bob = c.as_user("bob")
                if actor.nova:
                    bob.denied(read)
                else:
                    bob.expect(read, [[1, "bob"], [2, "bob"], [3, "bob"]])
        p.policy()
    alice = p.nova
    alice.sql(f"CREATE VIEW {db}.inner_v AS SELECT id FROM {t}")
    alice.sql(f"CREATE VIEW {db}.outer_v AS SELECT id FROM {db}.inner_v")
    query = f"SELECT id FROM {db}.outer_v ORDER BY id"
    for rights, level, allowed in [(PROVIDE, "all", True), (["SELECT"], "all", False),
                                   (["GRANT_SELECT"], "read-only", False),
                                   (["GRANT_SELECT"], "all", True)]:
        p.policy(dict(tables=[rule(p.schema, "orders", group="analysts", rights=rights),
                              rule(p.schema, "inner_v", rights=PROVIDE),
                              rule(p.schema, "orders|inner_v", user="bob", rights=[])],
                      catalogs=[dict(user="alice", catalog="lake", allow=level),
                                dict(catalog=".*", allow="all")]))
        for c in p.clients:
            c.expect(query, [[1], [2], [3]])
            bob = c.as_user("bob")
            if allowed:
                bob.expect(query, [[1], [2], [3]])
            else:
                bob.denied(query)
    owner_groups(p, db)
    p.policy(dict(authorization=TRANSFER))
    target = f"{db}.handoff"
    p.nova.as_user("etl").sql(f"CREATE VIEW {target} AS SELECT id FROM {t}")
    sql = f"ALTER VIEW {target} SET AUTHORIZATION bob"
    p.clients[1].as_user("etl").sql(sql, "NOT_SUPPORTED")
    p.nova.as_user("etl").sql(sql)
    p.view("handoff", "bob", p.schema)
    p.policy(dict(tables=[rule(p.schema, "orders", user="bob", rights=[]),
                          rule(p.schema, "handoff", user="bob"), SYSTEM], schemas=[]))
    for c in p.clients:
        bob = c.as_user("bob")
        bob.denied(f"SHOW CREATE VIEW {target}")
        [[text]] = bob.sql("SELECT view_definition FROM lake.information_schema.views "
                           f"WHERE table_schema='{p.schema}' AND table_name='handoff'")
        check("orders" in text, "visible view lacks definition")
    p.policy()


def materialized(p, c):
    p.schema, p.catalog = "g5_mv_" + c.engine, catalog(c)
    t = p.orders(c)
    name, m = "region_totals", at(c, "region_totals")
    pair = p.create_mv(c, ddl(c, name, totals(c, "orders"), inline=True), name)
    etl, scheduler, bob = (c.as_user(user) for user in ("etl", "scheduler", "bob"))
    query = refresh_sql(c, name)
    read = f"SELECT region,s FROM {m} ORDER BY region NULLS LAST"

    def grant(update=True, source=True, extra=()):
        p.policy(dict(tables=[*extra, SYSTEM,
                              rule(p.schema, name, user="scheduler",
                                   rights=["UPDATE"] if update else []),
                              rule(p.schema, "orders", user="scheduler",
                                   rights=["SELECT"] if source else []),
                              rule(p.schema, name, user="bob"),
                              rule(p.schema, "orders|__novarocks_mv_.*|st_.*", user="bob", rights=[])],
                      schemas=[dict(user="etl", owner=True)]))

    def rejected():
        with unchanged(p) if c.nova else nullcontext():
            scheduler.denied(query)
            if c.nova:
                scheduler.denied("EXPLAIN " + query)

    grant()
    scheduler.sql(query)
    bob.expect(read, [["east", 10], ["west", 20], [None, 30]])
    if c.nova:
        check(pair[1] and all(head(p, table) is not None for table in pair), "missing MV commit")
        original = p.view(name, "etl", p.schema)
        for table in pair:
            bob.denied(f"SELECT count(*) FROM {at(c,table)}")
    listing = ("SELECT storage_catalog,storage_schema,storage_table,definition "
               f"FROM system.metadata.materialized_views WHERE catalog_name='{p.catalog}' "
               f"AND schema_name='{p.schema}' AND name='{name}'")
    [[cat, schema, physical, definition]] = bob.sql(listing)
    check(cat == p.catalog and schema == p.schema and physical and "orders" in definition,
          "incomplete MV listing")
    bob.denied(f"SELECT * FROM {t}")
    bob.denied("SHOW CREATE MATERIALIZED VIEW " + m)
    if c.nova:
        check(physical == pair[0], "wrong storage in listing")
        uuid = p.metadata(physical, p.schema)["metadata"]["table-uuid"]
        state = (" FROM system.runtime.materialized_view_states WHERE "
                 f"catalog_name='lake' AND schema_name='{p.schema}' AND name='{name}'")
        bob.expect("SELECT base_tables,last_refresh_rows,target_uuid,manageability_reason,upstream_materialized_views"
                   + state, [[[t], 3, uuid, None, []]])
        grant(extra=[rule("runtime", "materialized_view_states", user="bob", catalog="system",
                          denied=["last_refresh_rows"])])
        bob.denied("SELECT last_refresh_rows" + state)
        bob.denied("SELECT name" + state + " AND last_refresh_rows>0")
    else:
        check(physical.startswith("st_"), "stock MV has no accessible storage binding")
        etl.expect(f"SELECT region,s FROM {at(c,physical)} ORDER BY region NULLS LAST",
                   [["east", 10], ["west", 20], [None, 30]])
    grant(extra=[rule(p.schema, name, user="bob", rights=[])])
    bob.expect(listing, [])
    grant(extra=[rule(p.schema, "orders", user="etl", rights=[])])
    bob.expect(read, [["east", 10], ["west", 20], [None, 30]])
    grant(source=False)
    rejected()
    for number in (4, 5):
        grant()
        etl.sql(f"INSERT INTO {t} VALUES ({number},'east',10,'0000')")
        grant(update=number != 4, source=number != 5)
        rejected()
        grant(extra=[rule(p.schema, "orders", user="etl", rights=[])])
        bob.denied(read)
        scheduler.sql(query)
        bob.expect(read, [["east", 10*(number-2)], ["west", 20], [None, 30]])
    if c.nova:
        check(p.view(name, "etl", p.schema) == original, "refresh changed V")
        grant(extra=[rule(p.schema, "orders", user="scheduler", where="(")])
        with unchanged(p):
            scheduler.sql(query, "INVALID_ROW_FILTER")
        grant()
        with unchanged(p):
            scheduler.expect(query, [[0]])
        set_owner(p, name, None)
        scheduler.sql(query, "NOT_SUPPORTED")
        set_owner(p, name, " ")
        scheduler.expect(query, [[0]])
        set_owner(p, name, "etl")
    p.policy()


def nested(p):
    p.catalog, p.schema = "lake", "g5_nested"
    c, etl = p.nova, p.nova.as_user("etl")
    t = p.orders(c)
    for name in ("published", "expanded"):
        etl.sql(ddl(c, name, f"SELECT id,amount FROM {t}", inline=True))
        etl.sql(ddl(c, name + "_child", f"SELECT id,amount FROM {at(c,name)}"))
    p.policy(dict(tables=[rule(p.schema, "orders", where=EAST)]))
    c.sql(refresh_sql(c, "published"))
    p.policy(dict(tables=[rule(p.schema, "published", masks={"amount": "amount+1"}),
                          rule(p.schema, "orders", rights=[])]))
    c.sql(refresh_sql(c, "published_child"))
    etl.expect(f"SELECT id,amount FROM {at(c,'published_child')}", [[1, 11]])
    p.policy(dict(tables=[rule(p.schema, "orders", user="etl", rights=PROVIDE,
                               where="region='west'"), rule(p.schema, "orders", where=EAST),
                          rule(p.schema, "expanded", masks={"amount": "amount+1"})]))
    c.sql(refresh_sql(c, "expanded_child"))
    etl.expect(f"SELECT id,amount FROM {at(c,'expanded_child')}", [[2, 21]])
    set_owner(p, "expanded", None)
    c.expect(f"SELECT id,amount FROM {at(c,'expanded')}", [[1, 11]])
    set_owner(p, "expanded", " ")
    c.reject(f"SELECT id FROM {at(c,'expanded')}", "blank owner")
    p.policy()


def foreign(p):
    # An Iceberg view with a storage-table property, but no NovaRocks
    # publication. Reading it requires expansion, even on an empty storage.
    p.catalog, p.schema = "lake", "g5_foreign"
    c = p.nova
    p.orders(c)
    etl = c.as_user("etl")
    etl.sql(f"CREATE TABLE {at(c, 'external_storage')} (id bigint) WITH (format_version=3)")
    rest(p, f"namespaces/{p.schema}/views", {
        "name": "external_rows",
        "schema": {"type": "struct", "schema-id": 0, "fields": [
            {"id": 1, "name": "id", "required": False, "type": "long"}]},
        "view-version": {
            "version-id": 1, "schema-id": 0, "timestamp-ms": int(time.time() * 1000),
            "summary": {}, "default-namespace": [p.schema],
            "representations": [
                {"type": "sql", "sql": "SELECT id FROM orders", "dialect": "trino"}],
            "storage-table": {"namespace": [p.schema], "name": "external_storage"}},
        "properties": {"trino.run-as-owner": "etl"}})
    p.view("external_rows", "etl", p.schema)
    query = f"SELECT id FROM {at(c, 'external_rows')} ORDER BY id"

    def policy(owner, reader):
        p.policy(dict(tables=[rule(p.schema, "orders", user="etl", rights=owner),
                              rule(p.schema, "orders", rights=reader),
                              rule(p.schema, "external_storage", rights=[])]))

    policy(["SELECT"], [])
    c.reject(query, "'etl'", "orders")
    policy(PROVIDE, [])
    c.expect(query, [[1], [2], [3]])
    set_owner(p, "external_rows", None)
    c.reject(query, "orders")
    policy([], ["SELECT"])
    c.expect(query, [[1], [2], [3]])
    with unchanged(p):
        c.as_user("scheduler").sql(refresh_sql(c, "external_rows"), "NOT_SUPPORTED")
    set_owner(p, "external_rows", "etl")
    p.policy()
    with unchanged(p):
        c.as_user("scheduler").reject(refresh_sql(c, "external_rows"),
                                      "not managed by NovaRocks", error="NOT_SUPPORTED")


def run(p):
    foreign(p)
    ordinary(p)
    delegated_function(p)
    for c in p.clients:
        materialized(p, c)
    nested(p)


def allow(p, source):
    p.policy(dict(tables=[
        rule(p.schema, "base", user="scheduler", rights=["SELECT"] if source else []),
        rule(p.schema, "report", user="scheduler", rights=["UPDATE"]),
        rule(p.schema, "report", user="bob"), rule(p.schema, "base", user="bob", rights=[])],
        authorization=TRANSFER))


def seed(p):
    allow(p, True)
    c, etl = p.nova, p.nova.as_user("etl")
    base = at(c, "base")
    etl.sql(f"CREATE SCHEMA lake.{p.schema}")
    etl.sql(f"CREATE TABLE {base} (v bigint) WITH (format_version=3)")
    etl.sql(f"INSERT INTO {base} VALUES (41),(43)")
    served, state = p.create_mv(c, ddl(c, "report", f"SELECT v FROM {base}"), "report")
    check(not state, "scan MV unexpectedly produced private state")
    c.as_user("scheduler").sql(refresh_sql(c, "report"))
    before = lake(p)
    doc = p.metadata(served, p.schema)["metadata"]
    key = "tables/" + served
    if p.schema == "reset":
        schema = next(s for s in doc["schemas"] if s["schema-id"] == doc["current-schema-id"])
        field = schema["fields"][0]["id"]
        rest(p, f"namespaces/{p.schema}/tables/{served}", {
            "requirements": [{"type": "assert-table-uuid", "uuid": doc["table-uuid"]},
                             {"type": "assert-ref-snapshot-id", "ref": "main",
                              "snapshot-id": doc["current-snapshot-id"]}],
            "updates": [{"action": "add-sort-order", "sort-order": {"order-id": 1, "fields": [
                {"transform": "identity", "source-id": field, "direction": "asc",
                 "null-order": "nulls-first"}]}}, {"action": "set-default-sort-order",
                                                   "sort-order-id": -1}]})
        changed = lake(p)
        check(changed[key][0] != before[key][0] and changed[key][1] == before[key][1] and
              {**changed, key: before[key]} == before, "expected only result layout change")
    else:
        etl.sql(f"INSERT INTO {base} VALUES (47)")
    (p.files / f"{p.schema}.target").write_text(served)
    (p.files / f"{p.schema}.json").write_text(json.dumps([lake(p), doc["table-uuid"]]))


def refresh(p):
    scheduler = p.nova.as_user("scheduler")
    statement = refresh_sql(scheduler, "report")
    if p.schema == "reset":
        scheduler.denied(statement)
    elif p.schema == "replace":
        try:
            scheduler.sql(statement)
        except AssertionError:
            err = getattr(scheduler, "error", {})
            if "CONFLICT" not in err.get("errorName", ""):
                raise
    else:
        scheduler.sql(statement)


def held(p):
    initial, _ = json.loads((p.files / f"{p.schema}.json").read_text())
    check(lake(p) == initial, "refresh published before observed hold")
    if p.schema == "reset":
        allow(p, False)
        p.nova.as_user("scheduler").denied(f"SELECT v FROM {at(p.nova,'base')}")
    else:
        etl = p.nova.as_user("etl")
        if p.schema == "transfer":
            etl.sql(transfer(etl, "report", "bob"))
        else:
            etl.sql(ddl(etl, "report", f"SELECT v*10 AS v FROM {at(etl,'base')}", replace=True))
        (p.files / f"{p.schema}.new").write_text(json.dumps(version(p, "report")))


def recover(p):
    c, etl = p.nova, p.nova.as_user("etl")
    initial, uuid = json.loads((p.files / f"{p.schema}.json").read_text())
    stored = (p.files / f"{p.schema}.target").read_text()
    key = "tables/" + stored
    old = initial[key][1]
    if p.schema == "reset":
        after = lake(p)
        doc = p.metadata(stored, p.schema)["metadata"]
        latest = snapshot(doc)
        check({**after, key: initial[key]} == initial and doc["table-uuid"] == uuid and
              latest["parent-snapshot-id"] == old and latest["summary"]["operation"] == "delete"
              and RESET in latest["summary"] and PUBLICATION not in latest["summary"],
              "rejected refresh must retain only the completed storage reset")
        p.log(reset=stored, before=old, after=latest["snapshot-id"])
        allow(p, True)
        scheduler = c.as_user("scheduler")
        scheduler.expect(f"SELECT v FROM {at(c,'base')} ORDER BY v", [[41], [43]])
        scheduler.sql(refresh_sql(c, "report"))
        latest = snapshot(p.metadata(stored, p.schema)["metadata"])
        check(PUBLICATION in latest["summary"], "missing restored publication")
        etl.expect(f"SELECT * FROM {at(c,stored)} ORDER BY 1", [[41], [43]])
        expected = [[41], [43]]
    else:
        check(version(p, "report") == json.loads((p.files / f"{p.schema}.new").read_text()),
              "held writer reverted the public definition")
        if p.schema == "transfer":
            p.view("report", "bob", p.schema)
            check(head(p, stored) != old, "transferred writer did not publish")
            expected = [[41], [43], [47]]
        else:
            check("* 10" in str(version(p, "report")["representations"]), "old SQL returned")
            c.as_user("scheduler").sql(refresh_sql(c, "report"))
            expected = [[410], [430], [470]]
    etl.expect(f"SELECT v FROM {at(c,'report')} ORDER BY v", expected)
