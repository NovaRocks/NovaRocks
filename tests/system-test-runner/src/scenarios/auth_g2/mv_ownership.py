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

"""Replacement, transfer, missing owners and views written by another engine."""
from copy import deepcopy
import time

from client import ALL, PROVIDE, check, table
from mvs import (append, at, catalog, ddl, grant, head, partition, refresh, rest,
                 rules, same, seed, set_owner, steps, storage, transfer, unchanged, version)


def definition(p, c, name):
    [[text]] = c.as_user("admin").sql(
        "SELECT definition FROM system.metadata.materialized_views WHERE "
        f"catalog_name='{catalog(c)}' AND schema_name='{p.schema}' AND name='{name}'")
    return text


def replace(p, c):
    seed(p, c, "swap")
    carol = c.as_user("carol")
    base = at(c, "swap_orders")
    body = f"SELECT id, region, amount * 10 AS amount FROM {base}"
    sql = ddl(c, "swap_rows", body, replace=True)
    read = f"SELECT id, amount FROM {at(c, 'swap_rows')} ORDER BY id"

    def allow(rights):
        rules(p, grant("swap_rows", "carol", ALL), grant("swap_orders", "carol", rights),
              grant("swap_orders", "scheduler"),
              grant("swap_rows", "alice"), grant("swap_rows", "scheduler", ["UPDATE"]))

    original = definition(p, c, "swap_rows")
    allow([])
    with unchanged(p):
        carol.reject(sql, "swap_orders")
    check(definition(p, c, "swap_rows") == original, "rejected replacement changed the view")
    allow(["SELECT"])
    carol.sql(sql)
    check("* 10" in definition(p, c, "swap_rows"), "replacement definition")
    if c.nova:
        p.view("swap_rows", "carol", p.schema)
        check("* 10" in str(version(p, "swap_rows")["representations"]), "REST definition")
    # The new definition is expanded with the rights of its new owner. etl has none.
    c.reject(read, "'carol'", "swap_orders")
    allow(PROVIDE)
    c.expect(read, [[1, 100], [2, 200]])
    allow([])
    c.as_user("scheduler").sql(refresh(c, "swap_rows"))
    c.expect(read, [[1, 100], [2, 200]])
    if not c.nova:
        return

    # Replacing a view of ours that has no owner writes one.
    set_owner(p, "swap_totals", None)
    text = f"SELECT region, sum(amount) AS s FROM {base} GROUP BY region"
    rules(p, grant("swap_totals", "etl", ALL), grant("swap_orders", "etl|scheduler"),
          grant("swap_totals", "scheduler", ["UPDATE"]))
    with unchanged(p):
        c.as_user("scheduler").sql(refresh(c, "swap_totals"), "NOT_SUPPORTED")
    c.as_user("etl").sql(ddl(c, "swap_totals", text, replace=True))
    p.view("swap_totals", "etl", p.schema)
    c.as_user("scheduler").sql(refresh(c, "swap_totals"))
    c.as_user("admin").expect(f"SELECT region, s FROM {at(c, 'swap_totals')} ORDER BY region",
                              [["east", 10], ["west", 20]])


def transfers(p, c):
    private = seed(p, c, "give", bulk=c.nova)
    names = ["give_rows", "give_totals"]
    etl, scheduler = c.as_user("etl"), c.as_user("scheduler")

    def allow():
        views = "|".join(names)
        rules(p, grant(views, "etl", ALL), grant(views, "alice"),
              grant(views, "scheduler", ["UPDATE"]), grant("give_orders", "etl|scheduler"),
              grant("give_view", "etl", ALL),
              authorization=[dict(original_user="etl", new_user="dana|etl")])

    etl.sql(f"CREATE VIEW {at(c, 'give_view')} AS SELECT id FROM {at(c, 'give_orders')}")
    allow()
    # The reader lacks ownership. The owner may only choose the listed principals.
    c.reject(transfer(c, "give_rows", "dana"), "Cannot set authorization", "give_rows")
    etl.reject(transfer(c, "give_rows", "bob"), "Cannot set authorization", "give_rows")
    if not c.nova:
        # Stock 484 checks the same rules, but its Iceberg connector cannot transfer.
        etl.sql(transfer(c, "give_rows", "dana"), "NOT_SUPPORTED")
        return
    with unchanged(p):
        for name, owner, error, text in [
                ("give_rows", "ROLE staff", "NOT_SUPPORTED", "cannot be set to a role"),
                ("give_rows", '" "', "INVALID_ARGUMENTS", "must not be blank"),
                ("give_missing", "dana", "TABLE_NOT_FOUND", "give_missing' does not exist"),
                ("give_missing", "ROLE staff", "TABLE_NOT_FOUND", "give_missing' does not exist"),
                ("give_orders", "dana", "TABLE_NOT_FOUND",
                 "give_orders' does not exist, but a table with that name exists"),
                ("give_view", "dana", "TABLE_NOT_FOUND",
                 "give_view' does not exist, but a view with that name exists. Did you mean ALTER VIEW")]:
            etl.reject(transfer(c, name, owner), text, error=error)
        etl.reject("ALTER MATERIALIZED VIEW system.metadata.materialized_views "
                   "SET AUTHORIZATION dana", "does not exist", error="TABLE_NOT_FOUND")
        etl.sql(transfer(c, "give_rows", "etl"))

    stored = " WHERE id < 1000 ORDER BY id"
    for name, owner in zip(names, ("dana", "USER dana")):
        original = p.view(name, "etl", p.schema)["metadata"]
        tables = {key: head(p, key.split("/")[1]) for key in private[name]}
        etl.sql(transfer(c, name, owner))
        expected = deepcopy(original)
        expected["properties"]["trino.run-as-owner"] = "dana"
        check(p.view(name, "dana", p.schema)["metadata"] == expected,
              "transfer changed more than the owner")
        check(tables == {key: head(p, key.split("/")[1]) for key in tables},
              "transfer changed stored results")
    c.expect(f"SELECT id FROM {at(c, 'give_rows')}{stored}", [[1], [2]])
    c.expect(f"SELECT c FROM {at(c, 'give_totals')} WHERE region <> 'bulk' ORDER BY region", [[1], [1]])
    append(c, "give_orders", 3)
    for name in names:
        c.reject(f"SELECT * FROM {at(c, name)} LIMIT 1", "'dana'", "give_orders")
    for name in names:
        # The first owner gets the same plan for the same inputs.
        explain = "EXPLAIN " + refresh(c, name)
        etl.sql(transfer(c, name, "etl"))
        planned = scheduler.sql(explain)
        etl.sql(transfer(c, name, "dana"))
        check(scheduler.sql(explain) == planned, "a transfer changed the refresh plan")
        served = storage(p, name)
        before = head(p, served)
        scheduler.sql(refresh(c, name))
        if name == "give_totals":
            # The plan names the chosen strategy first, then the cost of each one.
            check("FullReplace" not in planned[0][0], "the aggregate must refresh incrementally")
            check(len(steps(p, served, before)) == 1, "a transfer forced a full refresh")
        same(c, name, "give_orders")


def upstream(p, c):
    """The target has an owner. Only the source lacks one."""
    etl, scheduler, admin = (c.as_user(user) for user in ("etl", "scheduler", "admin"))
    etl.sql(ddl(c, "free_raw", f"SELECT id FROM {at(c, 'free_orders')}", inline=True))
    pairs = [("free_stored", "free_rows"), ("free_expanded", "free_raw")]
    for target, source in pairs:
        etl.sql(ddl(c, target, f"SELECT id FROM {at(c, source)}"))
        p.view(target, "etl", p.schema)
    c.as_user("dana").sql(
        f"CREATE VIEW {at(c, 'free_v')} AS SELECT id FROM {at(c, 'free_raw')}")
    etl.sql(ddl(c, "free_indirect", f"SELECT id FROM {at(c, 'free_v')}"))
    for _, source in pairs:
        set_owner(p, source, None)

    def allow(*sources):
        rules(p, grant("free_stored|free_expanded", "scheduler", ["UPDATE"]),
              *(grant(source, "scheduler") for source in sources))

    allow("free_rows", "free_raw")
    scheduler.sql(refresh(c, "free_stored"))
    with unchanged(p):
        scheduler.reject(refresh(c, "free_expanded"), "free_orders")
    allow("free_rows", "free_raw", "free_orders")
    scheduler.sql(refresh(c, "free_expanded"))
    allow("free_orders")
    for target, source in pairs:
        admin.expect(f"SELECT id FROM {at(c, storage(p, target))} ORDER BY id", [[1], [2]])
        with unchanged(p):
            scheduler.reject(refresh(c, target), source)
    for missing in ("free_v", "free_raw", "free_orders", None):
        rules(p, grant("free_indirect", "scheduler", ["UPDATE"]),
              grant("free_v", "scheduler", [] if missing == "free_v" else ["SELECT"]),
              *(grant(name, "dana", ["SELECT"] if missing == name else PROVIDE)
                for name in ("free_raw", "free_orders")))
        if missing:
            with unchanged(p):
                scheduler.reject(refresh(c, "free_indirect"), missing)
        else:
            scheduler.sql(refresh(c, "free_indirect"))
            served = at(c, storage(p, "free_indirect"))
            admin.expect(f"SELECT id FROM {served} ORDER BY id", [[1], [2]])
    p.policy()


def stock_ownerless(p, c):
    """Stock rejects even resolving this source before downstream refresh."""
    p.policy()
    admin = c.as_user("admin")
    name = f"mv_system.{p.schema}.stock_free"
    admin.sql(f"CREATE MATERIALIZED VIEW {name} AS SELECT id FROM {at(c, 'swap_orders')}")
    admin.sql(f"REFRESH MATERIALIZED VIEW {name}", "NOT_SUPPORTED")
    admin.sql(f"SELECT id FROM {name}", "NOT_SUPPORTED")
    admin.sql(f"SELECT id FROM {at(c, 'stock_free')}", "INVALID_VIEW")


def ownerless(p, c):
    """Without an owner a view is still readable, but it cannot be refreshed."""
    seed(p, c, "free", inline=True)
    upstream(p, c)
    names = ["free_rows", "free_totals"]
    scheduler, carol, etl = (c.as_user(user) for user in ("scheduler", "carol", "etl"))
    for name in names:
        set_owner(p, name, None)

    def allow(alice=()):
        views = "|".join(names)
        rules(p, grant("free_orders", "alice", alice), grant("free_orders", "etl|scheduler|carol"),
              grant(views, "alice"), grant(views, "scheduler", ["UPDATE"]),
              grant(views, "carol|etl", ["SELECT", "OWNERSHIP"]),
              authorization=[dict(original_user="carol", new_user="etl")])

    allow()
    counts = {name: f"SELECT count(*) FROM {at(c, name)}" for name in names}
    for name in names:
        c.expect(counts[name], [[2]])
    append(c, "free_orders", 3)
    for name in names:
        c.reject(counts[name], "free_orders")
        check("owner" not in c.last["error"]["message"].lower(), "the reader is checked directly")
    allow(["SELECT"])
    c.expect(counts["free_rows"], [[3]])
    c.expect(f"SELECT c FROM {at(c, 'free_totals')} ORDER BY region", [[2], [1]])
    for name in names:
        with unchanged(p):
            for actor, sql in [(scheduler, refresh(c, name)), (scheduler, "EXPLAIN " + refresh(c, name)),
                               (carol, partition(c, name))]:
                actor.reject(sql, name, "does not have an owner", "SET AUTHORIZATION",
                             "CREATE OR REPLACE MATERIALIZED VIEW", error="NOT_SUPPORTED")
        carol.sql(transfer(c, name, "etl"))
        p.view(name, "etl", p.schema)
        scheduler.sql(refresh(c, name))
        same(c, name, "free_orders")
    set_owner(p, "free_rows", " ")
    allow()
    scheduler.sql(refresh(c, "free_rows"))
    append(c, "free_orders", 4)
    c.reject(counts["free_rows"], "blank owner")
    carol.sql(transfer(c, "free_rows", "etl"))
    scheduler.sql(refresh(c, "free_rows"))


def foreign(p, c):
    """The view shape Trino publishes, with a storage table we do not manage."""
    seed(p, c, "ext")
    admin, etl, scheduler = (c.as_user(user) for user in ("admin", "etl", "scheduler"))
    admin.sql(f"CREATE TABLE {at(c, 'ext_storage')} (id bigint) WITH (format_version = 3)")
    names = {"ext_owned": "etl", "ext_free": None}
    for name, owner in names.items():
        rest(p, f"namespaces/{p.schema}/views", {
            "name": name,
            "schema": {"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "required": False, "type": "long"}]},
            "view-version": {
                "version-id": 1, "schema-id": 0, "timestamp-ms": int(time.time() * 1000),
                "summary": {}, "default-namespace": [p.schema],
                "representations": [
                    {"type": "sql", "sql": "SELECT id FROM ext_orders", "dialect": "trino"}],
                "storage-table": {"namespace": [p.schema], "name": "ext_storage"}},
            "properties": {} if owner is None else {"trino.run-as-owner": owner}})
        p.view(name, owner, p.schema)

    def allow(owner=("SELECT",), reader=()):
        views = "|".join(names)
        rules(p, grant("ext_orders", "etl", owner), grant("ext_orders", "alice", reader),
              grant(views, "alice"), grant(views, "etl", ALL),
              grant(views, "scheduler", ["UPDATE"]),
              authorization=[dict(original_user="etl", new_user="etl|dana")])

    reads = {name: f"SELECT id FROM {at(c, name)} ORDER BY id" for name in names}
    allow()
    c.reject(reads["ext_owned"], "'etl'", "ext_orders")
    c.reject(reads["ext_free"], "ext_orders")
    check("owner" not in c.last["error"]["message"].lower(), "the reader is checked directly")
    allow(owner=PROVIDE)
    c.expect(reads["ext_owned"], [[1], [2]])
    c.reject(reads["ext_free"], "ext_orders")
    allow(reader=["SELECT"])
    c.expect(reads["ext_free"], [[1], [2]])
    c.reject(reads["ext_owned"], "'etl'", "ext_orders")

    with unchanged(p):
        scheduler.sql(refresh(c, "ext_free"), "NOT_SUPPORTED")
    for name, owner in [("ext_owned", "dana"), ("ext_free", "etl"), ("ext_owned", "etl")]:
        before = p.snapshot("ext_storage", p.schema)
        etl.sql(transfer(c, name, owner))
        p.view(name, owner, p.schema)
        check(p.snapshot("ext_storage", p.schema) == before, "transfer changed the storage table")
    for name in names:
        with unchanged(p):
            scheduler.reject(refresh(c, name), "not managed by NovaRocks", error="NOT_SUPPORTED")
            etl.reject(ddl(c, name, f"SELECT id FROM {at(c, 'ext_orders')}", replace=True),
                       "NovaRocks-managed", error="NOT_SUPPORTED")


def inventory(p, c):
    """A visible view shows its definition and storage without any base right."""
    seed(p, c, "list")
    bob = c.as_user("bob")
    columns = ("SELECT storage_catalog, storage_schema, storage_table, definition "
               "FROM system.metadata.materialized_views WHERE "
               f"catalog_name='{catalog(c)}' AND schema_name='{p.schema}' AND name='list_rows'")
    system = table(".*", catalog="system", schema="jdbc|runtime|metadata", user="bob")
    [[store, schema, name, text]] = c.as_user("admin").sql(columns)
    check([store, schema] == [catalog(c), p.schema] and name and "list_orders" in text, "listing")
    if c.nova:
        check(name == storage(p, "list_rows"), "listed storage differs from REST")
    rules(p, system, grant("list_rows", "bob"), grant("list_rows", "etl", ALL))
    bob.expect(columns, [[store, schema, name, text]])
    bob.reject(f"SELECT id FROM {at(c, 'list_orders')}", "list_orders")
    bob.reject(f"SHOW CREATE MATERIALIZED VIEW {at(c, 'list_rows')}", "list_rows")
    [[shown]] = c.as_user("etl").sql(f"SHOW CREATE MATERIALIZED VIEW {at(c, 'list_rows')}")
    check("list_orders" in shown and "etl" not in shown, "the owner is not part of the statement")
    if c.nova:
        states = ("SELECT base_tables FROM system.runtime.materialized_view_states WHERE "
                  f"catalog_name='lake' AND schema_name='{p.schema}' AND name='list_rows'")
        bob.expect(states, [[[f"lake.{p.schema}.list_orders"]]])
    # Without schema rules every user owns every schema and sees its tables.
    rules(p, system, grant("list_orders", "bob"), schemas=[dict(user="admin", owner=True)])
    bob.expect(columns, [])


def run(p):
    p.schema = "g3"
    for c in p.clients:
        for case in (replace, transfers, inventory):
            p.verify(c, case)
        if not c.nova:
            p.verify(c, stock_ownerless)
    for case in (ownerless, foreign):
        p.verify(p.nova, case)
