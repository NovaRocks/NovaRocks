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

"""Read stored results directly and expand outdated definitions as their owners."""
import json
from contextlib import nullcontext
from urllib.parse import quote

from client import ALL, PROVIDE, check, table, wait_for
from mvs import (append, at, catalog, ddl, grant, head, orders, refresh, rows, rules, seed,
                 storage, unchanged)

PRIVATE = "__novarocks_mv_(storage|state)_.*"


def create(p, c):
    p.policy()
    orders(c, "new_orders")
    sql = ddl(c, "new_rows", rows(c, "new_orders"))
    count = ("SELECT count(*) FROM system.metadata.materialized_views WHERE "
             f"catalog_name='{catalog(c)}' AND schema_name='{p.schema}' AND name='new_rows'")
    rules(p, grant("new_rows", "etl", ALL))
    with unchanged(p):
        c.as_user("etl").reject(sql, "new_orders")
    c.as_user("admin").expect(count, [[0]])
    rules(p, grant("new_rows", "etl", ALL), grant("new_orders", "etl"))
    c.as_user("etl").sql(sql)
    c.as_user("admin").expect(count, [[1]])
    if c.nova:
        p.view("new_rows", "etl", p.schema)
        storage(p, "new_rows")


def stored(p, c):
    """A usable result needs no right on the base table, not even for its owner."""
    seed(p, c, "old")
    for kind, expected in [("rows", [[1, "east", 10], [2, "west", 20]]),
                           ("totals", [["east", 1, 10], ["west", 1, 20]])]:
        name = "old_" + kind
        read = f"SELECT * FROM {at(c, name)} ORDER BY 1"
        rules(p, grant(name, "alice"), grant("old_orders", "alice|etl", []))
        c.expect(read, expected)
        rules(p, grant(name, "alice", []), grant("old_orders", "alice|etl", []))
        c.reject(read, name)
        check("old_orders" not in c.last["error"]["message"], "view denial exposed its source")


def inside_grace(p, c):
    """A stale source needs no grants when a named read still uses storage."""
    p.policy()
    orders(c, "grace_orders")
    name = "grace_rows"
    owner = c.as_user("etl")
    owner.sql(f"CREATE MATERIALIZED VIEW {at(c, name)} GRACE PERIOD INTERVAL '1' DAY "
              f"WHEN STALE FAIL AS {rows(c, 'grace_orders')}")
    if c.nova:
        p.view(name, "etl", p.schema)
    owner.sql(refresh(c, name))
    append(c, "grace_orders", 3)
    read = f"SELECT id FROM {at(c, name)} ORDER BY id"
    rules(p, grant(name, "alice"), grant("grace_orders", "alice|etl", []))
    c.expect(read, [[1], [2]])
    rules(p, grant(name, "alice", []), grant("grace_orders", "alice|etl", []))
    c.reject(read, name)
    check("grace_orders" not in c.last["error"]["message"], "view denial exposed its source")


def outdated(p, c):
    seed(p, c, "late")
    append(c, "late_orders", 3)
    new = [[1], [2], [3]]
    read = f"SELECT id FROM {at(c, 'late_rows')} ORDER BY id"

    def allow(rights, **more):
        rules(p, grant("late_orders", "etl", rights), grant("late_rows", "alice|etl"), **more)

    for rights in (["SELECT"], PROVIDE):
        allow(rights)
        c.as_user("etl").expect(read, new)
        if rights == PROVIDE:
            c.expect(read, new)
        else:
            c.reject(read, "'etl'", "late_orders")
    if p.stage != "view-mv-catalog":
        # Catalog rule files have no catalog access levels.
        for level in ("all", "read-only"):
            allow(PROVIDE, catalogs=[dict(user="etl", catalog="lake|mv", allow=level),
                                     dict(catalog=".*", allow="all")])
            c.as_user("etl").expect(read, new)
            if level == "all":
                c.expect(read, new)
            else:
                c.reject(read, "'etl'" if c.nova else "View owner", "late_orders")


def chain(p, act, needs, *fixed):
    """All listed rights suffice together. Removing any one is refused by name.

    A need is (object, user, delegated). A delegated check requires GRANT_SELECT,
    so removing it leaves SELECT in place.
    """
    for missing in (None, *range(len(needs))):
        granted = []
        for i, (name, user, delegated) in enumerate(needs):
            full, reduced = (PROVIDE, ["SELECT"]) if delegated else (["SELECT"], [])
            granted.append(grant(name, user, reduced if i == missing else full))
        rules(p, *fixed, *granted)
        if missing is None:
            act(None)
            continue
        name, user, delegated = needs[missing]
        if delegated:
            act([name, f"View owner '{user}'"])
        else:
            act([name])


def nested(p, c):
    seed(p, c, "nest", inline=True)
    dana, etl, carol = (c.as_user(user) for user in ("dana", "etl", "carol"))
    base = at(c, "nest_orders")
    etl.sql(f"CREATE VIEW {at(c, 'nest_v_etl')} AS SELECT id FROM {base}")
    dana.sql(f"CREATE VIEW {at(c, 'nest_v_dana')} AS SELECT id FROM {base}")
    c.as_user("bob").sql(
        f"CREATE VIEW {at(c, 'nest_v_inv')} SECURITY INVOKER AS SELECT id FROM {base}")
    dana.sql(f"CREATE VIEW {at(c, 'nest_v_over')} AS SELECT id FROM {at(c, 'nest_rows')}")
    # Never refreshed, so every use of it expands its definition.
    etl.sql(ddl(c, "nest_raw", f"SELECT id FROM {base}", inline=True))
    scheduler = c.as_user("scheduler")
    chains = [
        ("nest_mv_plain", etl, "nest_orders", []),
        ("nest_mv_etl", etl, "nest_v_etl", [("nest_orders", "etl", True)]),
        ("nest_mv_dana", etl, "nest_v_dana", [("nest_orders", "dana", True)]),
        ("nest_mv_inv", etl, "nest_v_inv", [("nest_orders", "scheduler", False)]),
        ("nest_weekly", carol, "nest_rows", []),
        ("nest_weekly_raw", carol, "nest_raw", [("nest_orders", "etl", True)]),
        ("nest_mixed", carol, "nest_v_over", [("nest_rows", "dana", True)]),
    ]
    for name, owner, source, _ in chains:
        owner.sql(ddl(c, name, f"SELECT id FROM {at(c, source)}"))

    def exercise(name, runner, needs):
        def run_refresh(objects):
            if objects is None:
                runner.sql(refresh(c, name))
                target = storage(p, name) if c.nova else name
                c.as_user("admin").expect(f"SELECT id FROM {at(c, target)} ORDER BY id", [[1], [2]])
            else:
                with unchanged(p) if c.nova else nullcontext():
                    runner.reject(refresh(c, name), *objects)

        chain(p, run_refresh, needs, grant(name, runner.user, ["UPDATE"]))

    for name, _, source, inner in chains:
        exercise(name, scheduler, [(source, scheduler.user, False), *inner])
    for name, source in [("nest_mv_etl", "nest_v_etl"), ("nest_weekly_raw", "nest_raw")]:
        exercise(name, etl, [(source, "etl", False), ("nest_orders", "etl", False)])

    for number, needs in [(None, []), (3, [("nest_orders", "etl", True)])]:
        if number:
            append(c, "nest_orders", number)
        expected = [[1], [2]] + ([[number]] if number else [])

        def read(objects):
            sql = f"SELECT id FROM {at(c, 'nest_v_over')} ORDER BY id"
            if objects is None:
                c.expect(sql, expected)
            else:
                c.reject(sql, *objects)

        chain(p, read, [("nest_v_over", "alice", False), ("nest_rows", "dana", True), *needs])


def stale_upstream(p, c):
    """A named read and a downstream refresh can use different inputs."""
    p.policy()
    admin, etl, scheduler = (c.as_user(user) for user in ("admin", "etl", "scheduler"))
    orders(c, "source_orders")
    names = [("failing", "'0' SECOND"), ("retained", "'1' DAY")]
    for name, interval in names:
        etl.sql(f"CREATE MATERIALIZED VIEW {at(c, name)} GRACE PERIOD INTERVAL {interval} "
                f"WHEN STALE FAIL AS SELECT amount FROM {at(c, 'source_orders')}")
        etl.sql(refresh(c, name))
        admin.sql(ddl(c, name + "_child", f"SELECT sum(amount) AS n FROM {at(c, name)}"))
    admin.sql(f"INSERT INTO {at(c, 'source_orders')} VALUES (3, 'west', 6)")

    def allow(rights):
        rules(p, grant(".*_child", "scheduler", ["UPDATE"]),
              grant("failing|retained", "scheduler"), grant("source_orders", "etl", rights))

    allow(["SELECT"])
    scheduler.expect(f"SELECT sum(amount) FROM {at(c, 'retained')}", [[30]])
    scheduler.reject(f"SELECT amount FROM {at(c, 'failing')}", error="VIEW_IS_STALE")
    if c.nova:
        before = {name: head(p, storage(p, name)) for name, _ in names}
        with unchanged(p):
            scheduler.reject(refresh(c, "retained_child"), "source_orders", "'etl'")
        allow(PROVIDE)
        for name, _ in names:
            child = name + "_child"
            scheduler.sql(refresh(c, child))
            admin.expect(f"SELECT n FROM {at(c, storage(p, child))}", [[36]])
            check(head(p, storage(p, name)) == before[name], "downstream refresh rewrote its input")
    else:
        scheduler.sql(refresh(c, "retained_child"))
        admin.expect(f"SELECT n FROM {at(c, 'retained_child')}", [[30]])
        allow(PROVIDE)
        scheduler.reject(refresh(c, "failing_child"), error="VIEW_IS_STALE")


def columns(p, c):
    """CREATE VIEW and DESCRIBE OUTPUT use the stored result under the same rule."""
    seed(p, c, "col")
    query = f"SELECT id, region, amount AS paid FROM {at(c, 'col_rows')}"
    prepared = {"X-Trino-Prepared-Statement": "q=" + quote(query, safe="")}
    describe = "DESCRIBE OUTPUT q"

    def allow(rights):
        rules(p, grant("col_orders", "etl", rights), grant("col_rows", "alice"),
              grant("col_view_.*", "alice", ALL))

    def accepted(name):
        c.sql(f"CREATE VIEW {at(c, name)} AS {query}")
        if c.nova:
            p.view(name, "alice", p.schema)
        described = c.sql(describe, headers=prepared)
        check([row[0] for row in described] == ["id", "region", "paid"], "described columns")

    allow(["SELECT"])
    accepted("col_view_stored")
    c.expect(f"SELECT count(*) FROM {at(c, 'col_view_stored')}", [[2]])
    append(c, "col_orders", 3)
    with unchanged(p):
        c.reject(f"CREATE VIEW {at(c, 'col_view_late')} AS {query}", "'etl'", "col_orders")
        c.reject(describe, "'etl'", "col_orders", headers=prepared)
    c.reject(f"SELECT count(*) FROM {at(c, 'col_view_stored')}", "'etl'", "col_orders")
    allow(PROVIDE)
    # Without OR REPLACE this also shows that the rejected statement left nothing.
    accepted("col_view_late")
    for name in ("col_view_stored", "col_view_late"):
        c.expect(f"SELECT count(*) FROM {at(c, name)}", [[3]])


def rewrite(p, c):
    """Only the rights of the original query count when a stored result answers it."""
    p.policy()
    etl = c.as_user("etl")
    c.as_user("admin").sql(
        f"CREATE TABLE {at(c, 'facts')} (id bigint NOT NULL, region varchar, day varchar, "
        "amount bigint) WITH (format_version = 3)")
    c.as_user("admin").sql(
        f"INSERT INTO {at(c, 'facts')} SELECT i, CASE WHEN i % 3 = 0 THEN 'east' "
        "WHEN i % 3 = 1 THEN 'west' ELSE 'north' END, CASE WHEN i % 2 = 0 THEN 'd1' ELSE 'd2' END, "
        "CAST(i % 10 AS bigint) FROM TABLE(sequence(1, 1200)) t(i)")
    etl.sql(ddl(c, "facts_mv", "SELECT region, day, count(*) AS c, sum(amount) AS s "
                               f"FROM {at(c, 'facts')} GROUP BY region, day"))
    etl.sql(refresh(c, "facts_mv"))
    query = f"SELECT region, sum(amount) FROM {at(c, 'facts')} GROUP BY region ORDER BY region"
    rules(p, grant("facts", "etl"))
    wait_for(lambda: "rewritten with mv: facts_mv" in str(etl.sql("EXPLAIN " + query)),
             "query was not rewritten under file rules")
    etl.expect(query, [["east", 1800], ["north", 1800], ["west", 1800]])
    etl.reject(f"SELECT region FROM {at(c, 'facts_mv')}", "facts_mv")
    if c.nova:
        def io(statement):
            doc = json.loads(etl.sql("EXPLAIN (TYPE IO) " + statement)[0][0])
            names = [e["table"]["schemaTable"]["table"] for e in doc["inputTableColumnInfos"]]
            check(names == ["facts_mv"], "expected only the public rewritten input")
            check("__novarocks_mv_" not in str(doc), "hidden MV input escaped")
            return doc["inputTableColumnInfos"][0]["constraint"]

        io(query)
        etl.reject("EXPLAIN (FORMAT JSON) " + query, "Cannot display protected plan details")
        filtered = query.replace(" GROUP BY", " WHERE region='east' GROUP BY")
        check("rewritten with mv: facts_mv" in str(etl.sql("EXPLAIN " + filtered)),
              "filtered read must use the same publication")
        etl.reject("EXPLAIN (TYPE IO) " + filtered, "Cannot display protected plan details")
        rules(p, grant("facts", "etl"), schemas=[])
        check("rewritten with mv: facts_mv" in str(etl.sql("EXPLAIN " + query)),
              "hiding metadata should not disable rewriting")
        etl.reject("EXPLAIN (TYPE IO) " + query, "Cannot display protected plan details")
        etl.reject("EXPLAIN (FORMAT JSON) " + query, "Cannot display protected plan details")
        rules(p, grant("facts", "etl"), grant("facts_mv", "etl"))
        tree = etl.sql("EXPLAIN (FORMAT JSON) " + query)[0][0]
        check("facts_mv" in tree and "__novarocks_mv_" not in tree,
              "expected only the public MV identity in the distributed plan")
        check(io(filtered)["columnConstraints"][0]["columnName"] == "region",
              "rewritten predicate lost its public column")
    rules(p, grant("facts", "etl", denied=["amount"]), grant("facts_mv", "etl"))
    if c.nova:
        etl.reject("EXPLAIN (TYPE IO) " + query, "facts")
    for sql in (query, "EXPLAIN " + query):
        etl.reject(sql, "facts")
    etl.expect(f"SELECT count(*) FROM {at(c, 'facts_mv')}", [[6]])


def private_tables(p, c):
    """Direct reads of the storage follow ordinary table rules."""
    names = [key.split("/")[1] for key in seed(p, c, "raw")["raw_totals"]]
    check(len(names) == 2, "aggregate storage and state")
    served = storage(p, "raw_totals")
    reads = [f'SELECT count(*) FROM {at(c, name)}' for name in names]
    reads.append(f'SELECT count(*) FROM {catalog(c)}.{p.schema}."{served}$files"')
    read = f"SELECT * FROM {at(c, 'raw_totals')} ORDER BY region"
    expected = [["east", 1, 10], ["west", 1, 20]]
    broad = [grant("raw_totals", "scheduler", ["UPDATE"]), grant("raw_orders", "scheduler"),
             grant(".*", "alice|etl")]
    hidden = [table(PRIVATE, user="admin", rights=["SELECT", "OWNERSHIP"], schema=".*"),
              table(PRIVATE, user=".*", rights=[], schema=".*")]
    rules(p, *hidden, *broad)
    for user in ("alice", "etl"):
        actor = c.as_user(user)
        for sql in reads:
            actor.reject(sql, "__novarocks_mv_")
        actor.expect(read, expected)
    for sql in reads:
        check(c.as_user("admin").sql(sql)[0][0] > 0, "administrator reads private tables")
    append(c, "raw_orders", 3)
    c.as_user("scheduler").sql(refresh(c, "raw_totals"))
    c.expect(read, [["east", 2, 40], ["west", 1, 20]])
    rules(p, *broad)
    for user in ("alice", "etl"):
        for sql in reads:
            check(c.as_user(user).sql(sql)[0][0] > 0, "a broad grant covers private tables")
    c.expect(f"SELECT region, c, s FROM {at(c, served)} ORDER BY region",
             [["east", 2, 40], ["west", 1, 20]])


def run(p):
    if p.stage == "view-mv-catalog":
        # The same reads, with rules configured only inside each catalog.
        p.schema = "g3_catalog"
        for c in p.clients:
            for case in (create, stored, inside_grace, outdated, columns):
                p.verify(c, case)
        return
    p.schema = "g3"
    for c in p.clients:
        for case in (create, stored, inside_grace, outdated, nested, stale_upstream, columns):
            p.verify(c, case)
    for case in (rewrite, private_tables):
        p.verify(p.nova, case)
