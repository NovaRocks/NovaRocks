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

"""Refresh as the caller, on every refresh path and across an in-flight refresh."""
from contextlib import nullcontext
from copy import deepcopy
import json

from client import ALL, PROVIDE, check
from mvs import (FULL, append, at, ddl, grant, head, lake, partition, refresh, rows,
                 rules, same, seed, steps, storage, unchanged, version)

BOTH = ("rows", "totals")


def limited(p, prefix, base=("SELECT",), denied=(), refresher=("UPDATE",), extra=()):
    views = f"{prefix}_(rows|totals)"
    rules(p, *extra, grant(prefix + "_orders", "scheduler", base, denied=denied),
          grant(views, "scheduler", refresher), grant(views, "carol", ["OWNERSHIP"]))


def identity(p, c):
    private = seed(p, c, "who")
    scheduler = c.as_user("scheduler")
    names = ["who_" + kind for kind in BOTH]
    views = {name: p.view(name, "etl", p.schema) for name in names} if c.nova else {}

    def refused(*objects):
        for name in names:
            with unchanged(p) if c.nova else nullcontext():
                for prefix in ("", "EXPLAIN "):
                    scheduler.reject(prefix + refresh(c, name), *objects)
                    error = scheduler.last["error"]
                    check("Materialized view owner" not in error["message"], "wrong principal")
                    check(not error.get("errorLocation"), "stored SQL position in refresh error")

    limited(p, "who", refresher=[])
    for name in names:
        with unchanged(p) if c.nova else nullcontext():
            scheduler.reject(refresh(c, name), "Cannot refresh", name)
    limited(p, "who", base=[], extra=[grant("who_orders", "etl")])
    refused("who_orders")
    append(c, "who_orders", 3)
    refused("who_orders")
    limited(p, "who", denied=["amount"])
    refused("who_orders")

    # Only group membership changes between POST and dispatch.
    rules(p, grant("who_orders", ".*", group="jobs"),
          grant("who_(rows|totals)", "scheduler", ["UPDATE"]))
    pending = [scheduler.submit(refresh(c, name)) for name in names]
    check(all(page.get("nextUri") and not page.get("data") for page, _ in pending),
          "expected unconsumed refresh responses")
    try:
        p.groups("scheduler")
        for first in pending:
            scheduler.finish(first)
        refused("who_orders")
    finally:
        p.groups()
    for name in names:
        same(c, name, "who_orders")

    # The caller now reads directly. The target owner has no source privileges.
    append(c, "who_orders", 4)
    limited(p, "who")
    for name in names:
        before = {key: head(p, key.split("/")[1]) for key in private.get(name, [])}
        with unchanged(p) if c.nova else nullcontext():
            check(scheduler.sql("EXPLAIN " + refresh(c, name)), "missing refresh plan")
        scheduler.sql(refresh(c, name))
        for key, snapshot in before.items():
            check(steps(p, key.split("/")[1], snapshot), f"{key} did not advance")
        if c.nova:
            check(p.view(name, "etl", p.schema) == views[name], "refresh changed the public view")
        same(c, name, "who_orders")


def paths(p, c):
    seed(p, c, "path")
    scheduler, carol = c.as_user("scheduler"), c.as_user("carol")
    names = ["path_" + kind for kind in BOTH]

    def commands(name):
        return [(scheduler, refresh(c, name), None),
                (scheduler, "EXPLAIN " + refresh(c, name), None),
                (scheduler, refresh(c, name), FULL),
                (carol, partition(c, name), None)]

    # First without new data, then with one row waiting.
    for number in (None, 3):
        if number:
            append(c, "path_orders", number)
        limited(p, "path", base=[])
        for name in names:
            with unchanged(p):
                for actor, sql, headers in commands(name):
                    actor.reject(sql, "path_orders", headers=headers)
    for name in names:
        limited(p, "path")
        incremental, plan, full, repartition = commands(name)
        table = storage(p, name)
        with unchanged(p):
            check("MV refresh: " in str(plan[0].sql(plan[1])), "missing refresh plan")
        incremental[0].sql(incremental[1])
        with unchanged(p):
            incremental[0].sql(incremental[1])
        same(c, name, "path_orders")
        append(c, "path_orders", 4 if name.endswith("rows") else 5)
        before = head(p, table)
        full[0].sql(full[1], headers=full[2])
        operations = steps(p, table, before)
        check(operations if name.endswith("totals") else operations == ["append", "delete"],
              "full refresh did not replace the rows")
        same(c, name, "path_orders")
        with unchanged(p):
            carol.reject(repartition[1], "path_orders")
        limited(p, "path", extra=[grant("path_orders", "carol")])
        repartition[0].sql(repartition[1])
        doc = p.metadata(table, p.schema)["metadata"]
        spec = next(s for s in doc["partition-specs"] if s["spec-id"] == doc["default-spec-id"])
        check([f["transform"] for f in spec["fields"]] == ["truncate[2]"], "storage partitioning")
        p.view(name, "etl", p.schema)
        same(c, name, "path_orders")


def reset(p, c):
    """A new output shape makes the next refresh rebuild the storage first."""
    seed(p, c, "reset")
    scheduler, etl = c.as_user("scheduler"), c.as_user("etl")
    base = at(c, "reset_orders")
    for name, body, expected in [
            ("reset_rows", f"SELECT id, amount * 2 AS twice FROM {base}", [[1, 20], [2, 40]]),
            ("reset_totals", f"SELECT region, sum(amount) AS total FROM {base} GROUP BY region",
             [["east", 10], ["west", 20]])]:
        p.policy()
        etl.sql(ddl(c, name, body, replace=True))
        limited(p, "reset", base=[])
        with unchanged(p):
            scheduler.reject(refresh(c, name), "reset_orders")
        limited(p, "reset")
        scheduler.sql(refresh(c, name))
        p.view(name, "etl", p.schema)
        with unchanged(p):
            scheduler.sql(refresh(c, name))
        c.as_user("admin").expect(f"SELECT * FROM {at(c, name)} ORDER BY 1", expected)


def invoker(p, c):
    """The caller reads an INVOKER view, and whatever it reads now."""
    bob, scheduler = c.as_user("bob"), c.as_user("scheduler")
    admin = c.as_user("admin")
    seed(p, c, "inv")
    for name, factor in [("inv_hidden", 100), ("inv_open", 1000)]:
        admin.sql(f"CREATE TABLE {at(c, name)} WITH (format_version = 3) AS "
                  f"SELECT id, amount * {factor} AS amount FROM {at(c, 'inv_orders')}")
    source = f"VIEW {at(c, 'inv_source')} SECURITY INVOKER AS SELECT id, amount FROM "
    bob.sql("CREATE " + source + at(c, "inv_orders"))
    p.view("inv_source", None, p.schema)
    c.as_user("etl").sql(ddl(c, "inv_mv", f"SELECT id, amount FROM {at(c, 'inv_source')}"))

    def allow(view=("SELECT",), base=("SELECT",)):
        rules(p, grant("inv_.*", "bob", ALL), grant("inv_mv", "scheduler", ["UPDATE"]),
              grant("inv_source", "scheduler", view), grant("inv_orders", "scheduler", base),
              grant("inv_open", "scheduler"))

    def refused(name):
        with unchanged(p):
            scheduler.reject(refresh(c, "inv_mv"), name)

    def refreshed(expected):
        scheduler.sql(refresh(c, "inv_mv"))
        admin.expect(f"SELECT id, amount FROM {at(c, 'inv_mv')} ORDER BY id", expected)

    allow(view=[])
    refused("inv_source")
    allow(base=[])
    refused("inv_orders")
    allow()
    refreshed([[1, 10], [2, 20]])
    bob.sql("CREATE OR REPLACE " + source + at(c, "inv_hidden"))
    refused("inv_hidden")
    bob.sql("CREATE OR REPLACE " + source + at(c, "inv_open"))
    refreshed([[1, 10000], [2, 20000]])


# The scenario owner holds three refreshes under these rules, changes each view
# while its refresh waits, and then releases it. See auth_g2.rs.
HELD = ["held_rows", "held_totals", "held_swap"]


def held_rules(p, carol=("SELECT",)):
    views = "|".join(HELD)
    rules(p, grant("held_orders", "etl|scheduler"), grant("held_orders", "carol", carol),
          grant(views, "alice"),
          grant(views, "scheduler", ["UPDATE"]), grant(views, "etl|carol", ALL),
          authorization=[dict(original_user="etl", new_user="dana")])


def holds(p, c):
    private = seed(p, c, "held", bulk=True)
    c.as_user("etl").sql(ddl(c, "held_swap", rows(c, "held_orders")))
    c.as_user("etl").sql(refresh(c, "held_swap"))
    append(c, "held_orders", 3)
    record = {"private": private, "lake": lake(p), "views": {
        name: p.view(name, "etl", p.schema)["metadata"] for name in HELD}}
    (p.files / "holds.json").write_text(json.dumps(record))
    # These rules stay in force while the scenario owner runs its statements.
    held_rules(p)


def held(p, c):
    record = json.loads((p.files / "holds.json").read_text())
    outcomes = {r["view"]: r for r in json.loads((p.root / "mv-refresh-holds.json").read_text())}
    check(sorted(outcomes) == sorted(HELD), "missing held refresh")
    scheduler = c.as_user("scheduler")
    known = " WHERE id < 1000 ORDER BY id"
    old = [[1, "east", 10], [2, "west", 20], [3, "east", 30]]
    for name in HELD[:2]:
        check(outcomes[name]["refresh"] is None, f"{name} refresh failed after a transfer")
        # Only the owner changed, and the result computed by scheduler is in place.
        expected = deepcopy(record["views"][name])
        expected["properties"]["trino.run-as-owner"] = "dana"
        check(p.view(name, "dana", p.schema)["metadata"] == expected, "transfer changed the view")
        for key in record["private"][name]:
            published = steps(p, key.split("/")[1], record["lake"][key][1])
            if "_mv_state_" in key:
                check(published, f"{key} did not receive the held state")
            else:
                # The planner may prefer a full refresh for the small row view.
                check(len(published) == 1 or name == "held_rows" and published == ["append", "delete"],
                      f"{key} did not receive exactly the held result")
    held_rules(p)
    c.expect(f"SELECT id, region, amount FROM {at(c, 'held_rows')}{known}", old)
    c.expect(f"SELECT c, s FROM {at(c, 'held_totals')} WHERE region = 'east'", [[2, 40]])
    for name in HELD[:2]:
        with unchanged(p):
            scheduler.sql(refresh(c, name))
    append(c, "held_orders", 4)
    for name in HELD[:2]:
        c.reject(f"SELECT * FROM {at(c, name)} LIMIT 1", "'dana'", "held_orders")
    for name in HELD[:2]:
        table = storage(p, name)
        before = head(p, table)
        planned = scheduler.sql("EXPLAIN " + refresh(c, name))
        scheduler.sql(refresh(c, name))
        if name == "held_totals":
            check("FullReplace" not in planned[0][0], "a transfer forced a full refresh")
            check(len(steps(p, table, before)) == 1, "a transfer forced a full refresh")
        same(c, name, "held_orders")
        c.sql(f"SELECT * FROM {at(c, name)} LIMIT 1")
    replaced(p, c, scheduler, outcomes["held_swap"], known)


def replaced(p, c, scheduler, outcome, known):
    """Either outcome of the old refresh leaves the new definition and owner in charge."""
    p.log(replaced_refresh=outcome["refresh"])
    check(outcome["refresh"] != "PERMISSION_DENIED", "the old refresh was checked again")
    p.view("held_swap", "carol", p.schema)
    check("* 10" in str(version(p, "held_swap")["representations"]), "replacement was lost")
    read = f"SELECT id, amount FROM {at(c, 'held_swap')}{known}"
    new = [[1, 100], [2, 200], [3, 300], [4, 400]]
    held_rules(p)
    c.reject(read, "'carol'", "held_orders")
    held_rules(p, carol=PROVIDE)
    c.expect(read, new)
    held_rules(p, carol=[])
    scheduler.sql(refresh(c, "held_swap"))
    c.expect(read, new)
    admin = c.as_user("admin")
    admin.expect(f'SELECT id, amount FROM {at(c, storage(p, "held_swap"))}{known}', new)
    admin.expect(f'SELECT count(*) FROM {at(c, storage(p, "held_swap"))}', [[20004]])


def run(p):
    p.schema = "g3_held" if p.stage in ("view-mv-holds", "view-mv-held") else "g3"
    if p.stage == "view-mv-holds":
        holds(p, p.nova)
    elif p.stage == "view-mv-held":
        held(p, p.nova)
    else:
        p.groups()
        for c in p.clients:
            p.verify(c, identity)
        for case in (paths, reset, invoker):
            p.verify(p.nova, case)
