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

"""Use the same public views and private storage across policy restarts."""
from urllib.error import HTTPError

from client import ALL, access, check, table, wait_for

SESSION = {"X-Trino-Catalog": "lake", "X-Trino-Schema": "sales"}
BASE = "SELECT region, SUM(amount) FROM orders GROUP BY region"
AGG = "SELECT region, day, COUNT(*) AS c, SUM(amount) AS s FROM orders GROUP BY region, day"
LIST = ("SELECT storage_table FROM system.metadata.materialized_views "
        "WHERE catalog_name='lake' AND schema_name='sales' AND name=")
# Each stage asks for a different layout, so every repartition publishes storage.
LAYOUT = {"other-file": "truncate(region, 2)", "other-read-only": "bucket(region, 4)",
          "mv-system": "truncate(region, 3)"}


def rewritten(p, c):
    # Both views have this definition. Either one may answer once both are fresh.
    wait_for(lambda: "rewritten with mv: " in str(c.sql("EXPLAIN " + BASE, headers=SESSION)),
             "fresh rewrite not observed")
    p.log(rewritten=True)


def seed(p, c):
    c.sql("CREATE SCHEMA lake.sales")
    c.sql("CREATE TABLE lake.sales.orders (id BIGINT NOT NULL, region VARCHAR, day VARCHAR,"
          " amount BIGINT) WITH (format_version = 3)")
    c.sql("INSERT INTO lake.sales.orders SELECT i, CASE WHEN i % 3 = 0 THEN 'east' "
          "WHEN i % 3 = 1 THEN 'west' ELSE 'north' END, CASE WHEN i % 2 = 0 THEN 'd1' "
          "ELSE 'd2' END, CAST(i % 10 AS BIGINT) FROM TABLE(sequence(1,1200)) t(i)")
    c.sql("CREATE MATERIALIZED VIEW stale_mv AS " + AGG, headers=SESSION)
    c.sql("REFRESH MATERIALIZED VIEW lake.sales.stale_mv")
    c.sql("INSERT INTO lake.sales.orders VALUES (100001, 'east', 'd3', 6)")
    c.sql("CREATE MATERIALIZED VIEW agg_mv AS " + AGG, headers=SESSION)
    c.sql("REFRESH MATERIALIZED VIEW lake.sales.agg_mv")
    c.sql("CREATE VIEW nested_mv AS SELECT region FROM agg_mv", headers=SESSION)
    c.expect("SELECT count(*) FROM lake.sales.nested_mv", [[7]])
    rewritten(p, c)


def absent(p, name):
    try:
        p.metadata(name, kind="views")
    except HTTPError as err:
        check(err.code == 404, "check missing view")
    else:
        raise AssertionError("unexpected public view")


def state(p, c, name):
    [[storage]] = c.as_user("admin").sql(LIST + f"'{name}'")
    return storage, p.snapshot(storage), p.metadata(name, kind="views")["metadata-location"]


def commands(p, name):
    view = "lake.sales." + name
    return ("SELECT * FROM " + view, "REFRESH MATERIALIZED VIEW " + view,
            f"ALTER MATERIALIZED VIEW {view} SET PROPERTIES partitioning = ARRAY['{LAYOUT[p.stage]}']")


def denied(p, c):
    """Rules that hide one column and every view reject each operation unchanged."""
    p.policy(access(table(denied=["amount"])))
    before = {name: state(p, c, name) for name in ("agg_mv", "stale_mv")}
    create = "CREATE MATERIALIZED VIEW blocked AS " + AGG
    c.denied(BASE, SESSION)
    c.denied(create, SESSION)
    absent(p, "blocked")
    c.denied("SELECT * FROM lake.sales.nested_mv")
    for name, (storage, _, _) in before.items():
        read, refresh, repartition = commands(p, name)
        for stmt in [read, "SELECT * FROM lake.sales." + storage, refresh, repartition,
                     "DROP MATERIALIZED VIEW lake.sales." + name]:
            c.denied(stmt)
        c.as_user("scheduler").denied(refresh)
    check({name: state(p, c, name) for name in before} == before, "MV changed")
    # The owner keeps every right on its objects. The scheduler can refresh and read the source.
    p.policy(access(table(".*", rights=ALL), table(".*_mv", user="scheduler", rights=["UPDATE"]),
                    table("orders", user="scheduler")))


def allowed(p, c):
    rewritten(p, c)
    check(sorted(c.sql(BASE, headers=SESSION)) == [["east", 1806], ["north", 1800], ["west", 1800]],
          "base aggregate changed")
    c.expect("SELECT count(*) FROM lake.sales.nested_mv", [[7]])
    # This stage's own view goes through the whole lifecycle.
    own = p.stage.replace("-", "_") + "_mv"
    c.sql(f"CREATE MATERIALIZED VIEW {own} AS " + AGG, headers=SESSION)
    p.view(own, "alice", "sales")
    c.as_user("scheduler").sql("REFRESH MATERIALIZED VIEW lake.sales." + own)
    c.expect("SELECT count(*), sum(s) FROM lake.sales." + own, [[7, 5406]])
    for name in ["agg_mv", "stale_mv"]:
        storage, before, _ = state(p, c, name)
        c.sql("SHOW CREATE MATERIALIZED VIEW lake.sales." + name)
        read, refresh, repartition = commands(p, name)
        c.as_user("scheduler").sql(refresh)
        c.sql(repartition)
        check(p.snapshot(storage) != before, "repartition did not publish")
        for source in ["lake.sales." + name, f"({read}) m", "lake.sales." + storage]:
            c.expect("SELECT count(*), sum(s) FROM " + source, [[7, 5406]])
    rewritten(p, c)
    c.sql("DROP MATERIALIZED VIEW lake.sales." + own)
    c.as_user("admin").expect(LIST + f"'{own}'", [])
    absent(p, own)


def run(p):
    c = p.nova
    if p.stage == "mv-seed":
        seed(p, c)
        return
    if p.stage == "mv-system":
        denied(p, c)
    allowed(p, c)
    if p.stage == "mv-system":
        for name in ["agg_mv", "stale_mv"]:
            c.sql("DROP MATERIALIZED VIEW lake.sales." + name)
            c.as_user("admin").expect(LIST + f"'{name}'", [])
