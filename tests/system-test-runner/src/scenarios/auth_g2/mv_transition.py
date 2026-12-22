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

"""Preserve the same public views and private storage across policy restarts."""
from urllib.error import HTTPError

from client import access, check, table, wait_for

SESSION = {"X-Trino-Catalog": "lake", "X-Trino-Schema": "sales"}
BASE = "SELECT region, SUM(amount) FROM orders GROUP BY region"
AGG = "SELECT region, day, COUNT(*) AS c, SUM(amount) AS s FROM orders GROUP BY region, day"
LIST = ("SELECT storage_table FROM system.metadata.materialized_views "
        "WHERE catalog_name='lake' AND schema_name='sales' AND name=")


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
    wait_for(lambda: "rewritten with mv: agg_mv" in str(c.sql("EXPLAIN " + BASE, headers=SESSION)),
             "fresh rewrite not observed")
    p.log(rewritten=True)


def run(p):
    c = p.nova
    if p.stage == "mv-seed":
        seed(p, c)
        return
    plan = c.sql("EXPLAIN " + BASE, headers=SESSION)
    check("rewritten with mv" not in str(plan), "restricted query used a candidate")
    check(sorted(c.sql(BASE, headers=SESSION)) == [["east", 1806], ["north", 1800], ["west", 1800]],
          "base aggregate changed")
    c.sql("SELECT * FROM lake.sales.nested_mv", "NOT_SUPPORTED")
    create = "CREATE MATERIALIZED VIEW blocked AS " + AGG
    c.sql(create, "NOT_SUPPORTED", SESSION)
    try:
        p.metadata("blocked", kind="views")
    except HTTPError as err:
        check(err.code == 404, "check missing view")
    else:
        raise AssertionError("unexpected public view")
    for name in ["agg_mv", "stale_mv"]:
        [[storage]] = c.sql(LIST + f"'{name}'")
        before = p.snapshot(storage)
        original = p.metadata(name, kind="views")["metadata-location"]
        c.sql("SHOW CREATE MATERIALIZED VIEW lake.sales." + name)
        read = "SELECT * FROM lake.sales." + name
        refresh = "REFRESH MATERIALIZED VIEW lake.sales." + name
        repartition = ("ALTER MATERIALIZED VIEW lake.sales." + name +
                       " SET PROPERTIES partitioning = ARRAY['truncate(region, 2)']")
        for stmt in [read, "SELECT * FROM (" + read + ") m",
                     "SELECT * FROM lake.sales." + storage, refresh, repartition]:
            c.sql(stmt, "NOT_SUPPORTED")
        c.as_user("scheduler").sql(refresh, "NOT_SUPPORTED")
        if p.stage == "mv-system":
            p.policy(access(table(denied=["amount"])))
            c.denied(BASE, SESSION)
            c.denied(create, SESSION)
            for stmt in [read, refresh, repartition, "DROP MATERIALIZED VIEW lake.sales." + name]:
                c.denied(stmt)
            p.policy()
        check(p.snapshot(storage) == before and
              p.metadata(name, kind="views")["metadata-location"] == original, "MV changed")
        if p.stage == "mv-system":
            c.sql("DROP MATERIALIZED VIEW lake.sales." + name)
            c.expect(LIST + f"'{name}'", [])
