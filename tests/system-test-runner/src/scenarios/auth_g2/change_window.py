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

"""Spark-authored snapshots and positionally aliased event columns."""
from collections import Counter
import os
from pathlib import Path
import subprocess

from client import access, check, table


def prepare(p, phase):
    script = Path(__file__).resolve().parents[4] / "sql/fixtures/iceberg-table-changes/prepare.sh"
    extra = p.files / "mv-rest.conf"
    extra.write_text("spark.sql.catalog.ice_rest.uri http://rest-mv:8181\n"
                     f"spark.sql.catalog.ice_rest.warehouse {p.fixture['warehouse']}\n")
    env = dict(os.environ, NOVA_ENV_REST_ENV_FILE=p.fixture["spark"],
               NOVAROCKS_SPARK_EXTRA_DEFAULTS=str(extra))
    result = subprocess.run([script, phase, "sales", "orders"], env=env,
                            timeout=300, capture_output=True)
    p.log(spark=phase, code=result.returncode, warehouse=p.fixture["warehouse"])
    check(result.returncode == 0 and b"TRC10_FIXTURE_READY" in result.stdout, "Spark " + phase)


def rules(p, system, catalog, deny_function=None):
    fn = dict(schema="system", function="table_changes", privileges=["GRANT_EXECUTE"])
    rights = ["GRANT_SELECT"]
    p.policy(access(table(denied=system, rights=rights),
                    catalogs=[{"catalog": "lake", "allow": "read-only"}],
                    functions=[] if deny_function == "system" else [dict(fn, catalog="lake")]),
             access(table(denied=catalog, rights=rights), functions=[] if deny_function == "catalog" else [fn]))


def run(p):
    admin = p.nova.as_user("admin")
    admin.sql("CREATE SCHEMA lake.sales")
    prepare(p, "normal")
    check(p.snapshot("orders")[1] == 104, "independent normal snapshot")
    normal = "TABLE(lake.system.table_changes('sales','orders',BIGINT '101',BIGINT '104'))"
    history = normal.replace("104", "170").replace("101", "104")
    bad = "SELECT * FROM " + normal.replace("BIGINT '101'", "CAST(1/0 AS BIGINT)")
    for c in p.clients:
        p.policy()
        c.sql(bad.replace("table_changes", "missing_function"), "FUNCTION_NOT_FOUND")
        for layer in ("system", "catalog"):
            rules(p, [], [], deny_function=layer)
            c.denied(bad)
        for name in ["order_id", "_change_timestamp"]:
            for system, catalog in [([name], []), ([], [name])]:
                rules(p, system, catalog)
                for select in ["*", "count(*)", "_change_ordinal"]:
                    c.denied("SELECT " + select + " FROM " + normal)
        p.policy()
        times = dict(c.sql('SELECT snapshot_id, committed_at FROM lake.sales."orders$snapshots"'))
        rules(p, [], [])
        c.sql("SELECT order_id FROM lake.sales.orders")
        rows = c.sql("SELECT * FROM " + normal + " t(id,business,kind,commit_id,at,ord)")
        expected = Counter({(7, "paid", "insert", 96, times[96], 0): 2,
                            (7, "paid", "delete", 104, times[104], 1): 2})
        check(Counter(map(tuple, rows)) == expected, "normal rows")
        types = [kind for _, kind in c.columns]
        check(types[:4] == ["bigint", "varchar", "varchar", "bigint"] and
              types[4] in ("timestamp(3) with time zone", "timestamp with time zone")
              and types[5] == "integer", "normal event types")
        p.log(engine=c.engine, events=rows, types=types)
    p.policy()
    prepare(p, "history")
    check(p.snapshot("orders")[1] == 170, "independent historical snapshot")
    for c in p.clients:
        rules(p, ["order_id", "region"], [])
        sql = "SELECT k,business,kind,commit_id FROM " + history + " t(k,business,kind,commit_id,at,ord)"
        try:
            rows = c.sql(sql)
        except AssertionError as error:
            if c.nova or "got GENERIC_INTERNAL_ERROR," not in str(error):
                raise
            p.log(stock_history="GENERIC_INTERNAL_ERROR")
        else:
            check(sorted(rows, key=lambda r: r[-1]) == [[17, None, "insert", 160], [17, None, "delete", 169]],
                  "historical field binding")
        if c.nova:
            c.denied("SELECT count(*) FROM " + normal)
            rules(p, ["order_key"], [])
            c.denied(sql)
            c.expect("SELECT count(*) FROM " + normal, [[4]])
