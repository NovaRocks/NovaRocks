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

"""Stock-authored table function views over fixed Spark snapshots."""
from client import access, check, table

SAVED = {"X-Trino-Catalog": "lake", "X-Trino-Schema": "sales"}
CALLER = {**SAVED, "X-Trino-Schema": "reports"}
EVENTS = """SELECT CURRENT_USER AS who, _change_version_id AS snap
FROM TABLE(lake.system.table_changes(CURRENT_SCHEMA, 'orders',
  IF(CURRENT_USER = 'etl', BIGINT '101', BIGINT '96'), BIGINT '104'))"""
NUMBERS = """SELECT CURRENT_USER AS who, CURRENT_SCHEMA AS s, sequential_number AS n
FROM TABLE(sequence(1, IF(CURRENT_USER = 'etl' AND CURRENT_SCHEMA = 'sales', 2, 1)))"""


def seed(p):
    trino = p.clients[1].as_user("etl")
    trino.sql("CREATE SCHEMA lake.sales")
    trino.sql("CREATE SCHEMA lake.reports")
    p.prepare_changes("normal")
    check(p.snapshot("orders")[1] == 104, "Spark snapshot")
    fn = dict(schema="system", function="table_changes", privileges=["GRANT_EXECUTE"])
    p.policy(dict(functions=[dict(fn, catalog="lake")]), dict(functions=[fn]))
    for name, body in [("events", EVENTS), ("numbers", NUMBERS)]:
        for suffix, mode, query in [
                ("", "DEFINER", body),
                ("_inv", "INVOKER", body),
                ("_nested", "DEFINER", f"SELECT * FROM lake.sales.{name}_inv")]:
            view = name + suffix
            trino.sql(f"CREATE VIEW lake.sales.{view} SECURITY {mode} AS {query}", headers=SAVED)
            p.view(view, None if mode == "INVOKER" else "etl", "sales")


def arguments(c):
    for name, col, direct, via in [
            ("numbers", "who,s,n", [["alice", "reports", 1]],
             [["alice", "reports", 1], ["alice", "reports", 2]]),
            ("events", "who,snap", [["alice", 104]] * 2,
             [["alice", 96]] * 2 + [["alice", 104]] * 2)]:
        for suffix, rows in [("", via), ("_inv", direct), ("_nested", via)]:
            c.expect(f"SELECT {col} FROM lake.sales.{name}{suffix} ORDER BY {col}", rows, CALLER)
        for paths in [("inv", "nested"), ("nested", "inv")]:
            sql = " UNION ALL ".join(
                f"SELECT '{path}' AS route,{col} FROM lake.sales.{name}_{path}" for path in paths)
            expected = [["inv", *row] for row in direct] + [["nested", *row] for row in via]
            c.expect(f"{sql} ORDER BY route,{col}", expected, CALLER)


def rules(p, grant=True, provide=True, reader=True, level="all"):
    fn = dict(user="etl", schema="system", function="table_changes",
              privileges=["GRANT_EXECUTE"] if grant else ["EXECUTE"])
    views = table("events|events_nested", rights=["SELECT"] if reader else [])
    source = table(user="etl", rights=["GRANT_SELECT"] if provide else ["SELECT"])
    inner = table("events.*", user="etl", rights=["GRANT_SELECT"])
    rights = access(views, source, inner)
    p.policy(dict(rights, catalogs=[dict(user="etl", catalog="lake", allow=level),
                                    dict(catalog=".*", allow="all")],
                  functions=[dict(fn, catalog="lake")]),
             dict(rights, functions=[fn]))


def delegated(p):
    for grant in (True, False, True):
        rules(p, grant=grant)
        for c in p.clients:
            for suffix in ("", "_nested"):
                sql = "SELECT count(*) FROM lake.sales.events" + suffix
                c.as_user("etl").expect(sql, [[4]])
                if grant:
                    c.expect(sql, [[4]])
                else:
                    c.reject(sql, "etl" if c.nova else "events", "table_changes",
                             error="PERMISSION_DENIED" if c.nova else "INVALID_VIEW")
    sql = "SELECT count(*) FROM lake.sales.events"
    for provide, reader in [(True, True), (False, True), (False, False), (True, False)]:
        rules(p, provide=provide, reader=reader)
        for c in p.clients:
            if not provide and not c.nova:
                c.reject(sql, "etl", "orders", error="INVALID_VIEW")
            elif not reader:
                c.reject(sql, "events")
                check("orders" not in c.last["error"]["message"], "view denial exposed source")
            elif not provide:
                c.reject(sql, "etl", "orders")
            else:
                c.expect(sql, [[4]])
    for level in ("all", "read-only"):
        rules(p, level=level)
        for c in p.clients:
            c.as_user("etl").expect(sql, [[4]])
            if level == "all":
                c.expect(sql, [[4]])
            else:
                c.reject(sql, "etl" if c.nova else "View owner", "orders",
                         error="PERMISSION_DENIED" if c.nova else "INVALID_VIEW")


def run(p):
    seed(p)
    for c in p.clients:
        arguments(c)
    delegated(p)
