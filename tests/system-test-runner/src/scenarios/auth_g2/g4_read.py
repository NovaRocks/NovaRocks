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

"""Authorization and mask output are per occurrence, before upper operators."""
import json
from urllib.parse import quote
from client import check
from g4_common import EAST, apply, orders, rule, run_each


def reads(p, c):
    t = orders(p, c)
    profiles(p,c,t)
    version = p.snapshot("orders", p.schema)[1]
    reader = rule(user="policy_reader", group="policy_readers")
    mask = "IF(id IN (SELECT id FROM orders WHERE id=2), 'hidden', 'visible')"
    apply(p, reader, rule(masks={"phone": (mask, "policy_reader")}))
    c.expect(f"WITH orders(id) AS (VALUES 1) SELECT id,phone FROM {t} ORDER BY id",
             [[1, "visible"], [2, "hidden"], [3, "visible"]])
    apply(p, rule(where=EAST, masks={"phone": "'****'"}, group="analysts"))
    c.expect(f"SELECT id,phone FROM {t}", [[1, "****"]])
    if c.nova:
        c.reject(f"EXPLAIN (FORMAT JSON) SELECT id,phone FROM {t}",
                 "Cannot display protected plan details")
    c.expect(f"SELECT count(*) FROM {t} WHERE phone='1234'", [[0]])
    c.expect(f"SELECT count(*) FROM {t} FOR VERSION AS OF {version}", [[1]])
    c.expect(f"SELECT a.phone, count(*) FROM {t} a JOIN {t} b ON a.id=b.id GROUP BY a.phone",
             [["****", 1]])
    apply(p, rule(where="id < 3", masks={"id": "amount", "amount": "id"}),
          connector=[rule(where="id > 1")])
    c.expect(f"SELECT id,amount FROM {t}", [[20, 2]])
    if c.nova:
        other = orders(p, c.as_user("admin"), "other_orders")
        apply(p, rule(where="id = 5"), rule("other_orders"))
        join = f"EXPLAIN (TYPE IO) SELECT l.id FROM {t} l JOIN {other} r ON l.id = r.id"
        c.reject(join, "Cannot display protected plan details")
        tree = join.replace("TYPE IO", "FORMAT JSON")
        c.reject(tree, "Cannot display protected plan details")
        check("InnerJoin" in c.sql(tree + " WHERE l.id = 5")[0][0],
              "reader predicate should allow the join")
        doc = json.loads(c.sql(join + " WHERE l.id = 5")[0][0])
        check(len(doc["inputTableColumnInfos"]) == 2, "missing equijoin input")
        # Discovering a policy on the second arm must preserve both user predicates.
        union = (f"EXPLAIN (TYPE IO) SELECT id FROM {other} WHERE id=1 "
                 f"UNION ALL SELECT id FROM {t} WHERE id=5")
        doc = json.loads(c.sql(union)[0][0])
        check(sorted(x["constraint"]["columnConstraints"][0]["domain"]["ranges"][0]["low"]["value"]
                     for x in doc["inputTableColumnInfos"]) == ["1", "5"], "wrong UNION domains")
    same = rule(masks={"amount": "0"})
    apply(p, same, connector=[same])
    c.sql(f"SELECT id FROM {t}", "INVALID_COLUMN_MASK")
    for index, (mask, nulls) in enumerate([("NULL", 3), ("IF(id=1,NULL,id)", 1)]):
        apply(p, rule(masks={"id": mask}), rule("masked_.*"))
        c.expect(f"SELECT count(id),count(*) FROM {t}", [[3-nulls, 3]])
        c.expect(f"SELECT id FROM {t} WHERE id IS NULL", [[None]] * nulls)
        check(c.columns[0][1] == "bigint", "nullable mask changed the column type")
        output = f"lake.{p.schema}.masked_{index}"
        c.sql(f"CREATE TABLE {output} AS SELECT id FROM {t}")
        c.as_user("admin").expect(f"SELECT count(id),count(*) FROM {output}", [[3-nulls, 3]])


def profiles(p, c, orders_table):
    admin = c.as_user("admin")
    table = f"lake.{p.schema}.profiles"
    properties = " WITH (format_version = 3)" if c.nova else ""
    admin.sql(f"CREATE TABLE {table} (id integer, profile row(uid integer, label varchar)){properties}")
    admin.sql(f"INSERT INTO {table} VALUES (1, ROW(1, 'Alice'))")
    apply(p, rule(), rule("profiles", masks={"profile": "ROW(1, '*****')"}))
    c.expect(f"SELECT t.profile.* AS (id, name) FROM {table} t", [[1, "*****"]])
    apply(p, rule(), rule("profiles", denied=["profile"]))
    header = {"X-Trino-Session": "hide_inaccessible_columns=true"}
    for star in ["*", "t.*"]:
        query = f"SELECT {star} FROM {table} t"
        c.denied(query)
        c.expect(query, [[1]], headers=header)
        c.denied("WITH SESSION hide_inaccessible_columns=false " + query, headers=header)
    c.denied(f"SELECT t.profile.* AS (a,b) FROM {table} t", headers=header)
    c.denied(f"SELECT t.profile FROM {table} t", headers=header)
    short = f"SELECT t.* AS (x) FROM {table} t"
    c.expect(short, [[1]], headers=header)
    c.reject(short, error="MISMATCHED_COLUMN_ALIASES")
    c.reject(f"SELECT t.* AS (x,y) FROM {table} t", error="MISMATCHED_COLUMN_ALIASES",
             headers=header)
    prepared = {**header, "X-Trino-Prepared-Statement": "q=" + quote(short, safe="")}
    description = c.sql("DESCRIBE OUTPUT q", headers=prepared)
    check(len(description) == 1 and description[0][0] == "X" and not description[0][-1],
          "DESCRIBE OUTPUT exposed an inaccessible field or changed wildcard aliasing")
    apply(p, rule(), rule("profiles", denied=["id", "profile"]))
    c.reject(f"SELECT t.* FROM {table} t", error="TABLE_NOT_FOUND", headers=header)
    c.expect(f"SELECT count(*) FROM {orders_table}", [[3]])


def nearest(p, c):
    # Each engine uses a fresh schema and policy set in the private warehouse.
    p.schema = "g4_nearest_" + c.engine
    admin = c.as_user("admin")
    table = f"lake.{p.schema}.quotes"
    properties = " WITH (format_version = 3)" if c.nova else ""
    admin.sql(f"CREATE SCHEMA lake.{p.schema}")
    admin.sql(f"CREATE TABLE {table} (quote_time time(6), price integer, src varchar){properties}")
    admin.sql(f"INSERT INTO {table} VALUES (TIME '10:00:00',100,'x'), (TIME '10:05:00',105,'y')")
    join = (f" FROM (VALUES TIME '10:07:00') t(trade_time) LEFT JOIN NEAREST ("
            f"FROM {table} q MATCH q.quote_time <= t.trade_time) ON TRUE")
    pair = "SELECT q.quote_time, q.price" + join
    apply(p, rule("quotes", where="quote_time <> TIME '10:05:00'"))
    c.expect(pair, [["10:00:00.000000", 100]])
    apply(p, rule("quotes", masks={"price": "CAST(NULL AS integer)"}))
    c.expect(pair, [["10:05:00.000000", None]])

    hidden = {"X-Trino-Session": "hide_inaccessible_columns=true"}
    apply(p, rule("quotes", denied=["src"]))
    c.denied("SELECT q.*" + join)
    c.expect("SELECT q.*" + join, [["10:05:00.000000", 105]], headers=hidden)
    check(c.columns == [("quote_time", "time(6)"), ("price", "integer")],
          "NEAREST wildcard exposed an inaccessible or internal field")
    c.denied("SELECT q.src" + join, headers=hidden)
    apply(p, rule("quotes", denied=["quote_time"]))
    c.denied("SELECT t.trade_time" + join, headers=hidden)


def run(p):
    run_each(p, reads)
    run_each(p, nearest)
