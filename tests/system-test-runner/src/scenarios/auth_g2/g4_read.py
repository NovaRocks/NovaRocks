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
from client import check
from g4_common import EAST, apply, orders, rule, run_each


def reads(p, c):
    t = orders(p, c)
    version = p.snapshot("orders", p.schema)[1]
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


def run(p):
    run_each(p, reads)
