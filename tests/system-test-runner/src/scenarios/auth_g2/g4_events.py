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

"""Event authorization covers all endpoint names. The function returns original values."""
from client import check
from g4_common import EAST, apply, orders, rule, run_each, unchanged


def events(p, c):
    t = orders(p, c)
    start = p.snapshot("orders", p.schema)[1]
    c.as_user("admin").sql(f"INSERT INTO {t} VALUES (4,'east',40,'4444'),(5,'west',50,'5555')")
    end = p.snapshot("orders", p.schema)[1]
    call = (f"TABLE(lake.system.table_changes('{p.schema}','orders',"
            f"BIGINT '{start}',BIGINT '{end}'))")
    sql = f"SELECT * FROM {call} ORDER BY id"
    rights = [dict(catalog="lake", schema="system", function="table_changes", privileges=["EXECUTE"])]
    target = f"lake.{p.schema}.loaded"
    admin = c.as_user("admin")
    admin.sql(f"CREATE TABLE {target} (n bigint)")
    load = f"INSERT INTO {target} SELECT count(*) FROM {call}"
    define = f"CREATE TABLE lake.{p.schema}.definition AS SELECT id FROM {call} WITH NO DATA"
    apply(p, rule(), rule("loaded"), rule("definition"), functions=[])
    c.denied(sql)
    with unchanged(p, "loaded"):
        c.denied(load)
        c.denied(define)
    for hidden in ["phone", "_change_ordinal"]:
        apply(p, rule(denied=[hidden]), rule("loaded"), rule("definition"), functions=rights)
        with unchanged(p, "loaded"):
            c.denied(f"SELECT id FROM {call}")
            c.denied(load)
            c.denied(define)
    apply(p, rule(), rule("loaded", rights=["SELECT"]), functions=rights)
    with unchanged(p, "loaded"):
        c.denied(load)
    apply(p, rule(where=EAST, masks={"phone": "'****'"}),
          rule("loaded"), rule("definition"), functions=rights)
    c.sql(load)
    admin.expect(f"SELECT n FROM {target}", [[2]])
    c.sql(define)
    admin.expect(f"SELECT count(*) FROM lake.{p.schema}.definition", [[0]])
    rows = c.sql(sql)
    check([r[:4] for r in rows] == [[4, "east", 40, "4444"], [5, "west", 50, "5555"]],
          "events did not preserve the complete change bag")
    check(all(len(r) == 8 and r[4:6] == ["insert", end] and r[6] and r[7] == 0 for r in rows),
          "event columns do not describe the append")
    c.expect(f"SELECT id,phone FROM {t} WHERE id>3", [[4, "****"]])


def run(p):
    run_each(p, events)
