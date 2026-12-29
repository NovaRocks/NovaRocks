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

"""The assertion sees assigned values and fails the whole statement before publication."""
import json
from client import check
from g4_common import EAST, apply, orders, rule, run_each, unchanged


def inserts(p, c):
    t = orders(p, c)
    admin = c.as_user("admin")
    apply(p, rule(where=EAST))
    validate = f"EXPLAIN (TYPE VALIDATE) INSERT INTO {t} (id,region)"
    with unchanged(p):
        # Row predicates apply to the assigned values when executing the write.
        c.expect(validate + " VALUES (4,'west')", [[True]])
        if c.nova:
            io = f"EXPLAIN (TYPE IO) INSERT INTO {t} (id,region)"
            doc = json.loads(c.sql(io + " VALUES (4,'west')")[0][0])
            check(doc["inputTableColumnInfos"] == [] and
                  doc["outputTable"]["schemaTable"]["table"] == "orders", "wrong target-only IO")
    c.sql(f"INSERT INTO {t} (id,region) VALUES (4,'east')")
    c.sql(f"INSERT INTO {t} SELECT 5, region, amount, phone FROM {t} WHERE id=1")
    message = "Access Denied: Cannot insert row that does not match a row filter"
    for value in ["'west'", "NULL"]:
        with unchanged(p):
            c.reject(f"INSERT INTO {t} (id,region) VALUES (6,'east'), (7,{value})", message)
    with unchanged(p):
        c.reject(f"INSERT INTO {t} (id) VALUES (8)", message)
        c.reject(f"INSERT INTO {t} (id,region) SELECT n+10, IF(n=2048,'west','east') "
                 "FROM TABLE(sequence(1,4096)) AS s(n)", message)
    admin.expect(f"SELECT id FROM {t} ORDER BY id", [[i] for i in range(1, 6)])
    apply(p, rule(masks={"phone": "'****'"}, rights=["INSERT"]))
    with unchanged(p):
        c.sql(validate + " VALUES (8,'east')", "NOT_SUPPORTED")
        c.sql(f"INSERT INTO {t} (id) VALUES (8)", "NOT_SUPPORTED")
    source = orders(p, admin, "permitted")
    path = "_file" if c.nova else "$path"
    apply(p, rule(where=f'region IN (SELECT region FROM permitted WHERE "{path}" IS NOT NULL)'),
          rule("permitted"))
    with unchanged(p):
        c.expect(validate + " VALUES (8,'east')", [[True]])
        if c.nova:
            # The non-null check belongs solely to the policy subquery.
            c.reject(io + " VALUES (8,'east')", "Cannot display protected plan details")
    c.sql(f"INSERT INTO {t} (id,region) VALUES (8,'east')")
    admin.expect(f"SELECT count(*) FROM {source}", [[3]])
    if c.nova:
        defaults = f"lake.{p.schema}.defaults"
        admin.sql(f"CREATE TABLE {defaults} (id bigint) WITH (format_version=3)")
        admin.sql(f"ALTER TABLE {defaults} ADD COLUMN region varchar DEFAULT 'east'")
        apply(p, rule("defaults", EAST))
        c.sql(f"INSERT INTO {defaults} (id) VALUES (1)")
        admin.expect(f"SELECT * FROM {defaults}", [[1, "east"]])
        apply(p, rule(where=f'"{path}" IS NOT NULL'))
        with unchanged(p):
            c.sql(f"INSERT INTO {t} (id) VALUES (9)", "NOT_SUPPORTED")
        c.expect(f"SELECT count(*) FROM {t}", [[6]])
        c.sql(f"DELETE FROM {t} WHERE id=8")
        admin.expect(f"SELECT count(*) FROM {t}", [[5]])


def run(p):
    run_each(p, inserts)
