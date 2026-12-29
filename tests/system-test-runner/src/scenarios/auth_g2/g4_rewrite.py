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

"""Prove the candidate is known before testing its exclusion and return."""
from client import check, wait_for
from g4_common import EAST, apply, rule, run_each
from mvs import at, ddl, refresh, totals


def rewrite(p, c):
    admin = c.as_user("admin")
    base = at(c, "orders")
    admin.sql(f"CREATE SCHEMA lake.{p.schema}")
    admin.sql(f"CREATE TABLE {base} (id bigint NOT NULL, region varchar, amount bigint) "
              "WITH (format_version = 3)")
    admin.sql(f"INSERT INTO {base} SELECT i,IF(i%2=0,'east','west'),BIGINT '1' "
              "FROM TABLE(sequence(1,1200)) t(i)")
    admin.sql(ddl(c, "mv_region", totals(c, "orders")))
    sql = refresh(c, "mv_region")
    admin.sql(sql)
    query = f"SELECT region,sum(amount) FROM {base} GROUP BY region ORDER BY region"
    apply(p, rule(where=EAST), rule("mv_region"))
    def matched(reader):
        return "rewritten with mv: mv_region" in str(reader.sql("EXPLAIN " + query))

    def compare(reader, expected):
        reader.expect(query, expected, {"X-Trino-Session": "novarocks_enable_materialized_view_rewrite=false"})
        reader.expect(query, expected)

    wait_for(lambda: matched(admin), "original complete candidate was never installed")
    wait_for(lambda: matched(c), "compensated region predicate did not match")
    compare(c, [["east", 600]])
    if c.nova:
        c.reject("EXPLAIN (TYPE IO) " + query, "Cannot display protected plan details")
        c.reject("EXPLAIN (FORMAT JSON) " + query, "Cannot display protected plan details")
    admin.sql(f"INSERT INTO {base} VALUES (1201,'east',1)")
    c.sql(sql)
    admin.expect(f"SELECT region,s FROM {at(c,'mv_region')}", [["east", 601]])
    check(not matched(admin), "partial publication matched an unrestricted query")
    compare(admin, [["east", 601], ["west", 600]])
    admin.sql(f"INSERT INTO {base} VALUES (1202,'west',1)")
    admin.sql(sql)
    wait_for(lambda: matched(admin), "recomputed complete candidate was not restored")
    compare(admin, [["east", 601], ["west", 601]])


def run(p):
    run_each(p, rewrite)
