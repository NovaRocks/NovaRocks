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

"""Check direct and expanded upstream reads under different policy identities."""
from client import check
from g4_common import EAST, apply, rule, run_each
from mvs import at, ddl, orders, refresh, rows, set_owner, storage


def nested(p, c):
    admin = c.as_user("admin")
    owner = c.as_user("etl")
    orders(c, "orders")
    for name in ["published", "unpublished"]:
        owner.sql(ddl(c, name, rows(c, "orders"), inline=True))
        owner.sql(ddl(c, name+"_child", rows(c, name)))
    apply(p, rule(where=EAST), rule("published"))
    c.sql(refresh(c, "published"))
    apply(p, rule("published", masks={"amount": "amount + 1"}),
          rule("published_child"), rule(storage(p, "published"), "FALSE"))
    c.sql(refresh(c, "published_child"))
    child = at(c, "published_child")
    admin.expect(f"SELECT id,amount FROM {child}", [[1, 11]])
    plan = str(admin.sql("EXPLAIN " + rows(c, "published")))
    check("rewritten with mv: published_child" not in plan, "partial child became a candidate")
    apply(p, rule(user="etl", where="region='west'"), rule(where=EAST),
          rule("unpublished", masks={"amount": "amount + 1"}), rule("unpublished_child"))
    c.sql(refresh(c, "unpublished_child"))
    admin.expect(f"SELECT id,amount FROM {at(c,'unpublished_child')}", [[2, 21]])
    sql = f"SELECT id,amount FROM {at(c,'unpublished')}"
    set_owner(p, "unpublished", None)
    c.expect(sql, [[1, 11]])
    set_owner(p, "unpublished", " ")
    c.reject(sql, "blank owner")


def run(p):
    run_each(p, nested)
