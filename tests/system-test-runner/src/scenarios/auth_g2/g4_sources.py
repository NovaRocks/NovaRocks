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

"""Change only a policy input, preserve the previous dependency after a rule edit."""
from client import check
from g4_common import apply, rule, run_each
from mvs import at, ddl, head, orders, refresh, rows, storage


def sources(p, c):
    admin = c.as_user("admin")
    orders(c, "orders")
    allow = at(c, "allowed")
    admin.sql(f"CREATE TABLE {allow} (k bigint)")
    admin.sql(f"INSERT INTO {allow} VALUES (1)")
    admin.sql(ddl(c, "visible", rows(c, "orders")))
    sql = refresh(c, "visible")
    read = f"SELECT id FROM {at(c, 'visible')} ORDER BY id"
    predicate = "id IN (SELECT k FROM allowed)"
    apply(p, rule(where=predicate), rule("allowed"), rule("visible"))
    c.sql(sql)
    admin.expect(read, [[1]])
    admin.sql(f"INSERT INTO {allow} VALUES (2)")
    c.sql(sql)
    admin.expect(read, [[1], [2]])
    apply(p, rule(where="id=2"), rule("visible"))
    c.expect(sql, [[0]])
    admin.sql(f"INSERT INTO {allow} VALUES (3)")
    c.sql(sql)
    admin.expect(read, [[2]])
    expressions = [("random() >= 0", True), ("current_date IS NOT NULL", False)]
    if c.nova:
        expressions.append(("EXISTS (SELECT 1 FROM system.runtime.nodes)", True))
    for n, (expr, always) in enumerate(expressions):
        name = f"applied_{n}"
        p.policy()
        admin.sql(ddl(c, name, rows(c, "orders")))
        apply(p, rule(where=expr), rule(name),
              {"schema": "runtime", "table": "nodes", "privileges": ["SELECT"]})
        stmt = refresh(c, name)
        c.sql(stmt)
        before = head(p, storage(p, name)) if c.nova else None
        result = c.sql(stmt)
        check(result == [[2 if always else 0]], f"unexpected refresh count for {expr}")
        if c.nova:
            check((head(p, storage(p, name)) != before) == always, f"publication for {expr}")


def run(p):
    run_each(p, sources)
