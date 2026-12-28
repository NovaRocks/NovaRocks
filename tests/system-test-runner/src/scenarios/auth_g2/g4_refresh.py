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

"""A fresh result survives identity and rule changes. A later aggregate is rebuilt."""
from client import check
from g4_common import EAST, apply, refresh_plan, rule, run_each
from mvs import append, at, ddl, head, lake, orders, refresh, steps, storage, totals


def refreshes(p, c):
    admin = c.as_user("admin")
    orders(c, "orders")
    admin.sql(f"INSERT INTO {at(c, 'orders')} VALUES (3, NULL, 30)")
    initial = lake(p) if c.nova else {}
    admin.sql(ddl(c, "totals", totals(c, "orders")))
    sql = refresh(c, "totals")
    admin.sql(sql)
    read = f"SELECT region,s FROM {at(c, 'totals')} ORDER BY region NULLS LAST"
    admin.expect(read, [["east", 10], ["west", 20], [None, 30]])
    prior = head(p, storage(p, "totals")) if c.nova else None
    maintain = f"ALTER MATERIALIZED VIEW {at(c, 'totals')} EXECUTE optimize"
    for restriction in [rule("totals", where=EAST), rule("totals", masks={"s": "0"})]:
        apply(p, restriction)
        c.sql(maintain, "NOT_SUPPORTED")
        if c.nova:
            check(head(p, storage(p, "totals")) == prior, "denied maintenance changed storage")
    apply(p, rule("totals"))
    c.denied(sql)
    apply(p, rule("totals"), rule(where="("))
    c.sql(sql, "INVALID_ROW_FILTER")
    apply(p, rule("totals"), rule(where=EAST))
    c.expect(sql, [[0]])
    if c.nova:
        check(head(p, storage(p, "totals")) == prior, "fresh refresh changed storage")
    append(c, "orders", 4)
    c.sql(sql)
    for reader in [c, admin]:
        reader.expect(read, [["east", 50]])
    apply(p, rule("totals"), rule(where="region='west'"))
    c.expect(sql, [[0]])
    admin.expect(sql, [[0]])
    admin.expect(read, [["east", 50]])
    if c.nova:
        [state] = [key.split("/")[1] for key in lake(p).keys() - initial.keys()
                   if key.startswith("tables/") and "_mv_state_" in key]
        served = storage(p, "totals")
        old_s, old_t = head(p, served), head(p, state)
        refresh_plan(admin, sql, "NoChange", True, "SourcesUnchanged")
    append(c, "orders", 5)
    if c.nova:
        refresh_plan(admin, sql, "FullReplace", True)
    admin.sql(sql)
    if c.nova:
        check(len(steps(p, state, old_t)) == 1 and steps(p, served, old_s) == ["append", "delete"],
              "aligned restricted state must be fully recomputed and published")
        refresh_plan(admin, sql, "NoChange", False, "SourcesUnchanged")
    admin.expect(read, [["east", 100], ["west", 20], [None, 30]])


def run(p):
    run_each(p, refreshes)
