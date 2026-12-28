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

"""The Rust scenario interrupts each original after T commits, before S can advance."""
import json

from client import check
from g4_common import EAST, apply, refresh_plan, rule
from mvs import append, at, ddl, head, lake, orders, refresh, steps, storage, totals


def resume_clean(p, c, name, served, old_s, state, leading):
    admin = c.as_user("admin")
    statement = refresh(c, name)
    read = f"SELECT region,c FROM {at(c, name)} ORDER BY region"
    advance = name == "clean_append"
    refresh_plan(admin, statement, "StateContinuation", True, "StateReady")
    if advance:
        append(c, "clean_orders", 4)
        refresh_plan(admin, statement, "AggregateIncremental", True)
    check(head(p, state) == leading and head(p, served) == old_s, "EXPLAIN committed a change")
    admin.sql(statement)
    check(len(steps(p, state, leading)) == int(advance), "wrong number of new T commits")
    check(steps(p, served, old_s) == ["append", "delete"], "missing S replacement from a clean T")
    admin.expect(read, [["bulk", 20000], ["east", 3 if advance else 2], ["west", 1]])
    refresh_plan(admin, statement, "NoChange", False, "SourcesUnchanged")
    settled = head(p, state), head(p, served)
    admin.expect(statement, [[0]])
    check(settled == (head(p, state), head(p, served)), "settled T or S changed")


def run(p):
    p.schema = "g4_state"
    c = p.nova
    admin = c.as_user("admin")
    witness = p.files / "leading.json"
    grants = [rule("orders|clean_orders", where=EAST), rule(where="region='west'", user="bob"),
              rule(".*", user="alice|bob")]
    if p.stage == "g4-state":
        orders(c, "orders", bulk=True)
        orders(c, "clean_orders", bulk=True)
        before = {}
        for name in ["east_to_all", "all_to_east", "east_to_west", "clean_same", "clean_append"]:
            clean = name.startswith("clean_")
            source = "clean_orders" if clean else "orders"
            original = lake(p)
            admin.sql(ddl(c, name, totals(c, source)))
            [state] = [k.split("/")[1] for k in lake(p).keys() - original.keys()
                       if k.startswith("tables/") and "_mv_state_" in k]
            served = storage(p, name)
            if clean:
                apply(p, *grants)
                c.sql(refresh(c, name))
                admin.expect(f"SELECT region,c FROM {at(c, name)}", [["east", 1]])
                refresh_plan(admin, refresh(c, name), "NoChange", True, "SourcesUnchanged")
            before[name] = [served, head(p, served), state, head(p, state)]
        append(c, "clean_orders", 3)
        witness.write_text(json.dumps(before))
    else:
        name = p.stage.removeprefix("g4-resume-")
        served, old_s, state, old_t = json.loads(witness.read_text())[name]
        new_t = head(p, state)
        check(head(p, served) == old_s and new_t is not None and new_t != old_t,
              "the refresh did not leave exactly T ahead of S")
        apply(p, *grants)
        if name.startswith("clean_"):
            check(len(steps(p, state, old_t)) == 1, "expected a single clean leading T")
            resume_clean(p, c, name, served, old_s, state, new_t)
            return
        user = {"east_to_all": "admin", "all_to_east": "alice", "east_to_west": "bob"}[name]
        c.as_user(user).sql(refresh(c, name))
        check(head(p, state) != new_t and head(p, served) != old_s,
              "recovery must replace affected T and publish S")
        expected = {"admin": [["bulk", 20000], ["east", 1], ["west", 1]],
                    "alice": [["east", 1]], "bob": [["west", 1]]}
        admin.expect(f"SELECT region,c FROM {at(c,name)} ORDER BY region", expected[user])
        apply(p, rule(state, "FALSE"), rule(served, "FALSE"), rule(name))
        c.expect(f"SELECT count(*) FROM {at(c,state)}", [[0]])
        c.expect(f"SELECT count(*) FROM {at(c,served)}", [[0]])
        c.expect(f"SELECT count(*) FROM {at(c,name)}", [[len(expected[user])]])
    apply(p, *grants)
