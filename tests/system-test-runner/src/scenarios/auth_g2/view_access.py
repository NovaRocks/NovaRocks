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

"""Read the same Iceberg views through system-only and catalog-only policies."""
import json
from urllib.request import Request, urlopen

from client import ALL, access, check, table, wait_for
import stock

ORDERS = "lake.g3.orders"
READ = "SELECT id FROM lake.g3.nova_default ORDER BY id"
IDS = [[1], [2], [3]]
PROVIDE = ["SELECT", "GRANT_SELECT"]


def groups(p, removed=None):
    users = {"loaders": "etl", "analysts": "alice", "auditors": "bob"}
    lines = [f"{group}:{user}\n" for group, user in users.items() if user != removed]
    path = p.files / "groups"
    tmp = path.with_suffix(".new")
    tmp.write_text("".join(lines))
    tmp.replace(path)
    stock.install(p.stock, "groups", path)
    p.log(groups=lines)
    for c in p.clients:
        for group, user in users.items():
            expected = [] if user == removed else [group]
            actor = c.as_user(user)
            wait_for(lambda: actor.sql("SELECT current_groups()") == [[expected]],
                     f"{c.engine} group refresh for {user}")


def rules(p, *rows, **more):
    policy = access(*rows, **more)
    if p.stage == "view-catalog":
        p.policy(catalog=policy)
    else:
        p.policy(policy)


def grant(name, user, rights=("SELECT",), **extra):
    return table(name, user=user, rights=rights, schema="g3", **extra)


def seed(p):
    admin = p.nova.as_user("admin")
    admin.sql("CREATE SCHEMA lake.g3")
    admin.sql(f"CREATE TABLE {ORDERS} (id integer, tenant varchar, region varchar) "
              "WITH (format_version = 3)")
    admin.sql(f"INSERT INTO {ORDERS} VALUES (1,'Alice','east'),(2,'Alice','west'),(3,'Bob','east')")
    for c in p.clients:
        actor = c.as_user("etl")
        for suffix, mode in [("default", ""), ("def", "SECURITY DEFINER"),
                             ("inv", "SECURITY INVOKER")]:
            name = c.engine + "_" + suffix
            actor.sql(f"CREATE VIEW lake.g3.{name} {mode} AS "
                      f"SELECT id,CURRENT_USER AS who,current_groups() AS memberships FROM {ORDERS}")
            p.view(name, None if suffix == "inv" else "etl")
    for user, name, source in [
            ("alice", "alice_inner", "orders"), ("alice", "alice_outer", "alice_inner"),
            ("dana", "dana_inner", "orders"), ("etl", "via_dana", "dana_inner"),
            ("etl", "via_inv", "nova_inv"), ("etl", "literal", "orders")]:
        p.nova.as_user(user).sql(f"CREATE VIEW lake.g3.{name} AS SELECT id FROM lake.g3.{source}")
    p.nova.sql("CREATE VIEW lake.g3.outer_inv SECURITY INVOKER AS SELECT id FROM lake.g3.nova_def")
    p.nova.as_user("etl").sql(
        "CREATE VIEW lake.g3.inventory AS SELECT table_name FROM lake.information_schema.tables "
        "WHERE table_schema='g3' AND table_name IN ('orders','reader_only')")
    admin.sql("CREATE TABLE lake.g3.reader_only (id integer) WITH (format_version = 3)")


def basic(p):
    views = grant("(nova|trino)_.*", ".*", group="analysts")
    source = grant("orders", ".*", PROVIDE, group="loaders")
    rules(p, source, views, grant("(nova|trino)_.*|orders", "etl"))
    for c in p.clients:
        for engine in ("nova", "trino"):
            for mode in ("default", "def", "inv"):
                name = engine + "_" + mode
                sql = f"SELECT * FROM lake.g3.{name} ORDER BY id"
                c.as_user("etl").expect(sql, [[i, "etl", ["loaders"]] for i in (1, 2, 3)])
                if mode == "inv":
                    c.reject(sql, "orders")
                else:
                    c.expect(sql, [[i, "alice", ["analysts"]] for i in (1, 2, 3)])
        c.reject(f"SELECT id FROM {ORDERS}", "orders")
    for missing in ("etl", "alice"):
        groups(p, missing)
        for c in p.clients:
            if missing == "etl":
                c.reject(READ, "etl", "orders")
            else:
                c.reject(READ, "nova_default")
        groups(p)
        for c in p.clients:
            c.expect(READ, IDS)
    rules(p, source, views, grant("orders", "alice"))
    for c in p.clients:
        c.expect("SELECT id FROM lake.g3.trino_inv ORDER BY id", IDS)


def held(p):
    rules(p, grant("orders", ".*", ["SELECT"], group="loaders"),
          grant("nova_inv|nova_default", "etl"))
    for c in p.clients:
        actor = c.as_user("etl")
        pending = [actor.submit(f"SELECT id FROM lake.g3.{name} ORDER BY id")
                   for name in ("orders", "nova_inv", "nova_default")]
        check(all("nextUri" in page and not page.get("data") for page, _ in pending),
              "expected unconsumed initial responses")
        groups(p, "etl")
        for first in pending[:2]:
            check(actor.finish(first) == IDS, "statement group snapshot")
        actor.finish(pending[2], "PERMISSION_DENIED")
        check("orders" in actor.last["error"]["message"], "current owner groups")
        groups(p)
        actor.expect(READ, IDS)


def nested(p):
    for owner, inner, outer, reader in [
            ("alice", "alice_inner", "alice_outer", "bob"),
            ("dana", "dana_inner", "via_dana", "bob"),
            ("etl", "nova_inv", "via_inv", "bob"),
            ("etl", "nova_def", "outer_inv", "alice")]:
        sql = f"SELECT id FROM lake.g3.{outer} ORDER BY id"
        middle = "alice" if owner == "alice" or reader == "alice" else "etl"
        for rights in (PROVIDE, ["SELECT"]):
            rules(p, grant(outer, f"{reader}|{middle}"),
                  grant(inner, middle, ["SELECT"] if reader == "alice" else PROVIDE),
                  grant("orders", owner, rights))
            for c in p.clients:
                if rights == PROVIDE:
                    c.as_user(reader).expect(sql, IDS)
                else:
                    c.as_user(reader).reject(sql, owner, "orders")
                    if owner == "alice":
                        c.expect(sql, IDS)


def catalog_levels(p):
    for level in ("all", "read-only"):
        rules(p, grant("orders", "etl", ["GRANT_SELECT"]), grant("nova_default", "etl|alice"),
              catalogs=[dict(user="etl", catalog="lake", allow=level),
                        dict(catalog=".*", allow="all")])
        for c in p.clients:
            c.as_user("etl").expect(READ, IDS)
            if level == "all":
                c.expect(READ, IDS)
            else:
                c.reject(READ, "etl" if c.nova else "View owner", "orders")


def inventory(p):
    rules(p, grant("orders", "etl", PROVIDE), grant("reader_only", "alice"),
          grant("inventory", "etl|alice"),
          table("tables", user="etl", schema="information_schema", rights=PROVIDE), schemas=[])
    for c in p.clients:
        sql = "SELECT * FROM lake.g3.inventory"
        c.as_user("etl").expect(sql, [["orders"]])
        c.expect(sql, [["reader_only"]])


def literal(p):
    original = p.view("literal", "etl")["metadata"]
    for owner in ("missing_principal", "", " ", "etl"):
        update = {"requirements": [{"type": "assert-view-uuid", "uuid": original["view-uuid"]}],
                  "updates": [{"action": "set-properties", "updates": {"trino.run-as-owner": owner}}]}
        url = p.fixture["rest"] + "/v1/namespaces/g3/views/literal"
        with urlopen(Request(url, json.dumps(update).encode(),
                             {"Content-Type": "application/json"}), timeout=15) as response:
            check(response.status == 200, "set literal owner")
        p.view("literal", owner)
        if not owner.strip():
            p.policy()
            p.nova.reject("SELECT id FROM lake.g3.literal", "literal", "blank owner")
            p.clients[1].expect("SELECT id FROM lake.g3.literal ORDER BY id", IDS)
        rules(p, grant("orders", "etl", PROVIDE), grant("literal|orders", "alice"))
        for c in p.clients:
            sql = "SELECT id FROM lake.g3.literal ORDER BY id"
            if owner == "etl":
                c.expect(sql, IDS)
            elif not owner.strip() and c.nova:
                c.reject(sql, "literal", "blank owner")
            else:
                c.reject(sql, owner if c.nova else "View owner", "orders")


def writes(p):
    for c in p.clients:
        for kind in ("insert", "ctas"):
            name = f"{kind}_{c.engine}"
            target = "lake.g3." + name
            p.policy()
            if kind == "insert":
                c.as_user("admin").sql(f"CREATE TABLE {target} (id integer) WITH (format_version = 3)")
                prefix = f"INSERT INTO {target} "
            else:
                prefix = f"CREATE TABLE {target} WITH (format_version = 3) AS "
            for source, sink in [(False, True), (True, False), (True, True)]:
                rules(p, grant("orders", "etl", PROVIDE if source else ["SELECT"]),
                      grant("nova_default", "alice"), grant(name, "alice", ALL if sink else []))
                if not source:
                    c.reject(prefix + READ, "etl", "orders")
                elif not sink:
                    c.reject(prefix + READ, name)
                else:
                    c.sql(prefix + READ)
                    c.expect(f"SELECT id FROM {target} ORDER BY id", IDS)


def run(p):
    groups(p)
    if p.stage == "view-system":
        seed(p)
    basic(p)
    if p.stage == "view-system":
        held(p)
        nested(p)
        catalog_levels(p)
        inventory(p)
        literal(p)
        writes(p)
