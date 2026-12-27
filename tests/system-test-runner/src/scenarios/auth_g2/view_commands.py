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

"""View publication, owner-only commits, and FE-local registry lifetime."""
from copy import deepcopy

from client import ALL, access, check, table

LOCAL = "default_catalog.default.local_orders"
BASE = "lake.g3.orders"
BODY = "SELECT id FROM " + BASE


def policy(p):
    p.policy(access(
        table(".*", user="etl|dana", schema="g3|default", rights=ALL),
        table("orders", user="bob", schema="g3", rights=[]),
        table(".*", user="bob", schema="g3|default", rights=ALL),
        table("orders", user="alice", schema="g3", rights=[]),
        table(".*", user="alice", schema="g3|default"),
        authorization=[dict(original_user="etl", new_user="bob|etl|dana")]))


def local(p):
    etl = p.nova.as_user("etl")
    etl.sql(f"CREATE VIEW {LOCAL} AS {BODY}")
    policy(p)
    p.nova.expect("SELECT * FROM " + LOCAL, [[1]])
    etl.sql(f"CREATE VIEW IF NOT EXISTS {LOCAL} AS SELECT id FROM lake.g3.missing")
    p.nova.reject(f"CREATE VIEW IF NOT EXISTS {LOCAL} AS {BODY}", "local_orders")
    for mode in ("INVOKER", "DEFINER"):
        etl.sql(f"CREATE OR REPLACE VIEW {LOCAL} SECURITY {mode} AS {BODY}")
        ddl = etl.sql("SHOW CREATE VIEW " + LOCAL)[0][1]
        check("SECURITY " + mode in ddl and "etl" not in ddl, "local view rendering")
        if mode == "INVOKER":
            p.nova.reject("SELECT * FROM " + LOCAL, "orders")
            etl.sql(f"ALTER VIEW {LOCAL} SET AUTHORIZATION bob", "NOT_SUPPORTED")
        else:
            p.nova.expect("SELECT * FROM " + LOCAL, [[1]])
    etl.sql(f"ALTER VIEW {LOCAL} SET AUTHORIZATION bob")
    p.nova.reject("SELECT * FROM " + LOCAL, "bob", "orders")


def replace(p, author):
    name = author.engine + "_replace"
    view = "lake.g3." + name
    read = "SELECT * FROM " + view
    p.policy()
    author.as_user("etl").sql(f"CREATE VIEW {view} AS {BODY}")
    original = p.view(name, "etl")["metadata"]
    policy(p)
    for c in p.clients:
        c.expect(read, [[1]])
    for c in reversed(p.clients):
        c.as_user("etl").sql(f"CREATE OR REPLACE VIEW {view} SECURITY INVOKER AS {BODY}")
        metadata = p.view(name, None if c.nova else "etl")["metadata"]
        check(metadata["view-uuid"] == original["view-uuid"], "replaced a different view")
        for reader in p.clients:
            if c.nova:
                reader.reject(read, "orders")
            else:
                reader.expect(read, [[1]])
    p.nova.as_user("dana").sql(f"CREATE OR REPLACE VIEW {view} AS {BODY}")
    p.view(name, "dana")
    for c in p.clients:
        c.expect(read, [[1]])


def commands(p):
    name = "transfer_orders"
    view = "lake.g3." + name
    read = "SELECT * FROM " + view
    alter = f"ALTER VIEW {view} SET AUTHORIZATION "
    p.policy()
    etl = p.nova.as_user("etl")
    etl.sql(f"CREATE VIEW {view} COMMENT 'preserved' AS {BODY}")
    etl.sql(f"CREATE VIEW lake.g3.inv SECURITY INVOKER AS {BODY}")
    original = p.view(name, "etl")
    inv = p.view("inv", None)
    base = p.snapshot("orders", "g3")
    policy(p)
    for c in p.clients:
        creator = c.as_user("etl")
        c.expect(read, [[1]])
        create = f"CREATE VIEW IF NOT EXISTS {view} AS "
        for source in (BASE, "lake.g3.missing"):
            c.as_user("bob").sql(create + "SELECT id FROM " + source)
            c.reject(create + "SELECT id FROM " + source, name)
        c.reject(alter + "bob", name)
        creator.reject(alter + "alice", name)
        c.sql(alter + "ROLE staff", "NOT_SUPPORTED")
        for target in ("orders", "missing"):
            c.sql(f"ALTER VIEW lake.g3.{target} SET AUTHORIZATION ROLE staff", "TABLE_NOT_FOUND")
        creator.sql("ALTER VIEW lake.g3.inv SET AUTHORIZATION bob", "NOT_SUPPORTED")
        if c.nova:
            c.sql(alter + '" "', "INVALID_ARGUMENTS")
            creator.sql(alter + "etl")
        else:
            creator.sql(alter + "bob", "NOT_SUPPORTED")
        check(original == p.view(name, "etl") and inv == p.view("inv", None)
              and base == p.snapshot("orders", "g3"), "rejected or ignored command changed metadata")

    # Trino names the owner when only the grant option is missing. Without
    # SELECT it reports the owner context and table, omitting the username.
    etl.sql(alter + "USER bob")
    changed = p.view(name, "bob")
    expected = deepcopy(original["metadata"])
    expected["properties"]["trino.run-as-owner"] = "bob"
    check(changed["metadata"] == expected, "transfer modified view content")
    for c in p.clients:
        c.reject(read, "bob" if c.nova else "View owner", "orders")
    etl.sql(alter + "dana")
    p.view(name, "dana")
    for c in p.clients:
        c.expect(read, [[1]])


def run(p):
    if p.stage == "view-restart":
        p.nova.sql("SHOW CREATE VIEW " + LOCAL, "TABLE_NOT_FOUND")
        p.nova.sql("SELECT * FROM " + LOCAL, "TABLE_NOT_FOUND")
        p.nova.expect("SELECT * FROM lake.g3.transfer_orders", [[1]])
        return
    p.nova.sql("CREATE SCHEMA lake.g3")
    p.nova.sql("CREATE TABLE lake.g3.orders (id integer) WITH (format_version = 3)")
    p.nova.sql("INSERT INTO lake.g3.orders VALUES 1")
    for author in p.clients:
        replace(p, author)
    commands(p)
    local(p)
