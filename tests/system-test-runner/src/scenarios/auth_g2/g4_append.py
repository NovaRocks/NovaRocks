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

"""Mixing append batches is intentional. Full recovery requires a changed input."""
from g4_common import EAST, apply, rule, run_each
from mvs import at, catalog, ddl, orders, refresh, rows, storage


def append_batches(p, c):
    admin = c.as_user("admin")
    orders(c, "orders")
    admin.sql(ddl(c, "published", rows(c, "orders")))
    sql = refresh(c, "published")
    view = at(c, "published")
    base = at(c, "orders")
    read = f"SELECT id FROM {view} ORDER BY id"
    apply(p, rule(where=EAST), rule("published"))
    c.sql(sql)
    admin.expect(read, [[1]])
    admin.sql(f"INSERT INTO {base} VALUES (3,'west',30)")
    admin.sql(sql)
    admin.expect(read, [[1], [3]])
    for n, region, expected in [(4, "west", [[1], [3]]), (5, "west", [[1], [3], [5]])]:
        if n == 5:
            apply(p, rule(where="region='west'"), rule("published"))
        admin.sql(f"INSERT INTO {base} VALUES ({n},'{region}',{n*10})")
        c.sql(sql)
        admin.expect(read, expected)
    admin.sql(f"INSERT INTO {base} VALUES (6,'east',60)")
    full = {"X-Trino-Session": f"{catalog(c)}.incremental_refresh_enabled=false"}
    admin.sql(sql, headers=full)
    admin.expect(read, [[n] for n in range(1, 7)])
    apply(p, rule("published", "id=1", {"amount": "0"}), rule(".*", where="FALSE"))
    c.expect(f"SELECT id,amount FROM {view}", [[1, 0]])
    if c.nova:
        c.expect(f"SELECT count(*) FROM {at(c, storage(p, 'published'))}", [[0]])
    apply(p, rule(masks={"id": "NULL"}), rule("published"))
    admin.sql(f"INSERT INTO {base} VALUES (7,'east',70)")
    c.sql(sql, headers=full)
    admin.expect(f"SELECT count(*),count(id) FROM {view}", [[7, 0]])


def run(p):
    run_each(p, append_batches)
