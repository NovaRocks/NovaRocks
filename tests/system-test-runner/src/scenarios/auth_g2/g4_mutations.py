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

"""Policy selection precedes DELETE absorption. TRUNCATE has its own contract."""
from g4_common import EAST, apply, orders, rule, run_each, unchanged


def mutations(p, c):
    admin = c.as_user("admin")
    for name, predicate in [("bare", ""), ("absorb", " WHERE region='east'")]:
        t = orders(p, c, name, partitioned=True)
        apply(p, rule(name, EAST))
        c.expect(f"DELETE FROM {t}{predicate}", [[1]])
        admin.expect(f"SELECT id FROM {t} ORDER BY id", [[2], [3]])
    t = orders(p, c)
    src = orders(p, c, "source")
    apply(p, rule(), rule("source", EAST, masks={"amount": "amount + 1"}))
    c.expect(f"MERGE INTO {t} a USING {src} b ON a.id=b.id "
             "WHEN MATCHED AND b.amount=11 THEN UPDATE SET amount=b.amount "
             "WHEN MATCHED THEN DELETE", [[1]])
    admin.expect(f"SELECT id, amount FROM {t} ORDER BY id", [[1, 11], [2, 20], [3, 30]])
    update = [f"UPDATE {t} SET amount=1 WHERE id=2",
              f"MERGE INTO {t} a USING (SELECT 1 AS id) b ON a.id=b.id WHEN MATCHED THEN DELETE",
              f"ALTER TABLE {t} EXECUTE optimize"]
    for masks in [None, {"phone": "'****'"}]:
        apply(p, rule(where=EAST, masks=masks))
        for sql in update + ([f"DELETE FROM {t}"] if masks else []):
            with unchanged(p):
                c.sql(sql, "NOT_SUPPORTED")
    apply(p, rule(where=EAST, masks={"phone": "'****'"}, rights=["DELETE"]))
    c.sql(f"TRUNCATE TABLE {t}")
    admin.expect(f"SELECT count(*) FROM {t}", [[0]])


def run(p):
    if p.stage == "g4-branch":
        p.schema = "g4_branch"
        c = p.nova
        t = orders(p, c)
        admin = c.as_user("admin")
        admin.sql(f"CREATE BRANCH dev IN TABLE {t}")
        apply(p, connector=[rule(where=EAST)])
        c.expect(f"DELETE FROM {t} @dev", [[1]])
        admin.expect(f"SELECT id FROM {t} FOR VERSION AS OF 'dev' ORDER BY id", [[2], [3]])
        admin.expect(f"SELECT count(*) FROM {t}", [[3]])
    else:
        run_each(p, mutations)
