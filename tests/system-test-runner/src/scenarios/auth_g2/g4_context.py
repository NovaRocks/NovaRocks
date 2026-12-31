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

"""Check subjects change at view and policy boundaries, while current_user does not."""
from g4_common import EAST, apply, orders, rule, run_each


def contexts(p, c):
    t = orders(p, c)
    db = f"lake.{p.schema}"
    owner = c.as_user("etl")
    owner.sql(f"CREATE VIEW {db}.inv SECURITY INVOKER AS SELECT id, region FROM {t}")
    owner.sql(f"CREATE VIEW {db}.defv SECURITY DEFINER AS SELECT id, region FROM {t}")
    owner.sql(f"CREATE VIEW {db}.outer_v SECURITY INVOKER AS SELECT id FROM {db}.defv")
    apply(p, rule(where=EAST, denied=["region"]))
    c.denied(f"SELECT id FROM {t}")
    reader = rule(user="policy_reader", group="policy_readers")
    apply(p, reader, rule(where=EAST + " AND current_user='alice'", denied=["region"],
                          filter_environment={"user": "policy_reader"},
                          masks={"phone": ("region", "policy_reader")}))
    c.expect(f"SELECT id,phone FROM {t}", [[1, "east"]])
    apply(p, reader, rule(where="id IN (SELECT id FROM orders WHERE id=2)",
                          filter_environment={"user": "policy_reader"}))
    c.expect(f"SELECT id FROM {t}", [[2]])
    c.expect(f"WITH orders(id) AS (VALUES 1) SELECT id FROM {t}", [[2]])
    apply(p, rule(where=EAST), rule(user="etl", group="loaders", where="id >= 2"),
          rule("inv", "id > 0"), rule("defv", "id <= 2"), rule("outer_v"),
          rule("defv", user="etl"))
    for view, expected in [("inv", 1), ("defv", 2), ("outer_v", 2)]:
        c.expect(f"SELECT id FROM {db}.{view}", [[expected]])
    c.sql(f"PREPARE by_id FROM SELECT id FROM {t} WHERE id >= ?")
    headers = {"X-Trino-Prepared-Statement": c.changes["x-trino-added-prepare"]}
    c.expect("EXECUTE by_id USING 1", [[1]], headers)
    apply(p, rule(where="id=2"))
    c.expect("EXECUTE by_id USING 1", [[2]], headers)


def run(p):
    run_each(p, contexts)
