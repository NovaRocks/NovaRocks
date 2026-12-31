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

"""Suffix relations have independent policies. Statistics describe the planned output."""
from client import check
from g4_common import EAST, apply, orders, rule, run_each


def metadata(p, c):
    t = orders(p, c, partitioned=True)
    files, partitions = [f'lake.{p.schema}."orders${suffix}"' for suffix in ("files", "partitions")]
    def grants(file_filter=None, file_mask=None, parts_filter=None, parts_mask=None):
        apply(p, rule(where=EAST, masks={"amount": "CAST(0 AS bigint)"}),
              rule("orders[$]files", file_filter, file_mask),
              rule("orders[$]partitions", parts_filter, parts_mask))
    log = f'lake.{p.schema}."orders$metadata_log_entries"'
    apply(p, rule(), rule("orders[$]metadata_log_entries", where="FALSE"))
    c.expect(f"SELECT count(*) FROM {log}", [[0]])
    apply(p, rule(), rule("orders[$]metadata_log_entries", masks={"file": "CAST('hidden' AS VARCHAR)"}))
    c.expect(f"SELECT DISTINCT file FROM {log}", [["hidden"]])
    grants()
    c.expect(f"SELECT sum(record_count) FROM {files}", [[3]])
    c.expect(f"SELECT sum(record_count) FROM {partitions}", [[3]])
    grants(file_filter="FALSE")
    c.expect(f"SELECT count(*) FROM {partitions}", [[0]])
    grants(file_mask={"record_count": "record_count+1"})
    c.expect(f"SELECT sum(record_count) FROM {partitions}", [[6]])
    grants(parts_filter="FALSE")
    c.expect(f"SELECT count(*) FROM {partitions}", [[0]])
    grants(file_mask={"record_count": "record_count+1"},
           parts_filter="record_count > 1", parts_mask={"record_count": "record_count*2"})
    c.expect(f"SELECT sum(record_count) FROM {partitions}", [[12]])
    grants()
    c.sql(f"ANALYZE {t}")
    stats = c.sql(f"SHOW STATS FOR {t}")
    masked = next(r for r in stats if r[0] == "amount")
    check(masked[-2:] != ["10", "30"], "mask exposed the original bounds")
    plan = str(c.sql(f"EXPLAIN SELECT id,amount FROM {t}"))
    check("east" in plan, "EXPLAIN lost filter")
    p.log(planned_stats=stats, explain=plan)
    apply(p, rule(), {"schema": "runtime", "table": "nodes", "user": "alice",
                      "privileges": ["SELECT"], "filter": "FALSE"},
          {"schema": "information_schema", "table": "tables", "user": "alice",
           "privileges": ["SELECT"], "filter": "FALSE"})
    c.expect("SELECT count(*) FROM system.runtime.nodes", [[0]])
    c.expect("SELECT table_name FROM lake.information_schema.tables "
             f"WHERE table_schema='{p.schema}' AND table_name='orders'", [["orders"]])


def run(p):
    run_each(p, metadata)
