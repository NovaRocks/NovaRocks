-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License.  You may obtain a copy of the License at
--
--   http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied.  See the License for the
-- specific language governing permissions and limitations
-- under the License.

-- @order_sensitive=true
-- Test Point: an incremental aggregate MV crosses an Iceberg OPTIMIZE replace
-- snapshot and still accounts for the append before and after the rewrite.
-- Method: initial REFRESH, append a second batch, OPTIMIZE the base table,
-- append a third batch, then REFRESH and compare with the base aggregate.
-- Scope: native FE/BE writer, DML, OPTIMIZE and IMV refresh lifecycle.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.fact (
  id BIGINT NOT NULL,
  region VARCHAR,
  amount BIGINT
) WITH (format_version = 3);
USE ice_rest.ns_${uuid0};
INSERT INTO fact VALUES ROW(1, 'east', 10);
CREATE MATERIALIZED VIEW fact_mv_${uuid0} AS SELECT region, COUNT(*) AS c, SUM(amount) AS s
FROM fact
GROUP BY region;
REFRESH MATERIALIZED VIEW fact_mv_${uuid0};

-- query 2
-- @skip_result_check=true
INSERT INTO fact VALUES ROW(2, 'west', 5);

-- query 3
ALTER TABLE fact EXECUTE optimize;

-- query 4
-- @skip_result_check=true
INSERT INTO fact VALUES ROW(3, 'east', 7);
REFRESH MATERIALIZED VIEW fact_mv_${uuid0};

-- query 5
-- @imv_equivalence_check=fact_mv_${uuid0}
SELECT region, c, s
FROM fact_mv_${uuid0}
ORDER BY region;

-- query 6
-- @skip_result_check=true
CREATE MATERIALIZED VIEW zero_grace GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL AS SELECT id FROM fact;
CREATE MATERIALIZED VIEW one_day GRACE PERIOD INTERVAL '1' DAY WHEN STALE FAIL AS SELECT id FROM fact;
REFRESH MATERIALIZED VIEW zero_grace;
REFRESH MATERIALIZED VIEW one_day;
ALTER TABLE fact EXECUTE optimize;

-- query 7
-- @skip_result_check=true
-- @result_contains=SOURCE_VERIFIED
shell: set -eu
PYTHONPATH="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures" python3 - '${iceberg_rest_uri}' 'ns_${uuid0}' <<'PYTHON'
import sys
from iceberg_table import Table

table = Table(*sys.argv[1:], "fact")
base = table.metadata()
head = base["current-snapshot-id"]
by_id = {s["snapshot-id"]: s for s in base["snapshots"]}
assert by_id[head]["summary"]["operation"] == "replace"
assert by_id[head]["parent-snapshot-id"] != head
print("SOURCE_VERIFIED")
PYTHON

-- query 8
-- @skip_result_check=true
-- @result_rows_where=matched=3
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name IN ('fact_mv_${uuid0}', 'zero_grace', 'one_day')
  AND freshness = 'FRESH';

-- query 9
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.fact_mv_${uuid0},publications=3,view=true,full-refreshes=2
REFRESH MATERIALIZED VIEW fact_mv_${uuid0};

-- query 10
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.fact_mv_${uuid0},publications=3,view=true,full-refreshes=2
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW fact_mv_${uuid0};

-- query 11
-- @skip_result_check=true
-- @result_contains=SOURCE_VERIFIED
shell: set -eu
PYTHONPATH="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures" python3 - '${iceberg_rest_uri}' 'ns_${uuid0}' <<'PYTHON'
import sys
from iceberg_table import Table

table = Table(*sys.argv[1:], "fact")
base = table.metadata()
head = base["current-snapshot-id"]
by_id = {s["snapshot-id"]: s for s in base["snapshots"]}
previous = by_id[head]["parent-snapshot-id"]
target = by_id[previous]["parent-snapshot-id"]
table.commit(base, [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": head}],
             [{"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": target}])
assert table.metadata()["current-snapshot-id"] == target
print("SOURCE_VERIFIED")
PYTHON

-- query 12
-- @skip_result_check=true
-- @result_rows_where=matched=3
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name IN ('fact_mv_${uuid0}', 'zero_grace', 'one_day')
  AND freshness = 'STALE';

-- query 13
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT * FROM zero_grace;

-- query 14
-- @skip_result_check=true
-- @result_rows_where=n=3
-- @result_rows_expect=total=6
-- @result_rows_count=1
SELECT count(*) AS n, sum(id) AS total FROM one_day;

-- query 15
-- @skip_result_check=true
INSERT INTO fact VALUES (4, 'west', 9);

-- query 16
-- @skip_result_check=true
-- @result_rows_where=matched=2
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name IN ('zero_grace', 'one_day')
  AND freshness = 'STALE';

-- query 17
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT * FROM zero_grace;

-- query 18
-- @skip_result_check=true
-- @result_not_contains=rewritten with mv:
EXPLAIN SELECT id FROM fact;

-- query 19
-- @skip_result_check=true
-- @result_rows_where=n=3
-- @result_rows_expect=total=6
-- @result_rows_count=1
SELECT count(*) AS n, sum(id) AS total FROM one_day;

-- query 20
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.zero_grace,publications=2,view=true,full-refreshes=2,full-refresh-last=true
REFRESH MATERIALIZED VIEW zero_grace;

-- query 21
-- @skip_result_check=true
-- @result_rows_where=n=3
-- @result_rows_expect=total=7
-- @result_rows_count=1
SELECT count(*) AS n, sum(id) AS total FROM zero_grace;

-- query 22
-- @skip_result_check=true
INSERT INTO fact VALUES (5, 'east', 11);
INSERT INTO fact VALUES (6, 'east', 13);

-- query 23
-- @skip_result_check=true
-- @result_contains=SOURCE_VERIFIED
shell: set -eu
PYTHONPATH="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures" python3 - '${iceberg_rest_uri}' 'ns_${uuid0}' <<'PYTHON'
import sys
from iceberg_table import Table

table = Table(*sys.argv[1:], "fact")
base = table.metadata()
head = base["current-snapshot-id"]
by_id = {s["snapshot-id"]: s for s in base["snapshots"]}
middle = by_id[head]["parent-snapshot-id"]
table.commit(base, [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": head}],
             [{"action": "remove-snapshots", "snapshot-ids": [middle]}])
after = table.metadata()
assert after["current-snapshot-id"] == head
assert middle not in [s["snapshot-id"] for s in after["snapshots"]]
print("SOURCE_VERIFIED")
PYTHON

-- query 24
-- @skip_result_check=true
-- @result_rows_where=matched=1
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name IN ('zero_grace')
  AND freshness = 'STALE';

-- query 25
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT * FROM zero_grace;

-- query 26
-- @skip_result_check=true
-- @result_not_contains=rewritten with mv:
EXPLAIN SELECT id FROM fact;

-- query 27
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.zero_grace,publications=3,view=true,full-refreshes=3,full-refresh-last=true
REFRESH MATERIALIZED VIEW zero_grace;

-- query 28
-- @skip_result_check=true
-- @result_rows_where=n=5
-- @result_rows_expect=total=18
-- @result_rows_count=1
SELECT count(*) AS n, sum(id) AS total FROM zero_grace;

-- query 29
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS one_day;
DROP MATERIALIZED VIEW IF EXISTS zero_grace;
DROP MATERIALIZED VIEW fact_mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.fact ;
DROP SCHEMA ice_rest.ns_${uuid0};
