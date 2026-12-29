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

-- @sequential=true
-- @order_sensitive=true
-- Replacing a referenced field at the same name rebuilds from the new field identity.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.base_${uuid0} (
  id INT NOT NULL,
  region VARCHAR,
  amount BIGINT
) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.base_${uuid0} VALUES
  ROW(1, 'US', 100),
  ROW(2, 'EU', 50);

-- query 2
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
CREATE MATERIALIZED VIEW mv_${uuid0} AS SELECT id, region, amount FROM base_${uuid0};

-- query 3
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW mv_${uuid0};

-- query 4
-- Initial MV state.
SELECT id, region, amount FROM mv_${uuid0} ORDER BY id;

-- query 5
-- External engine: DROP `region` then ADD `region` again (new field id).
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
table_tool="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py"
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_${uuid0}' 'base_${uuid0}' drop-column region
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_${uuid0}' 'base_${uuid0}' add-column region string

-- query 6
-- @skip_result_check=true
SET SESSION novarocks_enable_materialized_view_rewrite = false;
REFRESH MATERIALIZED VIEW mv_${uuid0};

-- query 7
SELECT id, region, amount FROM mv_${uuid0} ORDER BY id;

-- query 8
-- @explain_not_contains=rewritten with mv:
SELECT id, region, amount FROM base_${uuid0} ORDER BY id;

-- query 9
-- @skip_result_check=true
CREATE TABLE orders (id INT, region VARCHAR, amount BIGINT) WITH (format_version = 3);
INSERT INTO orders VALUES (1, 'east', 10), (2, 'east', 20);

-- query 10
-- @skip_result_check=true
CREATE MATERIALIZED VIEW daily GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL AS SELECT region, count(*) AS n FROM orders WHERE amount > 0 GROUP BY region;
REFRESH MATERIALIZED VIEW daily;

-- query 11
-- @skip_result_check=true
CREATE MATERIALIZED VIEW retained GRACE PERIOD INTERVAL '1' DAY WHEN STALE FAIL AS SELECT region, count(*) AS n FROM orders WHERE amount > 0 GROUP BY region;
REFRESH MATERIALIZED VIEW retained;

-- query 12
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
table_tool="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py"
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_${uuid0}' orders drop-column amount
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_${uuid0}' orders add-column amount long

-- query 13
-- @skip_result_check=true
-- @result_rows_where=matched=2
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name IN ('daily', 'retained')
  AND freshness = 'STALE';

-- query 14
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT * FROM daily;

-- query 15
-- @skip_result_check=true
-- @result_rows_where=region=east
-- @result_rows_expect=n=2
-- @result_rows_count=1
SELECT region, n FROM retained;

-- query 16
-- @skip_result_check=true
SET SESSION novarocks_enable_materialized_view_rewrite = true;

-- query 17
-- @skip_result_check=true
-- @result_not_contains=rewritten with mv:
EXPLAIN SELECT region, count(*) AS n FROM orders WHERE amount > 0 GROUP BY region;

-- query 18
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.daily,publications=1,view=true,full-refreshes=1
EXPLAIN REFRESH MATERIALIZED VIEW daily;

-- query 19
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.daily,publications=2,view=true,full-refreshes=2,binding-changes=1,full-refresh-last=true
REFRESH MATERIALIZED VIEW daily;

-- query 20
-- @skip_result_check=true
-- @result_rows_where=n=0
-- @result_rows_count=1
SELECT count(*) AS n FROM daily;

-- query 21
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.daily,publications=2,view=true,full-refreshes=2,binding-changes=1
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW daily;

-- query 22
-- @skip_result_check=true
INSERT INTO orders (id, region, amount) VALUES (3, 'east', 30);

-- query 23
-- @skip_result_check=true
-- The parent has no files after query 19. The first addition therefore
-- accounts for the entire physical result, even on an incremental plan.
-- @mv_rest_document_graph=ns_${uuid0}.daily,publications=3,view=true,full-refreshes=3,binding-changes=1,full-refresh-last=true
REFRESH MATERIALIZED VIEW daily;

-- query 24
-- @skip_result_check=true
-- @result_rows_where=region=east
-- @result_rows_expect=n=1
-- @result_rows_count=1
SELECT region, n FROM daily;

-- query 25
-- @skip_result_check=true
SET SESSION novarocks_enable_materialized_view_rewrite = false;
CREATE TABLE grouped_orders (id INT, region VARCHAR) WITH (format_version = 3);
INSERT INTO grouped_orders VALUES (1, 'east'), (2, 'east');
CREATE MATERIALIZED VIEW by_region AS SELECT region, count(*) AS n FROM grouped_orders GROUP BY region;
CREATE MATERIALIZED VIEW by_order AS SELECT id, region FROM grouped_orders;
REFRESH MATERIALIZED VIEW by_region;
REFRESH MATERIALIZED VIEW by_order;

-- query 26
-- @skip_result_check=true
-- @result_rows_where=region=east
-- @result_rows_expect=n=2
-- @result_rows_count=1
SELECT region, n FROM by_region;

-- query 27
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
table_tool="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py"
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_${uuid0}' grouped_orders drop-column region
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_${uuid0}' grouped_orders add-column region string

-- query 28
-- @skip_result_check=true
-- @result_rows_where=matched=2
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name IN ('by_region', 'by_order')
  AND freshness = 'STALE';

-- query 29
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.by_region,publications=2,view=true,full-refreshes=2,binding-changes=1,full-refresh-last=true
REFRESH MATERIALIZED VIEW by_region;

-- query 30
-- @skip_result_check=true
-- @result_rows_where=groups_seen=1
-- @result_rows_expect=names_seen=0
-- @result_rows_expect=entries=2
-- @result_rows_count=1
SELECT count(*) AS groups_seen, count(region) AS names_seen, max(n) AS entries FROM by_region;

-- query 31
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.by_region,publications=2,view=true,full-refreshes=2,binding-changes=1
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW by_region;

-- query 32
-- @skip_result_check=true
ALTER MATERIALIZED VIEW by_order SET PROPERTIES partitioning = ARRAY['id'];

-- query 33
-- @skip_result_check=true
-- @result_rows_where=matched=1
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name IN ('by_order')
  AND freshness = 'FRESH';

-- query 34
-- @skip_result_check=true
-- @result_rows_where=n=2
-- @result_rows_expect=named=0
-- @result_rows_expect=total=3
-- @result_rows_count=1
SELECT count(*) AS n, count(region) AS named, sum(id) AS total FROM by_order;

-- query 35
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.by_order,publications=2,view=true,full-refreshes=2,binding-changes=1
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW by_order;

-- query 36
-- @skip_result_check=true
CREATE TABLE grades (id INT, grade INT, ballast VARBINARY) WITH (format_version = 3);
-- The optimizer charges 16 MiB for starting an exchange. Give the original
-- files 20 MiB of incompressible payload so a one-row append can win.
-- Only positive ids exercise the initial default and the write default.
INSERT INTO grades SELECT CAST(-n AS INTEGER), 0, sha512(to_utf8(CAST(n AS VARCHAR)))
FROM TABLE(sequence(1, 327680)) t(n);
INSERT INTO grades (id, grade) VALUES (1, 0), (2, 0);
CREATE MATERIALIZED VIEW passed AS SELECT id FROM grades WHERE grade = 42 AND id > 0;
REFRESH MATERIALIZED VIEW passed;
ALTER TABLE grades DROP COLUMN grade;
ALTER TABLE grades ADD COLUMN grade INT DEFAULT 42;

-- query 37
-- @skip_result_check=true
-- @result_rows_where=n=2
-- @result_rows_expect=total=3
-- @result_rows_count=1
SELECT count(*) AS n, sum(id) AS total FROM grades WHERE grade = 42 AND id > 0;

-- query 38
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.passed,publications=2,view=true,full-refreshes=2,binding-changes=1
REFRESH MATERIALIZED VIEW passed;

-- query 39
-- @skip_result_check=true
-- @result_rows_where=n=2
-- @result_rows_expect=total=3
-- @result_rows_count=1
SELECT count(*) AS n, sum(id) AS total FROM passed;

-- query 40
-- @skip_result_check=true
INSERT INTO grades (id) VALUES (3);

-- query 41
-- @skip_result_check=true
-- @result_rows_where=n=3
-- @result_rows_expect=total=6
-- @result_rows_count=1
SELECT count(*) AS n, sum(id) AS total FROM grades WHERE grade = 42 AND id > 0;

-- query 42
-- @skip_result_check=true
-- @result_contains=MV optimizer cost AppendOnly:
-- @result_contains=MV optimizer cost FullReplace:
-- @result_contains=MV refresh: AppendOnly
EXPLAIN REFRESH MATERIALIZED VIEW passed;

-- query 43
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.passed,publications=3,view=true,full-refreshes=2,binding-changes=1
REFRESH MATERIALIZED VIEW passed;

-- query 44
-- @skip_result_check=true
-- @result_rows_where=n=3
-- @result_rows_expect=total=6
-- @result_rows_count=1
SELECT count(*) AS n, sum(id) AS total FROM passed;

-- query 45
-- @skip_result_check=true
-- Keep one non-null x in the original files. The extra bytes make
-- reading a one-row delta cheaper than rebuilding both projections.
CREATE TABLE scores (id INT, x INT, ballast VARBINARY) WITH (format_version = 3);
INSERT INTO scores SELECT CAST(n AS INTEGER), CASE WHEN n = 1 THEN 10 END,
sha512(to_utf8(CAST(n AS VARCHAR))) FROM TABLE(sequence(1, 327680)) t(n);
INSERT INTO scores (id,x) VALUES (327681,20);

-- query 46
-- @skip_result_check=true
-- @result_contains=MAIN_VERIFIED
shell: set -eu
PYTHONPATH="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures" python3 - '${iceberg_rest_uri}' 'ns_${uuid0}' <<'PYTHON'
import sys
from iceberg_table import Table

table = Table(*sys.argv[1:], "scores")
base = table.metadata()
head = base["current-snapshot-id"]
by_id = {s["snapshot-id"]: s for s in base["snapshots"]}
target = by_id[head]["parent-snapshot-id"]
table.commit(base, [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": head}],
             [{"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": target}])
assert table.metadata()["current-snapshot-id"] == target
print("MAIN_VERIFIED")
PYTHON

-- query 47
-- @skip_result_check=true
ALTER TABLE scores DROP COLUMN x;
ALTER TABLE scores ADD COLUMN x INT;
CREATE MATERIALIZED VIEW live_scores AS SELECT id,x FROM scores;
CREATE MATERIALIZED VIEW ref_scores AS SELECT id,x FROM scores FOR VERSION AS OF 'main';
CREATE MATERIALIZED VIEW live_count AS SELECT count(x) AS n FROM scores;
CREATE MATERIALIZED VIEW ref_count AS SELECT count(x) AS n FROM scores FOR VERSION AS OF 'main';
REFRESH MATERIALIZED VIEW live_scores;
REFRESH MATERIALIZED VIEW ref_scores;
REFRESH MATERIALIZED VIEW live_count;
REFRESH MATERIALIZED VIEW ref_count;

-- query 48
-- @skip_result_check=true
-- @result_rows_where=live_n=0
-- @result_rows_expect=ref_n=1
-- @result_rows_count=1
SELECT l.n AS live_n, r.n AS ref_n FROM live_count l CROSS JOIN ref_count r;

-- query 49
-- @skip_result_check=true
-- @result_contains=MAIN_VERIFIED
shell: set -eu
PYTHONPATH="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures" python3 - '${iceberg_rest_uri}' 'ns_${uuid0}' <<'PYTHON'
import sys
from iceberg_table import Table

table = Table(*sys.argv[1:], "scores")
base = table.metadata()
head = base["current-snapshot-id"]
by_id = {s["snapshot-id"]: s for s in base["snapshots"]}
target, = [s["snapshot-id"] for s in base["snapshots"] if s.get("parent-snapshot-id") == head]
schema = next(s for s in base["schemas"] if s["schema-id"] == base["current-schema-id"])
new_x, = [f for f in schema["fields"] if f["name"] == "x"]
assert new_x["id"] != 2 and new_x["type"] == "int"
assert by_id[target]["schema-id"] == by_id[head]["schema-id"] != schema["schema-id"]
table.commit(base, [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": head}],
             [{"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": target}])
assert table.metadata()["current-snapshot-id"] == target
print("MAIN_VERIFIED")
PYTHON

-- query 50
-- @skip_result_check=true
-- @result_contains=MV refresh: AppendOnly
EXPLAIN REFRESH MATERIALIZED VIEW live_scores;

-- query 51
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.live_scores,publications=2,view=true,full-refreshes=1
-- @expect_update_count=1
REFRESH MATERIALIZED VIEW live_scores;

-- query 52
-- @skip_result_check=true
-- @result_contains=MV refresh: AppendOnly
EXPLAIN REFRESH MATERIALIZED VIEW ref_scores;

-- query 53
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.ref_scores,publications=2,view=true,full-refreshes=1
-- @expect_update_count=1
REFRESH MATERIALIZED VIEW ref_scores;

-- query 54
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW live_count;

-- query 55
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW ref_count;

-- query 56
-- @skip_result_check=true
-- @result_rows_where=live_n=0
-- @result_rows_expect=ref_n=2
-- @result_rows_count=1
SELECT l.n AS live_n, r.n AS ref_n FROM live_count l CROSS JOIN ref_count r;

-- query 57
-- @skip_result_check=true
-- @result_rows_where=live_values=0
-- @result_rows_expect=ref_value=20
-- @result_rows_expect=pairs=1
-- @result_rows_count=1
SELECT count(l.x) AS live_values, max(r.x) AS ref_value, count(*) AS pairs
FROM live_scores l JOIN ref_scores r ON l.id=r.id WHERE l.id=327681;

-- query 58
-- @skip_result_check=true
SET SESSION "ice_rest".incremental_refresh_enabled = false;
CREATE MATERIALIZED VIEW live_full AS SELECT id,x FROM scores;
CREATE MATERIALIZED VIEW ref_full AS SELECT id,x FROM scores FOR VERSION AS OF 'main';
REFRESH MATERIALIZED VIEW live_full;
REFRESH MATERIALIZED VIEW ref_full;
RESET SESSION "ice_rest".incremental_refresh_enabled;

-- query 59
-- @skip_result_check=true
-- @result_rows_where=discrepancies=0
-- @result_rows_count=1
WITH actual AS (
  SELECT 1 AS source_id,id,x FROM live_scores UNION ALL SELECT 2,id,x FROM ref_scores
), expected AS (
  SELECT 1 AS source_id,id,x FROM live_full UNION ALL SELECT 2,id,x FROM ref_full
)
SELECT count(*) AS discrepancies FROM (
  (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)
  UNION ALL
  (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)
) AS differences;

-- query 60
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS live_full;
DROP MATERIALIZED VIEW IF EXISTS ref_full;
DROP MATERIALIZED VIEW IF EXISTS live_scores;
DROP MATERIALIZED VIEW IF EXISTS ref_scores;
DROP MATERIALIZED VIEW IF EXISTS live_count;
DROP MATERIALIZED VIEW IF EXISTS ref_count;
DROP TABLE IF EXISTS scores;
DROP MATERIALIZED VIEW IF EXISTS retained;
DROP MATERIALIZED VIEW IF EXISTS daily;
DROP MATERIALIZED VIEW IF EXISTS by_region;
DROP MATERIALIZED VIEW IF EXISTS by_order;
DROP MATERIALIZED VIEW IF EXISTS passed;
DROP TABLE IF EXISTS orders;
DROP TABLE IF EXISTS grouped_orders;
DROP TABLE IF EXISTS grades;
DROP MATERIALIZED VIEW mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.base_${uuid0} ;
DROP SCHEMA ice_rest.ns_${uuid0};
