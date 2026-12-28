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
-- An invalid original definition is stale on refresh and invalid on direct read. The original storage remains.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_a11_rename_${uuid0};
CREATE TABLE ice_rest.ns_a11_rename_${uuid0}.base_${uuid0} (
  id INT NOT NULL,
  region VARCHAR,
  amount BIGINT
) WITH (format_version = 3);
INSERT INTO ice_rest.ns_a11_rename_${uuid0}.base_${uuid0} VALUES
  ROW(1, 'US', 100),
  ROW(2, 'EU', 50),
  ROW(3, 'US', 200);

-- query 2
-- @skip_result_check=true
USE ice_rest.ns_a11_rename_${uuid0};
CREATE MATERIALIZED VIEW mv_${uuid0} GRACE PERIOD INTERVAL '0' SECOND AS SELECT id, region, amount FROM base_${uuid0} WHERE region = 'US';

-- query 3
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW mv_${uuid0};

-- query 4
-- Initial MV state: US rows only.
SELECT id, region, amount FROM mv_${uuid0} ORDER BY id;

-- query 5
-- External engine: rename base column `region` -> `area` (same field id).
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
table_tool="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py"
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_a11_rename_${uuid0}' 'base_${uuid0}' rename-column region area

-- query 6
-- NovaRocks INSERT using positional syntax (column order: id, area, amount after rename).
-- Positional insert bypasses the session-cached column name check and lets the
-- sink reload the schema from the REST catalog.
-- @skip_result_check=true
INSERT INTO ice_rest.ns_a11_rename_${uuid0}.base_${uuid0} VALUES ROW(4, 'US', 300);

-- query 7
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
REFRESH MATERIALIZED VIEW mv_${uuid0};

-- query 8
-- @expect_sql_code=sql.analyze.invalid_view
-- @expect_error=Column 'region' cannot be resolved.
SELECT id, region, amount FROM mv_${uuid0} ORDER BY id;

-- query 9
-- The view cannot be read, so give its exact storage metadata a fixed table name.
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
workspace="${NOVAROCKS_WORKSPACE_ROOT:-.}"
target="$(python3 "$workspace/tests/sql/fixtures/mv_view_storage.py" '${iceberg_rest_uri}' 'ns_a11_rename_${uuid0}' 'mv_${uuid0}')"
storage="${target##*/}"
curl --silent --show-error --max-time 15 --fail "$target" | python3 -c '
import json
import sys

metadata = json.load(sys.stdin)["metadata"]
record = "novarocks.doc.v2.record.novarocks.mv~publication"
snapshot = metadata["current-snapshot-id"]
assert isinstance(snapshot, int) and snapshot > 0
assert metadata["refs"]["main"]["snapshot-id"] == snapshot
(current,) = [snap for snap in metadata["snapshots"] if snap["snapshot-id"] == snapshot]
assert [snap for snap in metadata["snapshots"] if record in snap["summary"]] == [current]
assert current["summary"][record].startswith("2.")
'
python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' 'ns_a11_rename_${uuid0}' "$storage" register retained_${uuid0}

-- query 10
-- The original rows remain in the storage.
SELECT id, region, amount FROM ice_rest.ns_a11_rename_${uuid0}.retained_${uuid0} ORDER BY id;

-- query 11
-- @skip_result_check=true
CREATE TABLE recover (id INT, amount BIGINT) WITH (format_version = 3);
-- The selective MV must beat a base scan on cost once the column name is restored.
INSERT INTO recover SELECT CAST(-n AS INTEGER), -n FROM TABLE(sequence(1, 12000)) t(n);
INSERT INTO recover VALUES (1, 10);
-- Keep the filter's required columns available in the SPJ rewrite candidate.
CREATE MATERIALIZED VIEW recovered GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL AS SELECT id, amount FROM recover WHERE amount > 0;
REFRESH MATERIALIZED VIEW recovered;
SET SESSION novarocks_enable_materialized_view_rewrite = true;

-- query 12
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
table_tool="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py"
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_a11_rename_${uuid0}' recover rename-column amount original_amount

-- query 13
-- @skip_result_check=true
-- @result_rows_where=matched=1
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_a11_rename_${uuid0}' AND name IN ('recovered')
  AND freshness = 'STALE';

-- query 14
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT * FROM recovered;

-- query 15
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
REFRESH MATERIALIZED VIEW recovered;

-- query 16
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
table_tool="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py"
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_a11_rename_${uuid0}' recover rename-column original_amount amount

-- query 17
-- @skip_result_check=true
-- @result_rows_where=matched=1
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_a11_rename_${uuid0}' AND name IN ('recovered')
  AND freshness = 'FRESH';

-- query 18
-- @skip_result_check=true
-- @result_contains=rewritten with mv: recovered
-- @mv_rest_document_graph=ns_a11_rename_${uuid0}.recovered,publications=1,view=true,full-refreshes=1
EXPLAIN SELECT id FROM recover WHERE amount > 0;

-- query 19
-- @skip_result_check=true
CREATE TABLE positional (id INT, a INT, b INT) WITH (format_version = 3);
INSERT INTO positional VALUES (1, 1, 3);
CREATE MATERIALIZED VIEW positional_mv GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL AS
SELECT z FROM positional AS q(z,x,y) WHERE x < y;
REFRESH MATERIALIZED VIEW positional_mv;

-- query 20
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
table_tool="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py"
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_a11_rename_${uuid0}' positional rename-column a a2

-- query 21
-- @skip_result_check=true
-- @result_rows_where=matched=1
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_a11_rename_${uuid0}' AND name IN ('positional_mv')
  AND freshness = 'FRESH';

-- query 22
-- @skip_result_check=true
INSERT INTO positional (id,a2,b) VALUES (2,1,3);

-- query 23
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_a11_rename_${uuid0}.positional_mv,publications=2,view=true,full-refreshes=2,binding-changes=1
REFRESH MATERIALIZED VIEW positional_mv;

-- query 24
-- @skip_result_check=true
-- @result_rows_where=n=2
-- @result_rows_expect=total=3
-- @result_rows_count=1
SELECT count(*) AS n, sum(z) AS total FROM positional_mv;

-- query 25
-- @cleanup=true
-- @skip_result_check=true
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' 'ns_a11_rename_${uuid0}' retained_${uuid0} drop --if-exists

-- query 26
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS recovered;
DROP TABLE IF EXISTS recover;
DROP MATERIALIZED VIEW IF EXISTS positional_mv;
DROP TABLE IF EXISTS positional;
DROP MATERIALIZED VIEW mv_${uuid0};
DROP TABLE ice_rest.ns_a11_rename_${uuid0}.base_${uuid0} ;
DROP SCHEMA ice_rest.ns_a11_rename_${uuid0};
