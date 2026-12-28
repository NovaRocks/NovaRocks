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
-- A referenced input widening rebuilds the MV when its declared output stays unchanged.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.base_${uuid0} (
  id INT NOT NULL,
  amount INT
) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.base_${uuid0} VALUES
  ROW(1, 100),
  ROW(2, 50);

-- query 2
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
SET SESSION novarocks_enable_materialized_view_rewrite = false;
CREATE MATERIALIZED VIEW mv_${uuid0} AS SELECT id, CAST(amount AS BIGINT) AS amount FROM base_${uuid0};

-- query 3
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW mv_${uuid0};

-- query 4
-- Initial MV state.
SELECT id, amount FROM mv_${uuid0} ORDER BY id;

-- query 5
-- Another engine widens the referenced input without changing the MV output declaration.
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
table_tool="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py"
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_${uuid0}' 'base_${uuid0}' set-type amount long

-- query 6
-- @skip_result_check=true
INSERT INTO base_${uuid0} VALUES ROW(3, 2147483648);
REFRESH MATERIALIZED VIEW mv_${uuid0};

-- query 7
SELECT id, amount FROM mv_${uuid0} ORDER BY id;

-- query 8
SELECT id, CAST(amount AS BIGINT) AS amount FROM base_${uuid0} ORDER BY id;

-- query 9
-- @skip_result_check=true
CREATE TABLE grouped (k INT, v BIGINT) WITH (format_version = 3);
INSERT INTO grouped VALUES (1, 10);
CREATE MATERIALIZED VIEW hidden_key AS SELECT count(*) AS n FROM grouped GROUP BY k;
CREATE MATERIALIZED VIEW visible_key GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL AS SELECT k FROM grouped;
REFRESH MATERIALIZED VIEW hidden_key;
REFRESH MATERIALIZED VIEW visible_key;

-- query 10
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
table_tool="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py"
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_${uuid0}' grouped set-type k long

-- query 11
-- @skip_result_check=true
-- @result_rows_where=matched=2
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name IN ('hidden_key', 'visible_key')
  AND freshness = 'STALE';

-- query 12
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT * FROM visible_key;

-- query 13
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
REFRESH MATERIALIZED VIEW visible_key;

-- query 14
-- @skip_result_check=true
-- @expect_update_count=1
REFRESH MATERIALIZED VIEW hidden_key;

-- query 15
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.hidden_key,publications=2,view=true,full-refreshes=2,full-refresh-last=true,binding-changes=1
-- @result_rows_where=n=1
-- @result_rows_count=1
SELECT n FROM hidden_key;

-- query 16
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS hidden_key;
DROP MATERIALIZED VIEW IF EXISTS visible_key;
DROP TABLE IF EXISTS grouped;
DROP MATERIALIZED VIEW mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.base_${uuid0} ;
DROP SCHEMA ice_rest.ns_${uuid0};
