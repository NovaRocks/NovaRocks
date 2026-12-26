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

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
USE ice_rest.ns_${uuid0};
SET SESSION novarocks_enable_materialized_view_rewrite = false;
CREATE TABLE partitioned_source (p INT, id BIGINT, payload VARCHAR)
WITH (format_version = 3, partitioning = ARRAY['p']);
INSERT INTO partitioned_source SELECT 2, id, to_hex(sha256(to_utf8(CAST(id AS VARCHAR))))
FROM TABLE(sequence(1, 2048)) AS retained(id);
INSERT INTO partitioned_source VALUES ROW(1, 1, 'old'), ROW(1, 2, 'old');
CREATE MATERIALIZED VIEW partitioned_mv WITH (partitioning = ARRAY['p']) AS
SELECT p, id FROM partitioned_source;
REFRESH MATERIALIZED VIEW partitioned_mv;

-- query 2
-- @skip_result_check=true
-- A metadata delete removes the whole source partition before the append.
DELETE FROM partitioned_source WHERE p = 1;
INSERT INTO partitioned_source VALUES ROW(1, 9, 'replacement');

-- query 3
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
table_tool="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py"
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_${uuid0}' partitioned_source drop-column payload
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_${uuid0}' partitioned_source move-first id

-- query 4
-- @skip_result_check=true
-- @result_contains=MV refresh: PartitionReplace
-- @result_contains=Affected target partitions: 1
EXPLAIN REFRESH MATERIALIZED VIEW partitioned_mv;

-- query 5
-- Two visible rows leave the selected S partition and one row enters.
-- @skip_result_check=true
-- @expect_update_count=3
REFRESH MATERIALIZED VIEW partitioned_mv;

-- query 6
-- @imv_equivalence_check=partitioned_mv
SELECT p, count(*) AS rows_visible, sum(id) AS total
FROM partitioned_mv GROUP BY p ORDER BY p;

-- query 7
-- @skip_result_check=true
-- A single row must be removed from a file with remaining rows.
DELETE FROM partitioned_source WHERE p = 2 AND id = 1;

-- query 8
-- @skip_result_check=true
-- @result_not_contains=MV refresh: PartitionReplace
EXPLAIN REFRESH MATERIALIZED VIEW partitioned_mv;

-- query 9
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW partitioned_mv;

-- query 10
-- @imv_equivalence_check=partitioned_mv
SELECT p, count(*) AS rows_visible, sum(id) AS total
FROM partitioned_mv GROUP BY p ORDER BY p;

-- query 11
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS partitioned_mv;
DROP TABLE IF EXISTS partitioned_source;
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};
