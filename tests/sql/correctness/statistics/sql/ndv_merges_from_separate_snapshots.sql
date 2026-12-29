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
-- The nearest sketches of two columns are registered on different snapshots. Queries use both, and an INSERT merges both.

-- @skip_trino=The case edits the statistics files of the NovaRocks table through the REST catalog.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ndv_split_${uuid0};
CREATE TABLE ice_rest.ndv_split_${uuid0}.split_rows (id BIGINT, k BIGINT) WITH (statistics_collect_on_write = false);
INSERT INTO ice_rest.ndv_split_${uuid0}.split_rows
  SELECT n, n % 10 FROM TABLE(sequence(1, 100)) AS numbers(n);
ANALYZE ice_rest.ndv_split_${uuid0}.split_rows WITH (columns = ARRAY['id']);
INSERT INTO ice_rest.ndv_split_${uuid0}.split_rows
  SELECT 100 + n, 10 + n % 10 FROM TABLE(sequence(1, 100)) AS numbers(n);
ANALYZE ice_rest.ndv_split_${uuid0}.split_rows WITH (columns = ARRAY['k']);

-- query 2
-- ANALYZE also registers the sketch of id again. Another engine's ANALYZE of k does not.
-- @result_contains=SKETCHES 1:id=100 2:k=20
shell: set -eu
python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' 'ndv_split_${uuid0}' 'split_rows' keep-sketch k
python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' 'ndv_split_${uuid0}' 'split_rows' sketches

-- query 3
-- id is 100: the second hundred was written without statistics and never
-- measured. k was measured over the whole table.
SHOW STATS FOR ice_rest.ndv_split_${uuid0}.split_rows;

-- query 4
-- @skip_result_check=true
ALTER TABLE ice_rest.ndv_split_${uuid0}.split_rows SET PROPERTIES statistics_collect_on_write = true;
INSERT INTO ice_rest.ndv_split_${uuid0}.split_rows
  SELECT 200 + n, 19 + n FROM TABLE(sequence(1, 10)) AS numbers(n);

-- query 5
-- Ten new values in each column.
SHOW STATS FOR ice_rest.ndv_split_${uuid0}.split_rows;

-- query 6
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest.ndv_split_${uuid0}.split_rows;
DROP SCHEMA IF EXISTS ice_rest.ndv_split_${uuid0};
