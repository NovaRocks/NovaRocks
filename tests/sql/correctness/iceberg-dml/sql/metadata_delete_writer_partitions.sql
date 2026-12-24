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
-- Partition values of the Java writer are not always the transform of the exact
-- source value. Truncating the smallest INT wraps to a large value, and a
-- negative timestamp ending in .999999 is stored one day early. DELETE and
-- reads must follow the rows, not the ideal transform.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.mdwp_${uuid0};
CREATE TABLE ice_rest.mdwp_${uuid0}.wrapped (id BIGINT, x INTEGER)
WITH (partitioning = ARRAY['truncate(x, 10)'], format_version = 2);
CREATE TABLE ice_rest.mdwp_${uuid0}.fractional (id BIGINT, ts TIMESTAMP(6))
WITH (partitioning = ARRAY['day(ts)'], format_version = 2);

-- query 2
-- @skip_result_check=true
-- @result_contains=WRITER_PARTITIONS_OK
shell: set -eu
tmp_sql="$(mktemp "${TMPDIR:-/tmp}/novarocks-writer-partitions-XXXXXX.sql")"
trap 'rm -f "$tmp_sql"' EXIT
cat > "$tmp_sql" <<'SPARK_SQL'
INSERT INTO ice_rest.mdwp_${uuid0}.wrapped VALUES
  (1, CAST(-2147483648 AS INT)), (2, 5), (3, 250);
INSERT INTO ice_rest.mdwp_${uuid0}.fractional VALUES
  (1, TIMESTAMP_NTZ '1969-12-31 00:00:00.999999');
INSERT INTO ice_rest.mdwp_${uuid0}.fractional VALUES
  (2, TIMESTAMP_NTZ '1969-12-30 12:00:00');
INSERT INTO ice_rest.mdwp_${uuid0}.fractional VALUES
  (3, TIMESTAMP_NTZ '1969-12-31 12:00:00');
SPARK_SQL
"${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-sql.sh" "$tmp_sql"
printf 'WRITER_PARTITIONS_OK\n'

-- query 3
-- The smallest INT is stored under 2147483646.
SELECT f."partition".x_truncate_10 AS x_trunc, f.record_count
FROM ice_rest.mdwp_${uuid0}."wrapped$files" AS f
WHERE f.content = 0 ORDER BY 1;

-- query 4
-- Rows 1 and 2 are both stored under 1969-12-30.
SELECT CAST(f."partition".ts_day AS VARCHAR) AS ts_day, f.record_count
FROM ice_rest.mdwp_${uuid0}."fractional$files" AS f
WHERE f.content = 0 ORDER BY 1;

-- query 5
-- @skip_result_check=true
-- @expect_update_count=1
-- @statement_stats=nodes=0
DELETE FROM ice_rest.mdwp_${uuid0}.wrapped WHERE x >= 100;

-- query 6
SELECT id, x FROM ice_rest.mdwp_${uuid0}.wrapped ORDER BY id;

-- query 7
-- @skip_result_check=true
-- @expect_update_count=2
-- @statement_stats=nodes=0
DELETE FROM ice_rest.mdwp_${uuid0}.wrapped WHERE x < 100;

-- query 8
SELECT count(*) AS remaining FROM ice_rest.mdwp_${uuid0}.wrapped;

-- query 9
SELECT id FROM ice_rest.mdwp_${uuid0}.fractional
WHERE ts = TIMESTAMP '1969-12-31 00:00:00.999999';

-- query 10
-- @skip_result_check=true
-- @expect_update_count=1
-- @statement_stats=nodes=0
DELETE FROM ice_rest.mdwp_${uuid0}.fractional
WHERE ts < TIMESTAMP '1969-12-31 00:00:00.000000';

-- query 11
SELECT id FROM ice_rest.mdwp_${uuid0}.fractional ORDER BY id;

-- query 12
-- @skip_result_check=true
-- @expect_update_count=2
-- @statement_stats=nodes=0
DELETE FROM ice_rest.mdwp_${uuid0}.fractional
WHERE ts >= TIMESTAMP '1969-12-31 00:00:00.000000'
  AND ts < TIMESTAMP '1970-01-01 00:00:00.000000';

-- query 13
SELECT count(*) AS remaining FROM ice_rest.mdwp_${uuid0}.fractional;

-- query 14
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE ice_rest.mdwp_${uuid0}.wrapped;
DROP TABLE ice_rest.mdwp_${uuid0}.fractional;
DROP SCHEMA ice_rest.mdwp_${uuid0};
