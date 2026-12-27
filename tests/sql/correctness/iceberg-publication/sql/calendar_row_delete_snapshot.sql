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
-- Snapshot row DELETE removes only the two rows visible at the start.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.rows_under_test (id BIGINT, d DATE, value BIGINT)
WITH (format_version = 3, max_commit_retry = 3,
      extra_properties = MAP(
        ARRAY['commit.retry.min-wait-ms', 'commit.retry.max-wait-ms', 'write.delete.mode', 'write.update.mode', 'write.merge.mode', 'write.delete.isolation-level'],
        ARRAY['0', '0', 'merge-on-read', 'merge-on-read', 'merge-on-read', 'snapshot']));

-- query 2
-- @skip_result_check=true
-- @expect_update_count=3
-- @statement_stats=nodes>=1
-- @statement_stats=physicalWrittenBytes>0
INSERT INTO ice_rest.ns_${uuid0}.rows_under_test VALUES
  ROW(1, DATE '1995-01-01', 10),
  ROW(2, DATE '1995-07-02', 20),
  ROW(3, DATE '1996-01-01', 30);

-- query 3
SELECT count(*) AS mixed_files FROM ice_rest.ns_${uuid0}."rows_under_test$files" WHERE content = 0 AND record_count = 3;

-- query 4
-- @skip_result_check=true
-- @result_contains=RowLevelDelete
-- @result_contains=DeletionVector
-- @result_not_contains=TableDelete
EXPLAIN DELETE FROM ice_rest.ns_${uuid0}.rows_under_test WHERE year(d) = 1995;

-- query 5
-- @result_contains=RWM12_TRAFFIC_BASELINE_OK
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/iceberg-publication/verify_interleaving.py" baseline '${iceberg_rest_uri}' calendar_row_delete_snapshot '${uuid0}'

-- query 6
-- @publication_catalog_fault=table-commit,before-requirement-check-hold-for-concurrent-shell
-- @publication_catalog_concurrent_shell=set -eu; tmp_sql=$(mktemp "${TMPDIR:-/tmp}/calendar-companion-XXXXXX"); trap 'rm -f "$tmp_sql"' EXIT; printf '%s\n' "INSERT INTO ice_rest.ns_${uuid0}.rows_under_test VALUES (4, DATE '1995-10-11', 40);" > "$tmp_sql"; "${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-sql.sh" "$tmp_sql"
-- @skip_result_check=true
-- @expect_update_count=2
-- @statement_stats=nodes>=1
DELETE FROM ice_rest.ns_${uuid0}.rows_under_test WHERE year(d) = 1995;

-- query 7
-- @result_contains=RWM12_SPARK_READBACK_OK
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/iceberg-publication/verify_interleaving.py" finish '${iceberg_rest_uri}' calendar_row_delete_snapshot '${uuid0}' 'ns_${uuid0}.rows_under_test' 2 'id,d,value' '[[3, "1996-01-01", 30], [4, "1995-10-11", 40]]' 'false'

-- query 8
SELECT head.operation, parent.operation AS parent_operation
FROM ice_rest.ns_${uuid0}."rows_under_test$refs" AS r
JOIN ice_rest.ns_${uuid0}."rows_under_test$snapshots" AS head ON r.snapshot_id = head.snapshot_id
JOIN ice_rest.ns_${uuid0}."rows_under_test$snapshots" AS parent ON head.parent_id = parent.snapshot_id
JOIN ice_rest.ns_${uuid0}."rows_under_test$snapshots" AS seed ON parent.parent_id = seed.snapshot_id
WHERE r.name = 'main' AND seed.parent_id IS NULL AND seed.operation = 'append';

-- query 9
SELECT id, d, value FROM ice_rest.ns_${uuid0}.rows_under_test ORDER BY id;

-- query 10
-- @cleanup=true
-- @skip_result_check=true
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0} CASCADE;
