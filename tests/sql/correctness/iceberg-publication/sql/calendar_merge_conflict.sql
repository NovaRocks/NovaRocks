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
-- A concurrent Spark delete removes one of the matched target rows.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.rows_under_test (id BIGINT, d DATE, value BIGINT)
WITH (format_version = 3, max_commit_retry = 3,
      extra_properties = MAP(
        ARRAY['commit.retry.min-wait-ms', 'commit.retry.max-wait-ms', 'write.delete.mode', 'write.update.mode', 'write.merge.mode', 'write.delete.isolation-level'],
        ARRAY['0', '0', 'merge-on-read', 'merge-on-read', 'merge-on-read', 'serializable']));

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
-- @result_contains=RWM12_TRAFFIC_BASELINE_OK
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/iceberg-publication/verify_interleaving.py" baseline '${iceberg_rest_uri}' calendar_merge_conflict '${uuid0}'

-- query 5
-- @publication_catalog_fault=table-commit,before-requirement-check-hold-for-concurrent-shell
-- @publication_catalog_concurrent_shell=set -eu; tmp_sql=$(mktemp "${TMPDIR:-/tmp}/calendar-companion-XXXXXX"); trap 'rm -f "$tmp_sql"' EXIT; printf '%s\n' "DELETE FROM ice_rest.ns_${uuid0}.rows_under_test WHERE id = 2;" > "$tmp_sql"; "${NOVAROCKS_WORKSPACE_ROOT:-.}/docker/iceberg-rest/spark-sql.sh" "$tmp_sql"
-- @expect_trino_error=ICEBERG_COMMIT_ERROR,EXTERNAL
MERGE INTO ice_rest.ns_${uuid0}.rows_under_test t
USING (SELECT 1 AS id UNION ALL SELECT 2 UNION ALL SELECT 3) s
ON t.id = s.id AND year(t.d) = 1995
WHEN MATCHED THEN UPDATE SET value = t.value + 1;

-- query 6
-- @result_contains=RWM12_SPARK_READBACK_OK
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/iceberg-publication/verify_interleaving.py" finish '${iceberg_rest_uri}' calendar_merge_conflict '${uuid0}' 'ns_${uuid0}.rows_under_test' 1 'id,d,value' '[[1, "1995-01-01", 10], [3, "1996-01-01", 30]]' 'false'

-- query 7
SELECT head.operation, parent.operation AS parent_operation
FROM ice_rest.ns_${uuid0}."rows_under_test$refs" AS r
JOIN ice_rest.ns_${uuid0}."rows_under_test$snapshots" AS head ON r.snapshot_id = head.snapshot_id
JOIN ice_rest.ns_${uuid0}."rows_under_test$snapshots" AS parent ON head.parent_id = parent.snapshot_id
WHERE r.name = 'main' AND parent.parent_id IS NULL;

-- query 8
SELECT id, d, value FROM ice_rest.ns_${uuid0}.rows_under_test ORDER BY id;

-- query 9
-- @cleanup=true
-- @skip_result_check=true
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0} CASCADE;
