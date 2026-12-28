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
-- Compare executed scans and rows with independently captured REST publications.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.mv_reads_${uuid0};
CREATE TABLE ice_rest.mv_reads_${uuid0}.receipt_base (
    id BIGINT NOT NULL, amount BIGINT NOT NULL
) WITH (format_version = 3);
INSERT INTO ice_rest.mv_reads_${uuid0}.receipt_base VALUES ROW(1, 10), ROW(2, 20);
CREATE VIEW ice_rest.mv_reads_${uuid0}.receipt_source AS
SELECT id, amount FROM ice_rest.mv_reads_${uuid0}.receipt_base WHERE id = 1;
CREATE MATERIALIZED VIEW ice_rest.mv_reads_${uuid0}.receipt_rows
GRACE PERIOD INTERVAL '0' SECOND AS
SELECT id, amount AS value FROM ice_rest.mv_reads_${uuid0}.receipt_source;
CREATE MATERIALIZED VIEW ice_rest.mv_reads_${uuid0}.receipt_count AS
SELECT count(*) AS entries FROM ice_rest.mv_reads_${uuid0}.receipt_base;
REFRESH MATERIALIZED VIEW ice_rest.mv_reads_${uuid0}.receipt_rows;
REFRESH MATERIALIZED VIEW ice_rest.mv_reads_${uuid0}.receipt_count;

-- query 2
-- @result_contains=MV_READ_RECEIPTS_BASELINE
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_public_view_read_receipts.py" baseline '${iceberg_rest_uri}' 'mv_reads_${uuid0}'

-- query 3
-- @skip_result_check=true
-- @restart_fe_after_step=true
SELECT 1;

-- query 4
-- @tags=test-capability:mv-index-first-scan-hold
-- @skip_result_check=true
-- @result_contains=SCAN mv_reads_${uuid0}.__novarocks_mv_storage_
-- @result_not_contains=SCAN mv_reads_${uuid0}.receipt_base
EXPLAIN ANALYZE SELECT id, value FROM ice_rest.mv_reads_${uuid0}.receipt_rows ORDER BY id;

-- query 5
SELECT id, value FROM ice_rest.mv_reads_${uuid0}.receipt_rows ORDER BY id;

-- query 6
-- @skip_result_check=true
-- @result_contains=MV refresh: NoChange
EXPLAIN REFRESH MATERIALIZED VIEW ice_rest.mv_reads_${uuid0}.receipt_rows;

-- query 7
-- @skip_result_check=true
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW ice_rest.mv_reads_${uuid0}.receipt_rows;

-- query 8
-- With discovery held, named reads and refreshes leave the base query on its source.
-- @skip_result_check=true
SET SESSION novarocks_enable_materialized_view_rewrite = true;

-- query 9
-- @skip_result_check=true
-- @result_contains=SCAN mv_reads_${uuid0}.receipt_base
-- @result_not_contains=SCAN mv_reads_${uuid0}.__novarocks_mv_storage_
EXPLAIN ANALYZE SELECT id, amount AS value FROM ice_rest.mv_reads_${uuid0}.receipt_base WHERE id = 1 ORDER BY id;

-- query 10
-- @tags=test-capability:mv-index-first-scan-hold
-- @explain_not_contains=rewritten with mv:
SELECT id, amount AS value FROM ice_rest.mv_reads_${uuid0}.receipt_base WHERE id = 1 ORDER BY id;

-- query 11
-- @skip_result_check=true
-- @restart_fe_after_step=true
SELECT 1;

-- query 12
-- @tags=test-capability:mv-index-first-scan-hold
-- @skip_result_check=true
-- @result_contains=SCAN mv_reads_${uuid0}.__novarocks_mv_storage_
-- @result_not_contains=SCAN mv_reads_${uuid0}.receipt_base
EXPLAIN ANALYZE SELECT entries FROM ice_rest.mv_reads_${uuid0}.receipt_count;

-- query 13
SELECT entries FROM ice_rest.mv_reads_${uuid0}.receipt_count;

-- query 14
-- @skip_result_check=true
-- @result_contains=MV refresh: NoChange
EXPLAIN REFRESH MATERIALIZED VIEW ice_rest.mv_reads_${uuid0}.receipt_count;

-- query 15
-- @skip_result_check=true
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW ice_rest.mv_reads_${uuid0}.receipt_count;

-- query 16
-- With discovery held, named reads and refreshes leave the base query on its source.
-- @skip_result_check=true
SET SESSION novarocks_enable_materialized_view_rewrite = true;

-- query 17
-- @skip_result_check=true
-- @result_contains=SCAN mv_reads_${uuid0}.receipt_base
-- @result_not_contains=SCAN mv_reads_${uuid0}.__novarocks_mv_storage_
EXPLAIN ANALYZE SELECT count(*) AS entries FROM ice_rest.mv_reads_${uuid0}.receipt_base;

-- query 18
-- @tags=test-capability:mv-index-first-scan-hold
-- @explain_not_contains=rewritten with mv:
SELECT count(*) AS entries FROM ice_rest.mv_reads_${uuid0}.receipt_base;

-- query 19
-- @skip_result_check=true
SET SESSION novarocks_enable_materialized_view_rewrite = false;
COMMENT ON COLUMN ice_rest.mv_reads_${uuid0}.receipt_count.entries IS 'publication receipt';

-- query 20
-- @result_contains=MV_READ_RECEIPTS_COMMENTED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_public_view_read_receipts.py" commented '${iceberg_rest_uri}' 'mv_reads_${uuid0}'

-- query 21
-- @skip_result_check=true
-- @result_contains=SCAN mv_reads_${uuid0}.__novarocks_mv_storage_
-- @result_not_contains=SCAN mv_reads_${uuid0}.receipt_base
EXPLAIN ANALYZE SELECT entries FROM ice_rest.mv_reads_${uuid0}.receipt_count;

-- query 22
SELECT entries FROM ice_rest.mv_reads_${uuid0}.receipt_count;

-- query 23
-- @skip_result_check=true
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW ice_rest.mv_reads_${uuid0}.receipt_count;

-- query 24
-- @result_contains=MV_READ_RECEIPTS_ANNOTATED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_public_view_read_receipts.py" annotated '${iceberg_rest_uri}' 'mv_reads_${uuid0}'

-- query 25
-- @skip_result_check=true
CREATE OR REPLACE VIEW ice_rest.mv_reads_${uuid0}.receipt_source AS
SELECT id, amount FROM ice_rest.mv_reads_${uuid0}.receipt_base WHERE id = 2;

-- query 26
-- @skip_result_check=true
-- @result_contains=SCAN mv_reads_${uuid0}.receipt_base
-- @result_not_contains=SCAN mv_reads_${uuid0}.__novarocks_mv_storage_
EXPLAIN ANALYZE SELECT id, value FROM ice_rest.mv_reads_${uuid0}.receipt_rows ORDER BY id;

-- query 27
SELECT id, value FROM ice_rest.mv_reads_${uuid0}.receipt_rows ORDER BY id;

-- query 28
-- @result_contains=MV_READ_RECEIPTS_STALE
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_public_view_read_receipts.py" stale '${iceberg_rest_uri}' 'mv_reads_${uuid0}'

-- query 29
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ice_rest.mv_reads_${uuid0}.receipt_count;
DROP MATERIALIZED VIEW IF EXISTS ice_rest.mv_reads_${uuid0}.receipt_rows;
DROP VIEW IF EXISTS ice_rest.mv_reads_${uuid0}.receipt_source;
DROP TABLE IF EXISTS ice_rest.mv_reads_${uuid0}.receipt_base;
DROP SCHEMA IF EXISTS ice_rest.mv_reads_${uuid0};
