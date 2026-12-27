-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0.
--
-- @sequential=true

-- query 1
-- @skip_result_check=true
SET SESSION novarocks_enable_materialized_view_rewrite = true;
CREATE TABLE ice_rest.${case_db}.policy_source (amount BIGINT) WITH (format_version = 3);
INSERT INTO ice_rest.${case_db}.policy_source
SELECT -number FROM TABLE(sequence(1, 12000)) AS cold(number)
UNION ALL SELECT amount FROM (VALUES BIGINT '10', BIGINT '20') AS hot(amount);
CREATE MATERIALIZED VIEW ice_rest.${case_db}.policy_mv
GRACE PERIOD INTERVAL '1' DAY WHEN STALE INLINE AS
SELECT amount FROM ice_rest.${case_db}.policy_source WHERE amount > 0;
REFRESH MATERIALIZED VIEW ice_rest.${case_db}.policy_mv;

-- query 2
-- @result_contains=MV_READ_RECEIPTS_STRATEGY
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_public_view_read_receipts.py" strategy '${iceberg_rest_uri}' '${case_db}' policy_mv PT24H INLINE

-- query 3
-- @result_contains=GRACE PERIOD INTERVAL '1 0:00:00' DAY TO SECOND
-- @result_contains=WHEN STALE INLINE
SHOW CREATE MATERIALIZED VIEW ice_rest.${case_db}.policy_mv;

-- query 4
-- @skip_result_check=true
INSERT INTO ice_rest.${case_db}.policy_source VALUES BIGINT '-1';
SET SESSION ice_rest.incremental_refresh_enabled = false;

-- query 5
-- @mv_rest_document_graph=${case_db}.policy_mv,publications=1,view=true,table-commits=3,full-refreshes=1,logical-rows=2
-- @skip_result_check=true
-- @result_contains=MV refresh: FullReplace
EXPLAIN REFRESH MATERIALIZED VIEW ice_rest.${case_db}.policy_mv;

-- query 6
-- @skip_result_check=true
-- @expect_update_count=2
-- @mv_rest_document_graph=${case_db}.policy_mv,publications=2,view=true,table-commits=4,full-refreshes=2,source=policy_source,logical-rows=2,full-refresh-last=true
REFRESH MATERIALIZED VIEW ice_rest.${case_db}.policy_mv;

-- query 7
-- @skip_result_check=true
-- @result_contains=MV refresh: FullReplace
-- @result_contains=Reason: IncrementalRefreshDisabled
-- @result_contains=Published policy applied: false
EXPLAIN REFRESH MATERIALIZED VIEW ice_rest.${case_db}.policy_mv;

-- query 8
-- @skip_result_check=true
-- @expect_update_count=2
-- @mv_rest_document_graph=${case_db}.policy_mv,publications=3,view=true,table-commits=5,full-refreshes=3,source=policy_source,logical-rows=2
REFRESH MATERIALIZED VIEW ice_rest.${case_db}.policy_mv;

-- query 9
-- @skip_result_check=true
RESET SESSION ice_rest.incremental_refresh_enabled;

-- query 10
-- @skip_result_check=true
CREATE OR REPLACE MATERIALIZED VIEW ice_rest.${case_db}.policy_mv
GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL AS
SELECT amount FROM ice_rest.${case_db}.policy_source WHERE amount > 0;
REFRESH MATERIALIZED VIEW ice_rest.${case_db}.policy_mv;

-- query 11
-- @skip_result_check=true
-- @restart_fe_after_step=true
INSERT INTO ice_rest.${case_db}.policy_source VALUES BIGINT '6';

-- query 12
-- @tags=test-capability:mv-index-first-scan-hold
-- The first named read after the FE restart uses zero/FAIL.
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT amount FROM ice_rest.${case_db}.policy_mv;

-- query 13
-- @result_contains=MV_READ_RECEIPTS_STRATEGY
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_public_view_read_receipts.py" strategy '${iceberg_rest_uri}' '${case_db}' policy_mv PT0S FAIL

-- query 14
-- @result_contains=GRACE PERIOD INTERVAL '0 0:00:00' DAY TO SECOND
-- @result_contains=WHEN STALE FAIL
SHOW CREATE MATERIALIZED VIEW ice_rest.${case_db}.policy_mv;

-- query 15
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW ice_rest.${case_db}.policy_mv;

-- query 16
-- @skip_result_check=true
SET SESSION novarocks_enable_materialized_view_rewrite = true;

-- query 17
-- @tags=test-capability:mv-index-first-scan-hold
-- Before the first scan, reading and refreshing by name leave the candidate index cold.
-- @explain_not_contains=rewritten with mv:
SELECT SUM(amount) AS total FROM ice_rest.${case_db}.policy_source WHERE amount > 0;

-- query 18
-- Create a fresh local candidate before the valid and malformed policy comparisons.
-- @skip_result_check=true
DROP MATERIALIZED VIEW ice_rest.${case_db}.policy_mv;
CREATE MATERIALIZED VIEW ice_rest.${case_db}.policy_mv
GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL AS
SELECT amount FROM ice_rest.${case_db}.policy_source WHERE amount > 0;
REFRESH MATERIALIZED VIEW ice_rest.${case_db}.policy_mv;

-- query 19
-- The later comparison uses the same base query over the same source snapshot.
-- @explain_contains=rewritten with mv: policy_mv
SELECT SUM(amount) AS total FROM ice_rest.${case_db}.policy_source WHERE amount > 0;

-- query 20
-- @result_contains=MV_POLICY_REST_COMMITTED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_refresh_policy_rest.py" bad-grace '${iceberg_rest_uri}' '${case_db}' "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-refresh-policy/${uuid0}"

-- query 21
-- @retry_count=1
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
-- @expect_error=invalid MV document contract: invalid trino.materialized-view.grace-period: "NOT-A-DURATION"
SELECT amount FROM ice_rest.${case_db}.policy_mv;

-- query 22
-- @explain_not_contains=rewritten with mv: policy_mv
SELECT SUM(amount) AS total FROM ice_rest.${case_db}.policy_source WHERE amount > 0;

-- query 23
-- @skip_result_check=true
INSERT INTO ice_rest.${case_db}.policy_source VALUES BIGINT '7';

-- query 24
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW ice_rest.${case_db}.policy_mv;

-- query 25
-- @result_contains=MV_POLICY_INVALID_REFRESH_COMMITTED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_refresh_policy_rest.py" grace-refreshed '${iceberg_rest_uri}' '${case_db}' "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-refresh-policy/${uuid0}"

-- query 26
-- Restore valid grace while making the other policy invalid.
-- @result_contains=MV_POLICY_REST_COMMITTED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_refresh_policy_rest.py" bad-stale '${iceberg_rest_uri}' '${case_db}' "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-refresh-policy/${uuid0}"

-- query 27
-- @retry_count=1
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
-- @expect_error=invalid MV document contract: invalid trino.materialized-view.when-stale-behavior: "IGNORE"
SELECT amount FROM ice_rest.${case_db}.policy_mv;

-- query 28
-- @explain_not_contains=rewritten with mv: policy_mv
SELECT SUM(amount) AS total FROM ice_rest.${case_db}.policy_source WHERE amount > 0;

-- query 29
-- @skip_result_check=true
INSERT INTO ice_rest.${case_db}.policy_source VALUES BIGINT '8';

-- query 30
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW ice_rest.${case_db}.policy_mv;

-- query 31
-- @result_contains=MV_POLICY_INVALID_REFRESH_COMMITTED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_refresh_policy_rest.py" stale-refreshed '${iceberg_rest_uri}' '${case_db}' "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-refresh-policy/${uuid0}"

-- query 32
-- @result_contains=MV_POLICY_REST_COMMITTED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_refresh_policy_rest.py" restore '${iceberg_rest_uri}' '${case_db}' "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-refresh-policy/${uuid0}"

-- query 33
-- Restoring valid policies without any local DDL makes the candidate usable again.
-- @explain_contains=rewritten with mv: policy_mv
SELECT SUM(amount) AS total FROM ice_rest.${case_db}.policy_source WHERE amount > 0;

-- query 34
SELECT SUM(amount) AS total FROM ice_rest.${case_db}.policy_mv;

-- query 35
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ice_rest.${case_db}.policy_mv;
DROP TABLE IF EXISTS ice_rest.${case_db}.policy_source;
