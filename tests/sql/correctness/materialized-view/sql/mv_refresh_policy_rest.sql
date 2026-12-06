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
CREATE OR REPLACE MATERIALIZED VIEW ice_rest.${case_db}.policy_mv
GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL AS
SELECT amount FROM ice_rest.${case_db}.policy_source WHERE amount > 0;
REFRESH MATERIALIZED VIEW ice_rest.${case_db}.policy_mv;

-- query 5
-- @skip_result_check=true
-- @imv_accelerator_wipe_restart=${case_db}.policy_mv,catalog=ice_rest
INSERT INTO ice_rest.${case_db}.policy_source VALUES BIGINT '6';

-- query 6
-- The first named read after the Accelerator wipe and FE restart uses zero/FAIL.
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT amount FROM ice_rest.${case_db}.policy_mv;

-- query 7
-- @result_contains=MV_READ_RECEIPTS_STRATEGY
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_public_view_read_receipts.py" strategy '${iceberg_rest_uri}' '${case_db}' policy_mv PT0S FAIL

-- query 8
-- @result_contains=GRACE PERIOD INTERVAL '0 0:00:00' DAY TO SECOND
-- @result_contains=WHEN STALE FAIL
SHOW CREATE MATERIALIZED VIEW ice_rest.${case_db}.policy_mv;

-- query 9
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW ice_rest.${case_db}.policy_mv;

-- query 10
-- The later comparison uses the same base query over the same source snapshot.
-- @explain_contains=rewritten with mv: policy_mv
SELECT SUM(amount) AS total FROM ice_rest.${case_db}.policy_source WHERE amount > 0;

-- query 11
-- @result_contains=MV_POLICY_REST_COMMITTED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_refresh_policy_rest.py" bad-grace '${iceberg_rest_uri}' '${case_db}' "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-refresh-policy/${uuid0}"

-- query 12
-- @retry_count=1
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
-- @expect_error=invalid MV document contract: invalid trino.materialized-view.grace-period: "NOT-A-DURATION"
SELECT amount FROM ice_rest.${case_db}.policy_mv;

-- query 13
-- @explain_not_contains=rewritten with mv: policy_mv
SELECT SUM(amount) AS total FROM ice_rest.${case_db}.policy_source WHERE amount > 0;

-- query 14
-- @skip_result_check=true
INSERT INTO ice_rest.${case_db}.policy_source VALUES BIGINT '7';

-- query 15
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW ice_rest.${case_db}.policy_mv;

-- query 16
-- @result_contains=MV_POLICY_INVALID_REFRESH_COMMITTED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_refresh_policy_rest.py" grace-refreshed '${iceberg_rest_uri}' '${case_db}' "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-refresh-policy/${uuid0}"

-- query 17
-- Restore valid grace while making the other policy invalid.
-- @result_contains=MV_POLICY_REST_COMMITTED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_refresh_policy_rest.py" bad-stale '${iceberg_rest_uri}' '${case_db}' "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-refresh-policy/${uuid0}"

-- query 18
-- @retry_count=1
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
-- @expect_error=invalid MV document contract: invalid trino.materialized-view.when-stale-behavior: "IGNORE"
SELECT amount FROM ice_rest.${case_db}.policy_mv;

-- query 19
-- @explain_not_contains=rewritten with mv: policy_mv
SELECT SUM(amount) AS total FROM ice_rest.${case_db}.policy_source WHERE amount > 0;

-- query 20
-- @skip_result_check=true
INSERT INTO ice_rest.${case_db}.policy_source VALUES BIGINT '8';

-- query 21
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW ice_rest.${case_db}.policy_mv;

-- query 22
-- @result_contains=MV_POLICY_INVALID_REFRESH_COMMITTED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_refresh_policy_rest.py" stale-refreshed '${iceberg_rest_uri}' '${case_db}' "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-refresh-policy/${uuid0}"

-- query 23
-- @result_contains=MV_POLICY_REST_COMMITTED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_refresh_policy_rest.py" restore '${iceberg_rest_uri}' '${case_db}' "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-refresh-policy/${uuid0}"

-- query 24
SELECT SUM(amount) AS total FROM ice_rest.${case_db}.policy_mv;

-- query 25
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ice_rest.${case_db}.policy_mv;
DROP TABLE IF EXISTS ice_rest.${case_db}.policy_source;
