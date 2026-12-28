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
-- @order_sensitive=false
-- Test Objective: Validate aggregate MV admission and publication of the ordinary approx_distinct overloads.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.trc_l7_measurements (
  k INT,
  v BIGINT,
  d DECIMAL(20, 4),
  s VARCHAR,
  ts TIMESTAMP(6)
) WITH (format_version = 3);

-- query 2
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
CREATE MATERIALIZED VIEW ${case_db}.trc_l7_bad_avg_star AS SELECT k, AVG(*) AS invalid_avg FROM ${case_db}.trc_l7_measurements GROUP BY k;

-- query 3
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
CREATE MATERIALIZED VIEW ${case_db}.trc_l7_bad_avg_string AS SELECT k, AVG(s) FROM ${case_db}.trc_l7_measurements GROUP BY k;

-- query 4
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
CREATE MATERIALIZED VIEW ${case_db}.trc_l7_bad_min_star AS SELECT k, MIN(*) AS invalid_min FROM ${case_db}.trc_l7_measurements GROUP BY k;

-- query 5
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
CREATE MATERIALIZED VIEW ${case_db}.trc_l7_unknown_call AS
SELECT not_registered(s) AS v FROM ${case_db}.trc_l7_measurements;

-- query 6
-- @skip_result_check=true
INSERT INTO ${case_db}.trc_l7_measurements (k, v) VALUES ROW(1, 10);
CREATE MATERIALIZED VIEW ${case_db}.trc_l7_count_control AS
SELECT k, count(*) AS n FROM ${case_db}.trc_l7_measurements GROUP BY k;

-- query 7
-- @skip_result_check=true
CREATE MATERIALIZED VIEW ${case_db}.trc_l7_count_filtered AS
SELECT k, count(*) FILTER (WHERE v > 0) AS n
FROM ${case_db}.trc_l7_measurements GROUP BY k;

REFRESH MATERIALIZED VIEW ${case_db}.trc_l7_count_filtered;

-- query 8
-- @expect_trino_error=MISSING_COLUMN_NAME,USER_ERROR
CREATE MATERIALIZED VIEW ${case_db}.trc_l7_unnamed_avg AS
SELECT k, AVG(v) FROM ${case_db}.trc_l7_measurements GROUP BY k;

-- query 9
-- @skip_result_check=true
CREATE MATERIALIZED VIEW ${case_db}.trc_l7_approx_distinct AS
SELECT k, approx_distinct(v) AS n FROM ${case_db}.trc_l7_measurements GROUP BY k;

-- query 10
-- @expect_update_count=1
REFRESH MATERIALIZED VIEW ${case_db}.trc_l7_approx_distinct;

-- query 11
SELECT k, n FROM ${case_db}.trc_l7_approx_distinct;

-- query 12
-- @skip_result_check=true
CREATE MATERIALIZED VIEW ${case_db}.trc_l7_approx_distinct_explicit AS
SELECT k, approx_distinct(v, DOUBLE '0.023') AS n
FROM ${case_db}.trc_l7_measurements GROUP BY k;

-- query 13
-- @expect_update_count=1
REFRESH MATERIALIZED VIEW ${case_db}.trc_l7_approx_distinct_explicit;

-- query 14
SELECT k, n FROM ${case_db}.trc_l7_approx_distinct_explicit;

-- query 15
SELECT table_name
FROM ice_rest.information_schema.tables
WHERE table_schema = '${case_db}'
  AND table_name IN ('trc_l7_count_control', 'trc_l7_count_filtered', 'trc_l7_approx_distinct', 'trc_l7_approx_distinct_explicit');

-- query 16
-- The two HLL views have a publication. The COUNT control has only its definition.
SELECT name, last_refresh_rows
FROM system.runtime.materialized_view_states
WHERE catalog_name = 'ice_rest'
  AND schema_name = '${case_db}'
  AND name IN ('trc_l7_count_control', 'trc_l7_count_filtered', 'trc_l7_approx_distinct', 'trc_l7_approx_distinct_explicit');

-- query 17
-- @skip_result_check=true
INSERT INTO trc_l7_measurements (k, v) VALUES ROW(1, -2), ROW(1, 20);
REFRESH MATERIALIZED VIEW trc_l7_count_filtered;

-- query 18
SELECT k, n FROM trc_l7_count_filtered;

-- query 19
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ${case_db}.trc_l7_bad_avg_star;
DROP MATERIALIZED VIEW IF EXISTS ${case_db}.trc_l7_bad_avg_string;
DROP MATERIALIZED VIEW IF EXISTS ${case_db}.trc_l7_bad_min_star;
DROP MATERIALIZED VIEW IF EXISTS ${case_db}.trc_l7_unknown_call;
DROP MATERIALIZED VIEW IF EXISTS ${case_db}.trc_l7_count_filtered;
DROP MATERIALIZED VIEW IF EXISTS ${case_db}.trc_l7_count_control;
DROP MATERIALIZED VIEW IF EXISTS ${case_db}.trc_l7_unnamed_avg;
DROP MATERIALIZED VIEW IF EXISTS ${case_db}.trc_l7_approx_distinct;
DROP MATERIALIZED VIEW IF EXISTS ${case_db}.trc_l7_approx_distinct_explicit;
DROP TABLE IF EXISTS ${case_db}.trc_l7_measurements;
