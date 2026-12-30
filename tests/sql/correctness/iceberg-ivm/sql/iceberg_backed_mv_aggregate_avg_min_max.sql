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
-- Test Objective:
-- 1. AVG over Int and Decimal inputs (output type follows analyzer).
-- 2. MIN/MAX over numeric, string, and timestamp inputs.
-- 3. NULL handling for AVG / MIN / MAX (whole group of NULLs).
-- 4. Refresh after INSERT and DELETE preserves checked SUM and the original AVG scale.
-- 5. DDL rejections: AVG(*) and MIN(*) arity, plus an unnamed MV output.
-- MV is Iceberg-target (PROPERTIES('storage_engine'='iceberg')).
-- This is the native FE/BE owner case for first refresh plus subsequent
-- aggregate-state persistence; Core's in-process test harness intentionally
-- does not emulate the runtime-filter deployment/session lifecycle.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.measurements (
  k INT,
  v BIGINT,
  d DECIMAL(20, 4),
  s VARCHAR,
  ts TIMESTAMP(6)
) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.measurements VALUES
  ROW(1, 10,   100.5000, 'apple',  TIMESTAMP '2024-01-01 00:00:00'),
  ROW(1, 20,   200.0000, 'banana', TIMESTAMP '2024-02-01 00:00:00'),
  ROW(1, NULL, NULL,     NULL,     NULL),
  ROW(2, 5,    50.2500,  'cherry', TIMESTAMP '2024-03-15 12:00:00');
USE ice_rest.ns_${uuid0};

-- query 2
-- @skip_result_check=true
CREATE MATERIALIZED VIEW measurements_mv AS SELECT
  k,
  COUNT(*)  AS c_all,
  SUM(v)    AS s_v,
  AVG(v)    AS a_v,
  AVG(d)    AS a_d,
  MIN(v)    AS mn_v,
  MAX(v)    AS mx_v,
  MIN(s)    AS mn_s,
  MAX(s)    AS mx_s,
  MIN(ts)   AS mn_ts,
  MAX(ts)   AS mx_ts
FROM measurements
GROUP BY k;

-- query 3
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW measurements_mv;

-- query 4
SELECT k, c_all, s_v, a_v, a_d, mn_v, mx_v, mn_s, mx_s, mn_ts, mx_ts
FROM measurements_mv
ORDER BY k;

-- query 5
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.measurements VALUES
  ROW(1, 30,   300.7500, 'date', TIMESTAMP '2024-06-01 09:00:00'),
  ROW(3, 7,    70.0000,  'fig',  TIMESTAMP '2024-07-01 18:30:00');

-- query 6
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW measurements_mv;

-- query 7
-- @imv_equivalence_check=measurements_mv
SELECT k, c_all, s_v, a_v, a_d, mn_v, mx_v, mn_s, mx_s, mn_ts, mx_ts
FROM measurements_mv
ORDER BY k;

-- query 8
-- @skip_result_check=true
DELETE FROM ice_rest.ns_${uuid0}.measurements WHERE v = 20;

-- query 9
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW measurements_mv;

-- query 10
-- @imv_equivalence_check=measurements_mv
SELECT k, c_all, s_v, a_v, a_d FROM measurements_mv ORDER BY k;

-- query 11
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
CREATE MATERIALIZED VIEW bad_avg_star AS SELECT k, AVG(*) AS invalid_avg FROM measurements GROUP BY k;

-- query 12
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
CREATE MATERIALIZED VIEW bad_avg_string AS SELECT k, AVG(s) FROM measurements GROUP BY k;

-- query 13
-- The resolved AVG overload still requires a name in the persisted output.
-- @expect_trino_error=MISSING_COLUMN_NAME,USER_ERROR
CREATE MATERIALIZED VIEW unnamed_avg AS SELECT k, AVG(v) FROM measurements GROUP BY k;

-- query 14
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
CREATE MATERIALIZED VIEW bad_min_star AS SELECT k, MIN(*) AS invalid_min FROM measurements GROUP BY k;

-- query 15
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS measurements_mv;
DROP MATERIALIZED VIEW IF EXISTS bad_avg_string;
DROP MATERIALIZED VIEW IF EXISTS unnamed_avg;
DROP TABLE ice_rest.ns_${uuid0}.measurements ;
DROP SCHEMA ice_rest.ns_${uuid0};
