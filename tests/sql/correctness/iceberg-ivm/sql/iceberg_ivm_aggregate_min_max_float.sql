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
-- @tags=mv,iceberg,ivm,aggregate,min_max,float,nan
-- DOUBLE extrema are supported by ordinary queries. Iceberg MV refresh
-- requires reproducible extrema representatives and rejects this overload.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.measurements (
  id BIGINT,
  region VARCHAR,
  reading DOUBLE
) WITH (format_version = 3);
USE ice_rest.ns_${uuid0};

-- query 2
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.measurements VALUES
  ROW(1, 'north', 10.5),
  ROW(2, 'north', 20.25),
  ROW(3, 'north', CAST('NaN' AS DOUBLE)),
  ROW(4, 'north', 30.0),
  ROW(5, 'north', 50.5),
  ROW(6, 'north', NULL);
CREATE MATERIALIZED VIEW float_mv_${uuid0} AS
SELECT region, MIN(reading) AS mn, MAX(reading) AS mx, COUNT(*) AS c
FROM ice_rest.ns_${uuid0}.measurements
GROUP BY region;

-- query 3
-- @expect_sql_code=query.execution.unsupported
-- @expect_sql_phase=Execution
-- @expect_error=Aggregate definition has no complete private state computation
REFRESH MATERIALIZED VIEW float_mv_${uuid0};

-- query 4
-- COUNT(reading) includes NaN and excludes NULL.
SELECT region, MIN(reading) AS mn, MAX(reading) AS mx, COUNT(*) AS c,
       COUNT(reading) AS non_null_count
FROM ice_rest.ns_${uuid0}.measurements
GROUP BY region
ORDER BY region;

-- query 5
-- @skip_result_check=true
DELETE FROM ice_rest.ns_${uuid0}.measurements WHERE id = 1;

-- query 6
-- @expect_sql_code=query.execution.unsupported
-- @expect_sql_phase=Execution
-- @expect_error=Aggregate definition has no complete private state computation
REFRESH MATERIALIZED VIEW float_mv_${uuid0};

-- query 7
SELECT region, MIN(reading) AS mn, MAX(reading) AS mx, COUNT(*) AS c,
       COUNT(reading) AS non_null_count
FROM ice_rest.ns_${uuid0}.measurements
GROUP BY region
ORDER BY region;

-- query 8
-- @skip_result_check=true
DELETE FROM ice_rest.ns_${uuid0}.measurements WHERE id = 3;

-- query 9
-- The same definition remains unsupported after the NaN row is deleted.
-- @expect_sql_code=query.execution.unsupported
-- @expect_sql_phase=Execution
-- @expect_error=Aggregate definition has no complete private state computation
REFRESH MATERIALIZED VIEW float_mv_${uuid0};

-- query 10
SELECT region, MIN(reading) AS mn, MAX(reading) AS mx, COUNT(*) AS c,
       COUNT(reading) AS non_null_count
FROM ice_rest.ns_${uuid0}.measurements
GROUP BY region
ORDER BY region;

-- query 11
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ice_rest.ns_${uuid0}.float_mv_${uuid0};
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}.measurements;
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};
