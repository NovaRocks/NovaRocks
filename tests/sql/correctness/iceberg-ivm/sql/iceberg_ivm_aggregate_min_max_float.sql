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
-- DOUBLE extrema use complete SQL computation. Compare stored values to direct aggregation.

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
-- @skip_result_check=true
-- @expect_update_count=1
REFRESH MATERIALIZED VIEW float_mv_${uuid0};

-- query 4
-- COUNT(reading) includes NaN and excludes NULL.
SELECT m.region, m.mn, m.mx, m.c, d.non_null_count
FROM float_mv_${uuid0} m
JOIN (SELECT region, MIN(reading) AS mn, MAX(reading) AS mx,
             COUNT(*) AS c, COUNT(reading) AS non_null_count
      FROM ice_rest.ns_${uuid0}.measurements GROUP BY region) d
ON m.region = d.region AND m.mn = d.mn AND m.mx = d.mx AND m.c = d.c
ORDER BY m.region;

-- query 5
-- @skip_result_check=true
DELETE FROM ice_rest.ns_${uuid0}.measurements WHERE id = 1;

-- query 6
-- @skip_result_check=true
-- @expect_update_count=1
REFRESH MATERIALIZED VIEW float_mv_${uuid0};

-- query 7
SELECT m.region, m.mn, m.mx, m.c, d.non_null_count
FROM float_mv_${uuid0} m
JOIN (SELECT region, MIN(reading) AS mn, MAX(reading) AS mx,
             COUNT(*) AS c, COUNT(reading) AS non_null_count
      FROM ice_rest.ns_${uuid0}.measurements GROUP BY region) d
ON m.region = d.region AND m.mn = d.mn AND m.mx = d.mx AND m.c = d.c
ORDER BY m.region;

-- query 8
-- @skip_result_check=true
DELETE FROM ice_rest.ns_${uuid0}.measurements WHERE id = 3;

-- query 9
-- @skip_result_check=true
-- @expect_update_count=1
REFRESH MATERIALIZED VIEW float_mv_${uuid0};

-- query 10
SELECT m.region, m.mn, m.mx, m.c, d.non_null_count
FROM float_mv_${uuid0} m
JOIN (SELECT region, MIN(reading) AS mn, MAX(reading) AS mx,
             COUNT(*) AS c, COUNT(reading) AS non_null_count
      FROM ice_rest.ns_${uuid0}.measurements GROUP BY region) d
ON m.region = d.region AND m.mn = d.mn AND m.mx = d.mx AND m.c = d.c
ORDER BY m.region;

-- query 11
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ice_rest.ns_${uuid0}.float_mv_${uuid0};
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}.measurements;
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};
