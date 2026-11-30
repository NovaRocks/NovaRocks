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
-- @tags=mv,iceberg,ivm,join,aggregate,partitioned,target_state
-- Test Point: Iceberg-backed partitioned join aggregate MV correctly handles dim-side
-- group key moves by emitting retract+append signed delta rows that span both the
-- old and new MV partition.
-- Method: Create v3 row-lineage fact/dim tables, create PARTITION BY region join
-- aggregate MV. Initial refresh seeds 3 regions. A dim UPDATE moves one fact's
-- region from 'east' to 'north', which must (a) retract the 'east' group's
-- amount contribution and (b) append it to the 'north' group, with the MV
-- result matching the base query after refresh.
-- Scope: Iceberg target MV, two-base join aggregate, identity-partition pruning
-- spanning two partitions per dim move, group row-id apply.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.fact (
  id BIGINT NOT NULL,
  dim_id BIGINT,
  amount BIGINT
) WITH (format_version = 3);
CREATE TABLE ice_rest.ns_${uuid0}.dim (
  id BIGINT NOT NULL,
  region VARCHAR
) WITH (format_version = 3);
USE ice_rest.ns_${uuid0};

-- query 2
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.dim VALUES
  ROW(10, 'east'),
  ROW(20, 'west'),
  ROW(30, 'south');
INSERT INTO ice_rest.ns_${uuid0}.fact VALUES
  ROW(1, 10, 100),
  ROW(2, 10, 200),
  ROW(3, 20, 50),
  ROW(4, 30, 70);
CREATE MATERIALIZED VIEW pjagg_mv_${uuid0} WITH (partitioning = ARRAY['region']) AS SELECT d.region, COUNT(*) AS c, SUM(f.amount) AS s
FROM ice_rest.ns_${uuid0}.fact AS f
JOIN ice_rest.ns_${uuid0}.dim AS d ON f.dim_id = d.id
GROUP BY d.region;
REFRESH MATERIALIZED VIEW pjagg_mv_${uuid0};

-- query 3
SELECT region, c, s
FROM pjagg_mv_${uuid0}
ORDER BY region;

-- query 4
-- @skip_result_check=true
UPDATE ice_rest.ns_${uuid0}.dim SET region = 'north' WHERE id = 10;
REFRESH MATERIALIZED VIEW pjagg_mv_${uuid0};

-- query 5
SELECT region, c, s
FROM pjagg_mv_${uuid0}
ORDER BY region;

-- query 6
SELECT region, c, s
FROM pjagg_mv_${uuid0}
ORDER BY region;

SELECT d.region, COUNT(*) AS c, SUM(f.amount) AS s
FROM ice_rest.ns_${uuid0}.fact AS f
JOIN ice_rest.ns_${uuid0}.dim AS d ON f.dim_id = d.id
GROUP BY d.region
ORDER BY region;

-- query 7
-- @skip_result_check=true
UPDATE ice_rest.ns_${uuid0}.fact SET amount = 500 WHERE id = 3;
REFRESH MATERIALIZED VIEW pjagg_mv_${uuid0};

-- query 8
SELECT region, c, s
FROM pjagg_mv_${uuid0}
ORDER BY region;

-- query 9
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW pjagg_mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.fact;
DROP TABLE ice_rest.ns_${uuid0}.dim;
DROP SCHEMA ice_rest.ns_${uuid0};
