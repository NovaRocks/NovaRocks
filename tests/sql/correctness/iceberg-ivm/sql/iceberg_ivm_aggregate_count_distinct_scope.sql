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
-- @tags=iceberg,ivm,aggregate,distinct,scope

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
USE ice_rest.ns_${uuid0};
SET SESSION novarocks_enable_materialized_view_rewrite = false;
SET SESSION enable_dynamic_filtering = false;
CREATE TABLE orders (rid BIGINT NOT NULL, region VARCHAR, amount BIGINT)
WITH (format_version = 3);
INSERT INTO orders
SELECT -id, 'cold', id
FROM TABLE(sequence(1, 4096)) AS retained(id);
INSERT INTO orders VALUES
  ROW(1, NULL, 5), ROW(2, NULL, 5), ROW(3, NULL, 7),
  ROW(4, 'east', 10), ROW(5, 'east', 11), ROW(6, 'west', 20);
CREATE MATERIALIZED VIEW exact_counts AS
SELECT region, count(DISTINCT amount) AS c FROM orders GROUP BY region;
REFRESH MATERIALIZED VIEW exact_counts;

-- query 2
-- @skip_result_check=true
-- The group row count changes while the distinct contribution set stays stable.
INSERT INTO orders VALUES ROW(7, 'east', NULL);
REFRESH MATERIALIZED VIEW exact_counts;

-- query 3
-- @imv_equivalence_check=exact_counts
SELECT region, c FROM exact_counts ORDER BY region NULLS FIRST;

-- query 4
-- @skip_result_check=true
-- The first retraction must still return the same exact distinct count.
DELETE FROM orders WHERE rid = 1;
REFRESH MATERIALIZED VIEW exact_counts;

-- query 5
-- @imv_equivalence_check=exact_counts
SELECT region, c FROM exact_counts ORDER BY region NULLS FIRST;

-- query 6
-- @skip_result_check=true
-- Remove the final copy of a contribution in the NULL group and the last west row.
DELETE FROM orders WHERE rid IN (2, 6);
REFRESH MATERIALIZED VIEW exact_counts;

-- query 7
-- @imv_equivalence_check=exact_counts
SELECT region, c FROM exact_counts ORDER BY region NULLS FIRST;

-- query 8
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS exact_counts;
DROP TABLE IF EXISTS orders;
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};
