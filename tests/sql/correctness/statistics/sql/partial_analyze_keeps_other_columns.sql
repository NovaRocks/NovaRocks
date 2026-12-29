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
-- ANALYZE of one column keeps the distinct counts of the others, and they stay
-- after the snapshots they were measured on expire.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ndv_partial_${uuid0};

-- query 2
-- @skip_trino=statistics_collect_on_write is a NovaRocks table property.
-- @skip_result_check=true
CREATE TABLE ice_rest.ndv_partial_${uuid0}.partial_rows (id BIGINT, k BIGINT)
WITH (format_version = 2, statistics_collect_on_write = true);

-- query 3
-- @only_trino=true
-- @skip_result_check=true
CREATE TABLE ice_rest.ndv_partial_${uuid0}.partial_rows (id BIGINT, k BIGINT)
WITH (format_version = 2);

-- query 4
-- @skip_result_check=true
INSERT INTO ice_rest.ndv_partial_${uuid0}.partial_rows
  SELECT n, n % 100 FROM TABLE(sequence(0, 999)) AS numbers(n);
ANALYZE ice_rest.ndv_partial_${uuid0}.partial_rows WITH (columns = ARRAY['k']);

-- query 5
SHOW STATS FOR ice_rest.ndv_partial_${uuid0}.partial_rows;

-- query 6
-- @skip_result_check=true
INSERT INTO ice_rest.ndv_partial_${uuid0}.partial_rows VALUES (1000, 100);

-- query 7
-- Trino 484 reports the same counts for these steps.
SHOW STATS FOR ice_rest.ndv_partial_${uuid0}.partial_rows;

-- query 8
-- The delete snapshot has no statistics file. This ANALYZE writes one that also
-- takes in the sketch of id from the snapshot before it.
-- @skip_result_check=true
DELETE FROM ice_rest.ndv_partial_${uuid0}.partial_rows WHERE id = 1;
ANALYZE ice_rest.ndv_partial_${uuid0}.partial_rows WITH (columns = ARRAY['k']);

-- query 9
-- The kept sketch of id still counts the deleted value.
SHOW STATS FOR ice_rest.ndv_partial_${uuid0}.partial_rows;

-- query 10
-- @skip_result_check=true
SET SESSION ice_rest.expire_snapshots_min_retention = '0s';
ALTER TABLE ice_rest.ndv_partial_${uuid0}.partial_rows EXECUTE expire_snapshots(retention_threshold => '0s', retain_last => 1);
RESET SESSION ice_rest.expire_snapshots_min_retention;

-- query 11
SELECT count(*) AS snapshots FROM ice_rest.ndv_partial_${uuid0}."partial_rows$snapshots";

-- query 12
-- The file of the remaining snapshot holds both columns.
SHOW STATS FOR ice_rest.ndv_partial_${uuid0}.partial_rows;

-- query 13
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest.ndv_partial_${uuid0}.partial_rows;
DROP SCHEMA IF EXISTS ice_rest.ndv_partial_${uuid0};
