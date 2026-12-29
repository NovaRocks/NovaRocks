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
-- An INSERT updates the distinct counts of columns that have a sketch of their
-- current type. After adding or retyping a column, write once and then ANALYZE.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ndv_evolve_${uuid0};

-- query 2
-- @skip_trino=statistics_collect_on_write is a NovaRocks table property.
-- @skip_result_check=true
CREATE TABLE ice_rest.ndv_evolve_${uuid0}.evolving_rows (a INTEGER, b INTEGER) WITH (statistics_collect_on_write = true);

-- query 3
-- @only_trino=true
-- @skip_result_check=true
CREATE TABLE ice_rest.ndv_evolve_${uuid0}.evolving_rows (a INTEGER, b INTEGER);

-- query 4
-- @skip_result_check=true
INSERT INTO ice_rest.ndv_evolve_${uuid0}.evolving_rows VALUES (1, 10), (2, 20), (3, 30);
ALTER TABLE ice_rest.ndv_evolve_${uuid0}.evolving_rows ADD COLUMN c INTEGER;
ALTER TABLE ice_rest.ndv_evolve_${uuid0}.evolving_rows ALTER COLUMN a SET DATA TYPE BIGINT;

-- query 5
-- ANALYZE measures the current snapshot, which was written before c existed.
-- @expect_trino_error=GENERIC_USER_ERROR,USER_ERROR
ANALYZE ice_rest.ndv_evolve_${uuid0}.evolving_rows WITH (columns = ARRAY['c']);

-- query 6
-- @skip_result_check=true
ANALYZE ice_rest.ndv_evolve_${uuid0}.evolving_rows;

-- query 7
SHOW STATS FOR ice_rest.ndv_evolve_${uuid0}.evolving_rows;

-- query 8
-- @skip_result_check=true
INSERT INTO ice_rest.ndv_evolve_${uuid0}.evolving_rows VALUES (4, 40, 100), (5, 50, 200);

-- query 9
-- b is merged. a changed its type, so its sketch holds other bytes for the same
-- numbers and is left alone. c has no sketch to continue from.
SHOW STATS FOR ice_rest.ndv_evolve_${uuid0}.evolving_rows;

-- query 10
-- @skip_result_check=true
ANALYZE ice_rest.ndv_evolve_${uuid0}.evolving_rows;

-- query 11
-- The snapshot of that INSERT has the new types and columns.
SHOW STATS FOR ice_rest.ndv_evolve_${uuid0}.evolving_rows;

-- query 12
-- @skip_result_check=true
INSERT INTO ice_rest.ndv_evolve_${uuid0}.evolving_rows VALUES (6, 60, 300);

-- query 13
SHOW STATS FOR ice_rest.ndv_evolve_${uuid0}.evolving_rows;

-- query 14
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest.ndv_evolve_${uuid0}.evolving_rows;
DROP SCHEMA IF EXISTS ice_rest.ndv_evolve_${uuid0};
