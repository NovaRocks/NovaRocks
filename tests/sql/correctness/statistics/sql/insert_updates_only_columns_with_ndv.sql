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
-- An INSERT updates the distinct counts of columns that have a sketch. ANALYZE
-- measures the columns the table has now, so an added column needs no write first.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ndv_evolve_${uuid0};

-- query 2
-- @skip_result_check=true
CREATE TABLE ice_rest.ndv_evolve_${uuid0}.evolving_rows (a INTEGER, b INTEGER)
WITH (format_version = 3);

-- query 3
-- @skip_result_check=true
INSERT INTO ice_rest.ndv_evolve_${uuid0}.evolving_rows VALUES (10, 1), (1000, 2), (100000, 3);
ALTER TABLE ice_rest.ndv_evolve_${uuid0}.evolving_rows ADD COLUMN c INTEGER;
ALTER TABLE ice_rest.ndv_evolve_${uuid0}.evolving_rows ALTER COLUMN a SET DATA TYPE BIGINT;

-- query 4
-- @expect_trino_error=INVALID_ANALYZE_PROPERTY,USER_ERROR
ANALYZE ice_rest.ndv_evolve_${uuid0}.evolving_rows WITH (columns = ARRAY['missing']);

-- query 5
-- The current snapshot was written before c existed, and every value of c is NULL.
-- @skip_result_check=true
ANALYZE ice_rest.ndv_evolve_${uuid0}.evolving_rows WITH (columns = ARRAY['c']);

-- query 6
SHOW STATS FOR ice_rest.ndv_evolve_${uuid0}.evolving_rows;

-- query 7
-- @skip_result_check=true
INSERT INTO ice_rest.ndv_evolve_${uuid0}.evolving_rows VALUES (20, 4, 7), (2000, 5, 700);

-- query 8
-- c continues from a count of zero, and a from the sketch of its INTEGER values.
SHOW STATS FOR ice_rest.ndv_evolve_${uuid0}.evolving_rows;

-- query 9
-- Every existing row reads the default of the new column.
-- @skip_result_check=true
ALTER TABLE ice_rest.ndv_evolve_${uuid0}.evolving_rows ADD COLUMN d INTEGER DEFAULT 7;
ANALYZE ice_rest.ndv_evolve_${uuid0}.evolving_rows;

-- query 10
SHOW STATS FOR ice_rest.ndv_evolve_${uuid0}.evolving_rows;

-- query 11
-- The current snapshot has no column d. Its sketch is kept all the same.
-- @skip_result_check=true
ANALYZE ice_rest.ndv_evolve_${uuid0}.evolving_rows WITH (columns = ARRAY['a']);

-- query 12
-- @non_trino=Trino drops the count of a column added after the measured snapshot.
SHOW STATS FOR ice_rest.ndv_evolve_${uuid0}.evolving_rows;

-- query 13
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest.ndv_evolve_${uuid0}.evolving_rows;
DROP SCHEMA IF EXISTS ice_rest.ndv_evolve_${uuid0};
