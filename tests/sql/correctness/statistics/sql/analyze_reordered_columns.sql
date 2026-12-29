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

-- Manifest order is a, b, c while field IDs are 3, 1, 2. Each NDV identifies its input.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.nr_reordered_${uuid0};

-- query 2
-- @skip_trino=statistics_collect_on_write is a NovaRocks table property.
-- @skip_result_check=true
CREATE TABLE ice_rest.nr_reordered_${uuid0}.analyzed (b BIGINT, c BIGINT) WITH (statistics_collect_on_write = false);

-- query 3
-- @only_trino=true
-- @skip_result_check=true
SET SESSION ice_rest.collect_extended_statistics_on_write = false;
CREATE TABLE ice_rest.nr_reordered_${uuid0}.analyzed (b BIGINT, c BIGINT);

-- query 4
-- @skip_result_check=true
ALTER TABLE ice_rest.nr_reordered_${uuid0}.analyzed ADD COLUMN a BIGINT FIRST;

-- query 5
-- @skip_result_check=true
INSERT INTO ice_rest.nr_reordered_${uuid0}.analyzed
SELECT n % 3, n % 10, n FROM TABLE(sequence(1, 100)) AS numbers(n);

-- query 6
-- @skip_result_check=true
ANALYZE ice_rest.nr_reordered_${uuid0}.analyzed;

-- query 7
SHOW STATS FOR ice_rest.nr_reordered_${uuid0}.analyzed;

-- query 8
-- @skip_result_check=true
DROP TABLE ice_rest.nr_reordered_${uuid0}.analyzed;

-- query 9
-- @skip_trino=statistics_collect_on_write is a NovaRocks table property.
-- @skip_result_check=true
CREATE TABLE ice_rest.nr_reordered_${uuid0}.collected (b BIGINT, c BIGINT) WITH (statistics_collect_on_write = true);

-- query 10
-- @only_trino=true
-- @skip_result_check=true
SET SESSION ice_rest.collect_extended_statistics_on_write = true;
CREATE TABLE ice_rest.nr_reordered_${uuid0}.collected (b BIGINT, c BIGINT);

-- query 11
-- @skip_result_check=true
ALTER TABLE ice_rest.nr_reordered_${uuid0}.collected ADD COLUMN a BIGINT FIRST;

-- query 12
-- @skip_result_check=true
INSERT INTO ice_rest.nr_reordered_${uuid0}.collected
SELECT n % 3, n % 10, n FROM TABLE(sequence(1, 100)) AS numbers(n);

-- query 13
SHOW STATS FOR ice_rest.nr_reordered_${uuid0}.collected;

-- query 14
-- @skip_result_check=true
DROP TABLE ice_rest.nr_reordered_${uuid0}.collected;

-- query 15
-- @skip_result_check=true
DROP SCHEMA ice_rest.nr_reordered_${uuid0};
