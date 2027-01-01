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

-- query 1
-- @skip_result_check=true
-- @result_contains=execution_policy	phased	phased	varchar
SHOW SESSION;

-- query 2
CREATE TABLE ice_rest.${case_db}.facts AS
SELECT k, k % 4 AS d FROM UNNEST(sequence(1, 20)) AS t(k);

-- query 3
CREATE TABLE ice_rest.${case_db}.dims AS
SELECT * FROM (VALUES (BIGINT '1', 'one'), (2, 'two')) AS t(d, name);

-- query 4
SELECT name, count(*) AS n
FROM ice_rest.${case_db}.facts JOIN ice_rest.${case_db}.dims USING (d)
GROUP BY name ORDER BY name;

-- query 5
SET SESSION execution_policy = 'all-at-once';

-- query 6
SELECT name, count(*) AS n
FROM ice_rest.${case_db}.facts JOIN ice_rest.${case_db}.dims USING (d)
GROUP BY name ORDER BY name;

-- query 7
-- Any text can be set. The next query that runs under it is refused.
SET SESSION execution_policy = 'PHASED';

-- query 8
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
-- @expect_error=No execution policy PHASED
SELECT 1;

-- query 9
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
-- @expect_error=No execution policy PHASED
INSERT INTO ice_rest.${case_db}.dims VALUES (3, 'three');

-- query 10
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
-- @expect_error=No execution policy PHASED
EXPLAIN SELECT 1;

-- query 11
WITH SESSION execution_policy = 'phased'
SELECT count(*) AS n FROM ice_rest.${case_db}.dims;

-- query 12
CREATE TABLE ice_rest.${case_db}.unplanned (a BIGINT);

-- query 13
-- @expect_update_count=NULL
RESET SESSION execution_policy;

-- query 14
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
-- @expect_error=No execution policy nope
WITH SESSION execution_policy = 'nope' SELECT 1;

-- query 15
SELECT count(*) AS n FROM ice_rest.${case_db}.dims;
