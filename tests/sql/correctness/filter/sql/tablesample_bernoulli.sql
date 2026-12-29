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
-- 1. TABLESAMPLE BERNOULLI decides each row of its relation once and changes no other row.
-- 2. The percentage is a constant from 0 to 100, also as a statement parameter.
-- 3. Random results are checked only by what holds for every sample.

-- query 1
-- Equal rows and a NULL are stored in separate files.
-- @skip_result_check=true
CREATE TABLE ${case_db}.t_sample (id INTEGER, v INTEGER) WITH (format_version = 3);
INSERT INTO ${case_db}.t_sample VALUES (1, 7);
INSERT INTO ${case_db}.t_sample VALUES (2, 7);
INSERT INTO ${case_db}.t_sample VALUES (3, NULL);

-- query 2
SELECT count(*) AS n, count(v) AS present FROM ${case_db}.t_sample TABLESAMPLE BERNOULLI (100);

-- query 3
SELECT count(*) AS n, count(v) AS present FROM ${case_db}.t_sample TABLESAMPLE BERNOULLI (0);

-- query 4
SELECT s.id, s.v FROM ${case_db}.t_sample AS s TABLESAMPLE BERNOULLI (50 * 2) WHERE s.id > 1 ORDER BY s.id;

-- query 5
SELECT count(*) FROM (${case_db}.t_sample TABLESAMPLE BERNOULLI (100e0)) TABLESAMPLE BERNOULLI (DECIMAL '0.00');

-- query 6
SELECT a.id, b.id FROM (${case_db}.t_sample a JOIN ${case_db}.t_sample b ON a.v = b.v) TABLESAMPLE BERNOULLI (100) ORDER BY 1, 2;

-- query 7
SELECT count(*), sum(x) FROM TABLE(sequence(1, 5)) AS s(x) TABLESAMPLE BERNOULLI (100);

-- query 8
SELECT x FROM UNNEST(ARRAY[1, 2]) AS u(x) TABLESAMPLE BERNOULLI (100) ORDER BY x;

-- query 9
SELECT x FROM (VALUES 1, 2) t(x) TABLESAMPLE BERNOULLI (100) UNION ALL SELECT x FROM (VALUES 3) t(x) TABLESAMPLE BERNOULLI (0) ORDER BY 1;

-- query 10
SELECT o.y, (SELECT count(*) FROM (VALUES 1, 2) t(x) TABLESAMPLE BERNOULLI (100) WHERE x = o.y) FROM (VALUES 2, 3) o(y) ORDER BY 1;

-- query 11
EXECUTE IMMEDIATE 'SELECT count(*) FROM (VALUES 1, 2) t(x) TABLESAMPLE BERNOULLI (?)' USING 100;

-- query 12
EXECUTE IMMEDIATE 'SELECT count(*) FROM (VALUES 1, 2) t(x) TABLESAMPLE BERNOULLI (?)' USING 0;

-- query 13
-- Equal rows are chosen one by one. The bounds are more than fifteen standard deviations wide.
SELECT count(*) BETWEEN 1500 AND 2500 AS near_half FROM (SELECT 1 AS same FROM TABLE(sequence(1, 4000))) t TABLESAMPLE BERNOULLI (50);

-- query 14
-- A chosen left row keeps all of its matches.
SELECT count(*) AS partial FROM (
    SELECT s.x FROM (SELECT * FROM TABLE(sequence(1, 200)) q(x)) s TABLESAMPLE BERNOULLI (50)
    CROSS JOIN (VALUES 10, 20) r(y) GROUP BY s.x HAVING count(*) <> 2) t;

-- query 15
-- A sample of the join chooses its result rows, so some left row keeps one match.
SELECT count(*) > 0 AS partial FROM (
    SELECT s.x FROM (TABLE(sequence(1, 200)) s(x) CROSS JOIN (VALUES 10, 20) r(y)) TABLESAMPLE BERNOULLI (50)
    GROUP BY s.x HAVING count(*) = 1) t;

-- query 16
-- The sample is taken before the aggregation and the limit above it.
SELECT max(n) AS most, count(*) AS groups FROM (
    SELECT v, count(*) AS n FROM ${case_db}.t_sample TABLESAMPLE BERNOULLI (100) GROUP BY v LIMIT 5) t;

-- query 17
-- @expect_trino_error=EXPRESSION_NOT_CONSTANT,USER_ERROR
SELECT count(*) FROM ${case_db}.t_sample TABLESAMPLE BERNOULLI (v);

-- query 18
-- @expect_trino_error=EXPRESSION_NOT_CONSTANT,USER_ERROR
SELECT count(*) FROM ${case_db}.t_sample TABLESAMPLE BERNOULLI ((SELECT 100));

-- query 19
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
SELECT count(*) FROM ${case_db}.t_sample TABLESAMPLE BERNOULLI (CAST(NULL AS DOUBLE));

-- query 20
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT count(*) FROM ${case_db}.t_sample TABLESAMPLE BERNOULLI (-1);

-- query 21
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT count(*) FROM ${case_db}.t_sample TABLESAMPLE BERNOULLI (100.1);

-- query 22
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
EXECUTE IMMEDIATE 'SELECT count(*) FROM (VALUES 1, 2) t(x) TABLESAMPLE BERNOULLI (?)' USING 101;

-- query 23
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT count(*) FROM ${case_db}.t_sample TABLESAMPLE BERNOULLI (infinity());

-- query 24
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT count(*) FROM ${case_db}.t_sample TABLESAMPLE BERNOULLI ('100');

-- query 25
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT count(*) FROM ${case_db}.t_sample TABLESAMPLE BERNOULLI (1 / 0);

-- query 26
-- @expect_trino_error=INVALID_TABLE_FUNCTION_INVOCATION,USER_ERROR
SELECT * FROM TABLE(exclude_columns(input => TABLE(${case_db}.t_sample), columns => DESCRIPTOR(v))) AS e TABLESAMPLE BERNOULLI (100);

-- query 27
SELECT count(*) FROM (SELECT * FROM TABLE(exclude_columns(input => TABLE(${case_db}.t_sample), columns => DESCRIPTOR(v)))) e TABLESAMPLE BERNOULLI (100);

-- query 28
-- A sampled relation does not see the left side of its join.
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
SELECT count(*) FROM (VALUES ARRAY[1, 2]) t(a) CROSS JOIN UNNEST(a) TABLESAMPLE BERNOULLI (100);
