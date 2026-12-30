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
-- 1. GROUP BY AUTO uses every output without an aggregate call as a key.
-- 2. Outputs, HAVING and ORDER BY are checked against those keys.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.t_auto (region VARCHAR, item VARCHAR, units INTEGER) WITH (format_version = 3);

-- query 2
-- @skip_result_check=true
INSERT INTO ${case_db}.t_auto VALUES
    ('A', 'x', 2), ('A', 'x', 3), ('A', 'y', 5),
    ('B', 'x', 7), (NULL, 'x', 11), (NULL, 'x', 13);

-- query 3
SELECT region, item, sum(units) AS units, count(*) AS n FROM ${case_db}.t_auto
GROUP BY AUTO ORDER BY region NULLS LAST, item;

-- query 4
SELECT t.*, count(*) AS n FROM ${case_db}.t_auto t WHERE region = 'A' GROUP BY AUTO ORDER BY units;

-- query 5
SELECT count(*) AS n FROM ${case_db}.t_auto WHERE units < 0 GROUP BY AUTO;

-- query 6
SELECT 7 AS seven, count(*) AS n FROM ${case_db}.t_auto WHERE units < 0 GROUP BY AUTO;

-- query 7
SELECT region FROM ${case_db}.t_auto GROUP BY AUTO ORDER BY region NULLS LAST;

-- query 8
SELECT abs(a) AS k, sum(b) AS s FROM (VALUES (-1, 10), (1, 20)) AS t(a, b) GROUP BY AUTO;

-- query 9
SELECT sum(b) AS s FROM (VALUES (-1, 10), (1, 20)) AS t(a, b) GROUP BY ALL AUTO;

-- query 10
SELECT a, a + sum(b) AS s FROM (VALUES (-1, 10), (1, 20)) AS t(a, b) GROUP BY DISTINCT AUTO ORDER BY 1;

-- query 11
SELECT b AS a, count(*) AS n FROM (VALUES (1, 5), (2, 5)) AS t(a, b) GROUP BY AUTO;

-- query 12
SELECT a AS x, a AS y, 7 AS seven, count(*) AS n FROM (VALUES 1, 1, 2) AS t(a) GROUP BY AUTO ORDER BY 1;

-- query 13
SELECT l.a, r.a, count(*) AS n FROM (VALUES 1, 2) l(a) CROSS JOIN (VALUES 1, 1) r(a) GROUP BY AUTO ORDER BY 1;

-- query 14
SELECT a, rank() OVER (ORDER BY sum(b) DESC) AS r
FROM (VALUES (1, 10), (1, 20), (2, 40)) AS t(a, b) GROUP BY AUTO ORDER BY r;

-- query 15
SELECT abs(a) AS k, sum(b) AS s FROM (VALUES (-1, 10), (1, 20)) AS t(a, b) GROUP BY AUTO HAVING abs(a) = 1 ORDER BY k + 1, abs(a);

-- query 16
SELECT o.a, (SELECT sum(b) FROM (VALUES (10, 1), (10, 2), (20, 5)) i(k, b) WHERE i.k = o.a GROUP BY AUTO) AS s FROM (VALUES 10, 20) o(a) ORDER BY 1;

-- query 17
SELECT o.a FROM (VALUES 10, 20) o(a)
WHERE o.a IN (SELECT b FROM (VALUES 10, 10, 20) i(b) GROUP BY AUTO HAVING count(*) > 1);

-- query 18
-- Two calls of a volatile function are two keys and keep their own values.
SELECT count(*) AS same FROM (
    SELECT random(1000000000) AS r, random(1000000000) AS s, count(*) AS n
    FROM UNNEST(sequence(1, 3)) t(x) GROUP BY AUTO
) AS g WHERE r = s;

-- query 19
SELECT a, count(*) AS n FROM (VALUES 1, 1) t(a) GROUP BY AUTO HAVING max(a) = (SELECT 1);

-- query 20
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT a + sum(b) FROM (VALUES (-1, 10), (1, 20)) AS t(a, b) GROUP BY AUTO;

-- query 21
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT abs(a), sum(b) FROM (VALUES (-1, 10), (1, 20)) AS t(a, b) GROUP BY AUTO HAVING a = 1;

-- query 22
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT abs(a), sum(b) FROM (VALUES (-1, 10), (1, 20)) AS t(a, b) GROUP BY AUTO HAVING a IN (SELECT 1);

-- query 23
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT abs(a), sum(b) FROM (VALUES (-1, 10), (1, 20)) AS t(a, b) GROUP BY AUTO ORDER BY a;

-- query 24
-- @expect_trino_error=EXPRESSION_NOT_SCALAR,USER_ERROR
SELECT b, row_number() OVER (ORDER BY a) FROM (VALUES (-1, 10), (1, 20)) AS t(a, b) GROUP BY AUTO;

-- query 25
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
-- NovaRocks does not accept a subquery as a grouping key.
SELECT a, (SELECT 1), sum(b) FROM (VALUES (-1, 10), (1, 20)) AS t(a, b) GROUP BY AUTO;

-- query 26
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
-- NovaRocks does not combine AUTO with other grouping elements.
SELECT a, sum(b) FROM (VALUES (-1, 10), (1, 20)) AS t(a, b) GROUP BY a, AUTO;

-- query 27
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT t.r.*, count(*) FROM (VALUES ROW(ROW(1,2)),ROW(ROW(1,2))) t(r) GROUP BY AUTO;
