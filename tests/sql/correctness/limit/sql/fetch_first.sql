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
-- 1. FETCH FIRST ... ONLY counts rows after ORDER BY and OFFSET of its own query.
-- 2. Omitted, literal and bound counts keep the range checks of FETCH FIRST.

-- query 1
-- Rows live in several files, so several workers read them.
-- @skip_result_check=true
CREATE TABLE ${case_db}.t_fetch (x INTEGER, k INTEGER) WITH (format_version = 3);
INSERT INTO ${case_db}.t_fetch VALUES (4, 1), (9, NULL);
INSERT INTO ${case_db}.t_fetch VALUES (1, 1), (7, 2);
INSERT INTO ${case_db}.t_fetch VALUES (3, 2), (2, 1);
INSERT INTO ${case_db}.t_fetch VALUES (8, 3), (NULL, 3);

-- query 2
SELECT x FROM ${case_db}.t_fetch ORDER BY x OFFSET 1 ROW FETCH NEXT 2 ROWS ONLY;

-- query 3
-- Without a count the clause takes one row.
SELECT x FROM ${case_db}.t_fetch ORDER BY x OFFSET 1 ROW FETCH FIRST ROW ONLY;

-- query 4
SELECT x FROM ${case_db}.t_fetch ORDER BY x FETCH NEXT ROWS ONLY;

-- query 5
SELECT x FROM ${case_db}.t_fetch ORDER BY x DESC NULLS FIRST FETCH FIRST 3 ROW ONLY;

-- query 6
-- The sort key is not an output.
SELECT x FROM ${case_db}.t_fetch ORDER BY k, x DESC OFFSET 2 ROWS FETCH FIRST 3 ROWS ONLY;

-- query 7
SELECT x FROM ${case_db}.t_fetch ORDER BY x OFFSET 8 ROWS FETCH FIRST 2 ROWS ONLY;

-- query 8
SELECT x FROM ${case_db}.t_fetch ORDER BY x OFFSET 6 ROWS FETCH FIRST 5 ROWS ONLY;

-- query 9
SELECT x FROM ${case_db}.t_fetch WHERE x > 100 ORDER BY x FETCH FIRST ROW ONLY;

-- query 10
-- The largest counts do not overflow into a short result.
SELECT x FROM ${case_db}.t_fetch ORDER BY x OFFSET 5 ROWS FETCH FIRST 9223372036854775807 ROWS ONLY;

-- query 11
SELECT count(*) AS n FROM (SELECT x FROM ${case_db}.t_fetch ORDER BY x OFFSET 9223372036854775807 ROWS FETCH FIRST 9223372036854775807 ROWS ONLY) AS s;

-- query 12
-- Without an order only the number of rows and their origin are fixed.
SELECT count(*) AS n, count(DISTINCT coalesce(x, 0)) AS d FROM (SELECT x FROM ${case_db}.t_fetch OFFSET 2 ROWS FETCH FIRST 5 ROWS ONLY) AS s;

-- query 13
SELECT count(*) AS n FROM (SELECT x FROM ${case_db}.t_fetch OFFSET 5 ROWS FETCH FIRST 5 ROWS ONLY) AS s;

-- query 14
-- Every query applies its own clause to its complete result.
(SELECT x FROM ${case_db}.t_fetch ORDER BY x FETCH FIRST 3 ROWS ONLY) ORDER BY x DESC FETCH FIRST 1 ROW ONLY;

-- query 15
SELECT x FROM ${case_db}.t_fetch UNION ALL SELECT k FROM ${case_db}.t_fetch ORDER BY x OFFSET 3 ROWS FETCH NEXT 4 ROWS ONLY;

-- query 16
SELECT k, sum(x) AS s FROM ${case_db}.t_fetch GROUP BY k ORDER BY s DESC FETCH FIRST 2 ROWS ONLY;

-- query 17
SELECT DISTINCT k FROM ${case_db}.t_fetch ORDER BY k OFFSET 1 ROW FETCH FIRST 2 ROWS ONLY;

-- query 18
SELECT o.x, (SELECT i.x FROM ${case_db}.t_fetch i ORDER BY i.x OFFSET 1 ROW FETCH FIRST ROW ONLY) AS second FROM ${case_db}.t_fetch o WHERE o.k = 3 ORDER BY o.x;

-- query 19
-- Trino returns no rows for LIMIT 0, but FETCH FIRST needs at least one.
SELECT x FROM ${case_db}.t_fetch ORDER BY x LIMIT 0;

-- query 20
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT x FROM ${case_db}.t_fetch ORDER BY x FETCH FIRST 0 ROWS ONLY;

-- query 21
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
SELECT x FROM ${case_db}.t_fetch FETCH FIRST 1 + 1 ROWS ONLY;

-- query 22
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT x FROM ${case_db}.t_fetch ORDER BY x FETCH FIRST 1 ROW WITH TIES;

-- query 23
EXECUTE IMMEDIATE 'SELECT ? AS tag, x FROM ${case_db}.t_fetch ORDER BY x OFFSET ? ROWS FETCH NEXT ? ROWS ONLY' USING 9, 1, 1 + 1;

-- query 24
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
EXECUTE IMMEDIATE 'SELECT x FROM ${case_db}.t_fetch FETCH FIRST ? ROWS ONLY' USING 0;

-- query 25
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
EXECUTE IMMEDIATE 'SELECT x FROM ${case_db}.t_fetch FETCH FIRST ? ROWS ONLY' USING -1;

-- query 26
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
EXECUTE IMMEDIATE 'SELECT x FROM ${case_db}.t_fetch FETCH FIRST ? ROWS ONLY' USING CAST(NULL AS BIGINT);

-- query 27
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
EXECUTE IMMEDIATE 'SELECT x FROM ${case_db}.t_fetch FETCH FIRST ? ROWS ONLY' USING DECIMAL '1.0';
