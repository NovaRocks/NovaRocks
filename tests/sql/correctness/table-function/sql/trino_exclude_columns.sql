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

-- query 1
SELECT *
FROM TABLE(system.builtin.exclude_columns(
    columns => DESCRIPTOR(note),
    input => TABLE(SELECT 1 AS id, 'secret' AS note, 'ok' AS status)));

-- query 2
SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1,2,3,4,5) t(a,b,c,A,b), DESCRIPTOR(a,b,a)));

-- query 3
SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1 AS "É", 2 AS "Keep", 3), DESCRIPTOR("é")));

-- query 4
SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1 AS a, 2 AS b, 3 AS b), DESCRIPTOR(a)));

-- query 5
SELECT x,y FROM TABLE(exclude_columns(TABLE(SELECT 1 AS a, 2 AS b, 3 AS b), DESCRIPTOR(a))) t(x,y);

-- query 6
-- @expect_trino_error=AMBIGUOUS_NAME,USER_ERROR
SELECT b FROM TABLE(exclude_columns(TABLE(SELECT 1 AS a, 2 AS b, 3 AS b), DESCRIPTOR(a)));

-- query 7
-- @expect_trino_error=DUPLICATE_COLUMN_NAME,USER_ERROR
SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1 AS a, 2 AS b, 3 AS b), DESCRIPTOR(a))) t;

-- query 8
SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1 AS a, 2 AS b WHERE false), DESCRIPTOR(b)));

-- query 9
SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 9 a, CAST(ROW('ok', 4) AS ROW(tag VARCHAR(3), n INTEGER)) r), DESCRIPTOR(a)));

-- query 10
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1 a), DESCRIPTOR(a)));

-- query 11
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1 a), CAST(NULL AS DESCRIPTOR)));

-- query 12
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1 a), DESCRIPTOR()));

-- query 13
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1 a), DESCRIPTOR(a BIGINT)));

-- query 14
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1 a), DESCRIPTOR(b)));

-- query 15
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1 a), columns => DESCRIPTOR(a)));

-- query 16
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1 a), DESCRIPTOR(a nosuchtype)));

-- query 17
-- @expect_trino_error=INVALID_COPARTITIONING,USER_ERROR
SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1 a, 2 b) t, DESCRIPTOR(a) COPARTITION(t,t)));

-- query 18
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1 a) ORDER BY a, DESCRIPTOR(a)));

-- query 19
-- @expect_trino_error=MISSING_ARGUMENT,USER_ERROR
SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1 a)));

-- query 20
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1,2 a), DESCRIPTOR(_col0)));

-- query 21
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT * FROM TABLE(system.runtime.exclude_columns(TABLE(SELECT 1 a, 2 b), DESCRIPTOR(a)));

-- query 22
-- @skip_result_check=true
-- @result_contains=exclude_columns	unknown	unknown, unknown	table	false
SHOW FUNCTIONS LIKE 'exclude_columns';

-- query 23
-- @skip_result_check=true
-- @result_contains=exclude_columns	unknown	unknown, unknown	table	false
SHOW FUNCTIONS FROM system.builtin LIKE 'exclude_columns';

-- query 24
-- @skip_result_check=true
-- @result_not_contains=exclude_columns
SHOW FUNCTIONS FROM system.runtime LIKE 'exclude_columns';

-- query 25
-- @skip_result_check=true
CREATE TABLE ${case_db}.exclusion_source (a INTEGER, b INTEGER)
WITH (format_version = 3, partitioning = ARRAY['a']);
INSERT INTO ${case_db}.exclusion_source
SELECT p, p % 3 FROM (VALUES 1,2,3,4,5,6) t(p)
CROSS JOIN TABLE(sequence(1,2050)) samples(i);

-- query 26
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT b, count(*) AS n
FROM TABLE(exclude_columns(TABLE(${case_db}.exclusion_source), DESCRIPTOR(a)))
GROUP BY b ORDER BY b;

-- query 27
SELECT b, count(*) AS n FROM ${case_db}.exclusion_source GROUP BY b ORDER BY b;

-- query 28
WITH exclusion_source AS (SELECT a, b + 10 AS k FROM ${case_db}.exclusion_source)
SELECT x.id, count(*) AS n
FROM TABLE(exclude_columns(TABLE(exclusion_source) s(p, v), DESCRIPTOR(p))) x(id)
JOIN (VALUES 10,11,12) t(k) ON x.id = t.k
WHERE x.id > 10 GROUP BY x.id ORDER BY x.id LIMIT 1;

-- query 29
SELECT count(*) AS n
FROM TABLE(exclude_columns(TABLE(SELECT a,b FROM ${case_db}.exclusion_source WHERE a < 0), DESCRIPTOR(a)));

-- query 30
-- @skip_result_check=true
DROP TABLE ${case_db}.exclusion_source;

-- query 31
SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1 a, 2 b, 3 b), DESCRIPTOR(a))) t("Mx",y);

-- query 32
-- @expect_trino_error=DUPLICATE_RANGE_VARIABLE,USER_ERROR
SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1 a, 2 b) t, DESCRIPTOR(a))) t;

-- query 33
-- @expect_trino_error=DUPLICATE_RANGE_VARIABLE,USER_ERROR
WITH src AS (SELECT 1 a, 2 b)
SELECT * FROM TABLE(exclude_columns(TABLE(src), DESCRIPTOR(a))) SRC;

-- query 34
WITH src AS (SELECT 1 a, 2 b)
SELECT * FROM TABLE(exclude_columns(TABLE(src) t, DESCRIPTOR(a))) src;

-- query 35
-- @expect_trino_error=AMBIGUOUS_NAME,USER_ERROR
WITH q AS (SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1 a, 2 b, 3 b), DESCRIPTOR(a))))
SELECT q.b FROM q;

-- query 36
WITH q AS (SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1 a, 2 b, 3 b), DESCRIPTOR(a))))
SELECT q.* FROM q;

-- query 37
WITH q AS (SELECT * FROM TABLE(exclude_columns(TABLE(SELECT 1 a, 2 b, 3 b), DESCRIPTOR(a))))
SELECT x,y FROM q AS z(x,y);
