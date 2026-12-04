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

-- @tags=optimizer,cse
-- Test Objective:
-- Repeated projection-list scalar subexpressions are materialized once as an
-- internal CSE Project item while user-visible query output stays unchanged.
DROP TABLE IF EXISTS ${case_db}.cse_projection_t;
CREATE TABLE ${case_db}.cse_projection_t (a BIGINT, b BIGINT);
INSERT INTO ${case_db}.cse_projection_t VALUES ROW(3, 4), ROW(5, 6), ROW(7, NULL);

SELECT (a + b) AS x, (a + b) + a AS y
FROM ${case_db}.cse_projection_t
ORDER BY a;

-- @skip_result_check=true
-- @result_contains=__cse_
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT (CAST(a AS DOUBLE) + CAST(b AS DOUBLE)) AS x,
       (CAST(a AS DOUBLE) + CAST(b AS DOUBLE)) + CAST(a AS DOUBLE) AS y
FROM ${case_db}.cse_projection_t
ORDER BY a;

-- @explain_contains=__cse_0
-- @result_not_contains=__cse_
SELECT (CAST(a AS DOUBLE) + CAST(b AS DOUBLE)) AS x,
       (CAST(a AS DOUBLE) + CAST(b AS DOUBLE)) + CAST(a AS DOUBLE) AS y,
       typeof(CAST(a AS DOUBLE)) AS input_type
FROM ${case_db}.cse_projection_t
ORDER BY a;

SET SESSION novarocks_enable_common_subexpr_reuse = false;

-- @skip_result_check=true
-- @result_not_contains=__cse_
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT (CAST(a AS DOUBLE) + CAST(b AS DOUBLE)) AS x,
       (CAST(a AS DOUBLE) + CAST(b AS DOUBLE)) + CAST(a AS DOUBLE) AS y
FROM ${case_db}.cse_projection_t
ORDER BY a;

-- @explain_not_contains=__cse_
-- @result_not_contains=__cse_
SELECT (CAST(a AS DOUBLE) + CAST(b AS DOUBLE)) AS x,
       (CAST(a AS DOUBLE) + CAST(b AS DOUBLE)) + CAST(a AS DOUBLE) AS y,
       typeof(CAST(a AS DOUBLE)) AS input_type
FROM ${case_db}.cse_projection_t
ORDER BY a;

SET SESSION novarocks_enable_common_subexpr_reuse = true;

SET SESSION novarocks_disable_optimizer_rules = 'CommonSubexpressionReuse';

-- @skip_result_check=true
-- @result_not_contains=__cse_
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT (CAST(a AS DOUBLE) + CAST(b AS DOUBLE)) AS x,
       (CAST(a AS DOUBLE) + CAST(b AS DOUBLE)) + CAST(a AS DOUBLE) AS y
FROM ${case_db}.cse_projection_t
ORDER BY a;

SET SESSION novarocks_disable_optimizer_rules = '';

CREATE TABLE ${case_db}.cse_json_path_t (k BIGINT, doc VARCHAR, divisor BIGINT);
INSERT INTO ${case_db}.cse_json_path_t VALUES
    ROW(1, '{"a":10,"b":20}', 0),
    ROW(2, '{"b":30}', 2),
    ROW(3, '{', 0),
    ROW(4, NULL, 0),
    ROW(5, '{}', 0);

-- @skip_result_check=true
-- @result_contains=__cse_
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT JSON_VALUE(doc, 'lax $.a' RETURNING BIGINT NULL ON EMPTY NULL ON ERROR) AS a,
       JSON_VALUE(doc, 'lax $.a' RETURNING BIGINT NULL ON EMPTY NULL ON ERROR) + k AS shifted
FROM ${case_db}.cse_json_path_t ORDER BY k;

SELECT JSON_VALUE(doc, 'lax $.a' RETURNING BIGINT NULL ON EMPTY NULL ON ERROR) AS a,
       JSON_VALUE(doc, 'lax $.a' RETURNING BIGINT NULL ON EMPTY NULL ON ERROR) + k AS shifted
FROM ${case_db}.cse_json_path_t ORDER BY k;

SET SESSION novarocks_enable_common_subexpr_reuse = false;

-- @skip_result_check=true
-- @result_not_contains=__cse_
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT JSON_VALUE(doc, 'lax $.a' RETURNING BIGINT NULL ON EMPTY NULL ON ERROR) AS a,
       JSON_VALUE(doc, 'lax $.a' RETURNING BIGINT NULL ON EMPTY NULL ON ERROR) + k AS shifted
FROM ${case_db}.cse_json_path_t ORDER BY k;

SELECT JSON_VALUE(doc, 'lax $.a' RETURNING BIGINT NULL ON EMPTY NULL ON ERROR) AS a,
       JSON_VALUE(doc, 'lax $.a' RETURNING BIGINT NULL ON EMPTY NULL ON ERROR) + k AS shifted
FROM ${case_db}.cse_json_path_t ORDER BY k;

SET SESSION novarocks_enable_common_subexpr_reuse = true;

SELECT k,
       JSON_VALUE(doc, 'lax $.a' RETURNING BIGINT) AS a,
       JSON_VALUE(doc, 'lax $.b' RETURNING BIGINT) AS b,
       JSON_EXISTS(doc, 'lax $.a' TRUE ON ERROR) AS truth_on_error,
       JSON_EXISTS(doc, 'lax $.a' FALSE ON ERROR) AS false_on_error
FROM ${case_db}.cse_json_path_t ORDER BY k;

SELECT k, JSON_VALUE(doc, 'lax $.a' RETURNING BIGINT DEFAULT 10 / divisor ON EMPTY ERROR ON ERROR) AS a
FROM ${case_db}.cse_json_path_t
WHERE k <= 2 ORDER BY k;

-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT JSON_VALUE(doc, 'lax $.a' RETURNING BIGINT DEFAULT 10 / divisor ON EMPTY ERROR ON ERROR)
FROM ${case_db}.cse_json_path_t WHERE k = 5;

DROP TABLE ${case_db}.cse_json_path_t;
