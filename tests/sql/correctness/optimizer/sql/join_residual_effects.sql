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
-- Ordinary equality may evaluate both hash keys on input. Null-safe
-- comparison and one-sided casts must still use the original pair.
-- Disable dynamic filters for deterministic error checks.

CREATE TABLE ${case_db}.i1_join_left (k BIGINT, s VARCHAR) WITH (format_version = 3);

CREATE TABLE ${case_db}.i1_join_right (k BIGINT, v BIGINT) WITH (format_version = 3);

CREATE TABLE ${case_db}.i1_join_match_bad (k BIGINT, v BIGINT) WITH (format_version = 3);

CREATE TABLE ${case_db}.i1_join_double (d DOUBLE) WITH (format_version = 3);

INSERT INTO ${case_db}.i1_join_left VALUES ROW(1, 'bad'), ROW(2, '7'), ROW(NULL, 'bad');

INSERT INTO ${case_db}.i1_join_right VALUES ROW(2, 7), ROW(NULL, 0);

INSERT INTO ${case_db}.i1_join_match_bad VALUES ROW(1, 7);

INSERT INTO ${case_db}.i1_join_double VALUES ROW(2e0), ROW(NULL);

-- @skip_result_check=true
ANALYZE ${case_db}.i1_join_left;

-- @skip_result_check=true
ANALYZE ${case_db}.i1_join_right;

SET SESSION novarocks_disable_optimizer_rules = 'JoinCommutativity';

SET SESSION novarocks_global_runtime_filter_probe_min_selectivity = 0.0;


-- @skip_result_check=true
SET SESSION enable_dynamic_filtering = false;

-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT l.k, r.v FROM (SELECT k,s FROM ${case_db}.i1_join_left WHERE k IS NOT NULL) l
INNER JOIN ${case_db}.i1_join_right r ON l.k = r.k AND CAST(l.s AS BIGINT) = r.v ORDER BY l.k;

-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT l.k, r.v FROM (SELECT k,s FROM ${case_db}.i1_join_left WHERE k IS NOT NULL) l
INNER JOIN ${case_db}.i1_join_right r ON CAST(l.s AS BIGINT) = r.v AND l.k = r.k ORDER BY l.k;

-- @explain_contains=HASH JOIN
-- @explain_contains=other:
SELECT l.k, r.v FROM (SELECT k,s FROM ${case_db}.i1_join_left WHERE k IS NOT NULL) l
INNER JOIN ${case_db}.i1_join_right r ON l.k = r.k AND CAST(l.s AS BIGINT) IS NOT DISTINCT FROM r.v ORDER BY l.k;

-- @explain_contains=HASH JOIN
-- @explain_contains=other:
SELECT l.k, r.v FROM (SELECT k,s FROM ${case_db}.i1_join_left WHERE k IS NOT NULL) l
INNER JOIN ${case_db}.i1_join_right r ON CAST(l.s AS BIGINT) IS NOT DISTINCT FROM r.v AND l.k = r.k ORDER BY l.k;

-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT l.k, r.v FROM (SELECT k,s FROM ${case_db}.i1_join_left WHERE k IS NOT NULL) l
LEFT JOIN ${case_db}.i1_join_right r ON l.k = r.k AND CAST(l.s AS BIGINT) = r.v ORDER BY l.k;

-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT l.k, r.v FROM (SELECT k,s FROM ${case_db}.i1_join_left WHERE k IS NOT NULL) l
LEFT JOIN ${case_db}.i1_join_right r ON CAST(l.s AS BIGINT) = r.v AND l.k = r.k ORDER BY l.k;

-- @explain_contains=HASH JOIN
-- @explain_contains=other:
SELECT l.k, r.v FROM (SELECT k,s FROM ${case_db}.i1_join_left WHERE k IS NOT NULL) l
LEFT JOIN ${case_db}.i1_join_right r ON l.k = r.k AND CAST(l.s AS BIGINT) IS NOT DISTINCT FROM r.v ORDER BY l.k;

-- @explain_contains=HASH JOIN
-- @explain_contains=other:
SELECT l.k, r.v FROM (SELECT k,s FROM ${case_db}.i1_join_left WHERE k IS NOT NULL) l
LEFT JOIN ${case_db}.i1_join_right r ON CAST(l.s AS BIGINT) IS NOT DISTINCT FROM r.v AND l.k = r.k ORDER BY l.k;

-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT r.k FROM ${case_db}.i1_join_right r WHERE EXISTS (
    SELECT 1 FROM ${case_db}.i1_join_left l WHERE l.k = r.k AND CAST(l.s AS BIGINT) = r.v
) ORDER BY r.k;

-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT r.k FROM ${case_db}.i1_join_right r WHERE EXISTS (
    SELECT 1 FROM ${case_db}.i1_join_left l WHERE CAST(l.s AS BIGINT) = r.v AND l.k = r.k
) ORDER BY r.k;

-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT r.k FROM ${case_db}.i1_join_right r WHERE NOT EXISTS (
    SELECT 1 FROM ${case_db}.i1_join_left l WHERE l.k = r.k AND CAST(l.s AS BIGINT) = r.v
) ORDER BY r.k;

-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT r.k FROM ${case_db}.i1_join_right r WHERE NOT EXISTS (
    SELECT 1 FROM ${case_db}.i1_join_left l WHERE CAST(l.s AS BIGINT) = r.v AND l.k = r.k
) ORDER BY r.k;

-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT r.k FROM ${case_db}.i1_join_match_bad r WHERE EXISTS (
    SELECT 1 FROM ${case_db}.i1_join_left l WHERE l.k = r.k AND CAST(l.s AS BIGINT) = r.v
) ORDER BY r.k;

-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT r.k FROM ${case_db}.i1_join_match_bad r WHERE EXISTS (
    SELECT 1 FROM ${case_db}.i1_join_left l WHERE CAST(l.s AS BIGINT) = r.v AND l.k = r.k
) ORDER BY r.k;

-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT r.k FROM ${case_db}.i1_join_match_bad r WHERE NOT EXISTS (
    SELECT 1 FROM ${case_db}.i1_join_left l WHERE l.k = r.k AND CAST(l.s AS BIGINT) = r.v
) ORDER BY r.k;

-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT r.k FROM ${case_db}.i1_join_match_bad r WHERE NOT EXISTS (
    SELECT 1 FROM ${case_db}.i1_join_left l WHERE CAST(l.s AS BIGINT) = r.v AND l.k = r.k
) ORDER BY r.k;

-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT l.k FROM ${case_db}.i1_join_left l JOIN ${case_db}.i1_join_match_bad r ON l.k = r.k AND CAST(l.s AS BIGINT) = r.v;

-- @explain_contains=HASH JOIN
SELECT l.k, r.d FROM ${case_db}.i1_join_left l JOIN ${case_db}.i1_join_double r ON CAST(l.k AS DOUBLE) = r.d ORDER BY l.k;

-- @explain_contains=HASH JOIN
-- @explain_not_contains=RUNTIME FILTER GRAPH
SELECT l.k FROM (SELECT k,s FROM ${case_db}.i1_join_left WHERE k = 2) l
JOIN ${case_db}.i1_join_right r ON l.k = r.k AND CAST(l.s AS BIGINT) = r.v ORDER BY l.k;

-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT count(*) AS cnt FROM (
    SELECT k, s FROM ${case_db}.i1_join_left ORDER BY k NULLS LAST LIMIT 1
) l JOIN ${case_db}.i1_join_right r ON l.k = r.k AND CAST(l.s AS BIGINT) = r.v;

-- @explain_contains=TOP-N
-- @explain_not_contains=RUNTIME FILTER GRAPH
SELECT count(*) AS cnt FROM (
    SELECT k, s FROM ${case_db}.i1_join_left ORDER BY k NULLS LAST LIMIT 1
) l JOIN ${case_db}.i1_join_right r ON l.k = r.k;

-- @explain_contains=HASH JOIN
SELECT l.k FROM ${case_db}.i1_join_left l JOIN ${case_db}.i1_join_right r ON l.k = r.k WHERE CAST(l.s AS BIGINT) > 0 AND l.k <= 2;

-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT l.k FROM ${case_db}.i1_join_left l JOIN ${case_db}.i1_join_match_bad r ON l.k = r.k WHERE CAST(l.s AS BIGINT) > 0 AND l.k <= 2;

-- @explain_contains=HASH JOIN
SELECT l.k FROM ${case_db}.i1_join_left l JOIN ${case_db}.i1_join_right r ON l.k = r.k AND CAST(l.s AS BIGINT) > 0 AND l.k <= 2;

-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT l.k FROM ${case_db}.i1_join_left l JOIN ${case_db}.i1_join_match_bad r ON l.k = r.k AND CAST(l.s AS BIGINT) > 0 AND l.k <= 2;

-- @explain_contains=HASH JOIN
SELECT l.k FROM ${case_db}.i1_join_left l JOIN ${case_db}.i1_join_right r ON l.k = r.k WHERE l.k <= 2 AND CAST(l.s AS BIGINT) > 0;

-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT l.k FROM ${case_db}.i1_join_left l JOIN ${case_db}.i1_join_match_bad r ON l.k = r.k WHERE l.k <= 2 AND CAST(l.s AS BIGINT) > 0;

-- @explain_contains=HASH JOIN
SELECT l.k FROM ${case_db}.i1_join_left l JOIN ${case_db}.i1_join_right r ON l.k = r.k AND l.k <= 2 AND CAST(l.s AS BIGINT) > 0;

-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT l.k FROM ${case_db}.i1_join_left l JOIN ${case_db}.i1_join_match_bad r ON l.k = r.k AND l.k <= 2 AND CAST(l.s AS BIGINT) > 0;

SELECT count(*) AS cnt FROM ${case_db}.i1_join_left l
JOIN (SELECT k,v FROM ${case_db}.i1_join_right WHERE k < 0) r ON l.k = r.k AND CAST(l.s AS BIGINT) = r.v;

SELECT count(*) AS cnt FROM (SELECT k,s FROM ${case_db}.i1_join_left WHERE k IS NULL) l
JOIN (SELECT k,v FROM ${case_db}.i1_join_right WHERE k = 2) r ON CAST(l.s AS BIGINT) = r.v AND l.k = r.k;

-- A side that turns out empty at run time may end the join before the CAST reads
-- the bad row, so executing this reports the error only sometimes.
-- @skip_result_check=true
-- @result_contains=HASH JOIN
-- @result_contains=CAST(l.s AS Int64) AS __join_key_
-- @result_contains=predicate: random() < 0
EXPLAIN SELECT l.k FROM ${case_db}.i1_join_left l
JOIN (SELECT k,v FROM ${case_db}.i1_join_right WHERE random() < 0) r ON CAST(l.s AS BIGINT) = r.v AND l.k = r.k;

-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT l.k FROM (SELECT k FROM ${case_db}.i1_join_left WHERE CAST(s AS BIGINT) > 0) l
JOIN ${case_db}.i1_join_right r ON l.k = r.k;

-- @skip_result_check=true
SET SESSION novarocks_disable_optimizer_rules = 'JoinCommutativity,JoinToHashJoin';

-- @non_trino=SQL does not fix the order in which predicates are evaluated.
-- @explain_contains=NEST LOOP JOIN
-- @explain_not_contains=HASH JOIN
SELECT l.k FROM ${case_db}.i1_join_left l JOIN ${case_db}.i1_join_right r ON l.k = r.k AND CAST(l.s AS BIGINT) = r.v ORDER BY l.k;

-- @skip_result_check=true
SET SESSION novarocks_disable_optimizer_rules = 'JoinCommutativity';

-- @skip_result_check=true
SET SESSION enable_dynamic_filtering = true;

-- @explain_contains=TOP-N
-- @explain_contains=HASH JOIN
SELECT count(*) AS cnt FROM (
    SELECT k, s FROM ${case_db}.i1_join_left ORDER BY k NULLS LAST LIMIT 1
) l JOIN ${case_db}.i1_join_right r ON l.k = r.k;

-- @skip_result_check=true
-- @result_contains=HASH JOIN
-- @result_contains=consumer binding
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT l.k FROM (SELECT k FROM ${case_db}.i1_join_left WHERE CAST(s AS BIGINT) > 0) l
JOIN ${case_db}.i1_join_right r ON l.k = r.k;

-- @skip_result_check=true
-- @result_contains=HASH JOIN
-- @result_contains=consumer binding
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT l.k FROM ${case_db}.i1_join_left l JOIN ${case_db}.i1_join_right r ON CAST(l.s AS BIGINT) = r.v AND l.k = r.k;

-- @skip_result_check=true
SET SESSION novarocks_disable_optimizer_rules = '';

WITH t(x,y) AS (VALUES ('a','1'), ('b','x'), (NULL,'y')),
     u(x,y) AS (VALUES ('a','1'), ('c','x'), (NULL,'y'))
SELECT t.x AS tx, t.y AS ty, u.x AS ux, u.y AS uy
FROM t JOIN u ON t.x = u.x WHERE CAST(t.y AS int) = 1;

-- Keep both inputs runtime-dependent without a row-valued VALUES expression.
WITH a(k,v) AS (SELECT 1, CAST('10' AS varchar) WHERE random() >= 0),
     b(k,v) AS (SELECT 1, CAST('foo' AS varchar) WHERE random() >= 0),
     t AS (SELECT k, CAST(v AS BIGINT) v1, v FROM a)
SELECT t.k AS tk, b.k AS bk FROM t JOIN b ON t.k = b.k AND t.v1 = 10 AND t.v = b.v;

SELECT l.k FROM ${case_db}.i1_join_left l WHERE l.k NOT IN (
    SELECT r.k FROM ${case_db}.i1_join_right r
) ORDER BY l.k NULLS LAST;

SELECT l.k FROM ${case_db}.i1_join_left l WHERE l.k NOT IN (
    SELECT r.k FROM ${case_db}.i1_join_right r WHERE r.k < 0
) ORDER BY l.k NULLS LAST;

SELECT l.k FROM ${case_db}.i1_join_left l WHERE l.k NOT IN (
    SELECT r.k FROM ${case_db}.i1_join_right r WHERE l.k = r.k
) ORDER BY l.k NULLS LAST;

SELECT l.k FROM ${case_db}.i1_join_left l WHERE l.k NOT IN (
    SELECT r.k FROM ${case_db}.i1_join_right r WHERE l.k IS NOT DISTINCT FROM r.k
) ORDER BY l.k NULLS LAST;
