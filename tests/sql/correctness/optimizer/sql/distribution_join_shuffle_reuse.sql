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

-- Small iceberg join feeding a grouped aggregate; plan-shape golden over iceberg
-- base tables. Shuffle-reuse at scale is covered by the benchmark suites.
DROP TABLE IF EXISTS ${case_db}.oq8_reuse_l;
DROP TABLE IF EXISTS ${case_db}.oq8_reuse_r;
CREATE TABLE ${case_db}.oq8_reuse_l (k INT, v INT);
CREATE TABLE ${case_db}.oq8_reuse_r (k INT, v INT);
INSERT INTO ${case_db}.oq8_reuse_l VALUES ROW(1, 10), ROW(2, 20), ROW(3, 30);
INSERT INTO ${case_db}.oq8_reuse_r VALUES ROW(1, 100), ROW(2, 200), ROW(3, 300);
ANALYZE ${case_db}.oq8_reuse_l;
ANALYZE ${case_db}.oq8_reuse_r;

SET SESSION novarocks_disable_optimizer_rules = 'JoinCommutativity';

-- @non_trino=The verbose plan includes NovaRocks fragment placement and driver domains.
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT l.k, SUM(r.v) AS total_v
FROM ${case_db}.oq8_reuse_l l
INNER JOIN ${case_db}.oq8_reuse_r r ON l.k = r.k
GROUP BY l.k
ORDER BY l.k;

SET SESSION novarocks_disable_optimizer_rules = '';

-- @skip_result_check=true
CREATE TABLE ${case_db}.mixed_l (k BIGINT, s VARCHAR, v BIGINT);

-- @skip_result_check=true
INSERT INTO ${case_db}.mixed_l VALUES ROW(1, '7', 7), ROW(2, '8', 8), ROW(3, '9', 9);

-- @skip_result_check=true
ANALYZE ${case_db}.mixed_l;

-- @skip_result_check=true
CREATE TABLE ${case_db}.mixed_r (k BIGINT, s VARCHAR, v BIGINT);

-- @skip_result_check=true
INSERT INTO ${case_db}.mixed_r VALUES ROW(1, '7', 7), ROW(2, '9', 9), ROW(4, '9', 9);

-- @skip_result_check=true
ANALYZE ${case_db}.mixed_r;

-- @explain_contains=HASH JOIN
SELECT l.k AS lk, r.k AS rk FROM ${case_db}.mixed_l l
INNER JOIN ${case_db}.mixed_r r ON l.k = r.k AND CAST(l.s AS BIGINT) = r.v
ORDER BY lk NULLS LAST, rk NULLS LAST;

-- @explain_contains=HASH JOIN
SELECT l.k AS lk, r.k AS rk FROM ${case_db}.mixed_l l
INNER JOIN ${case_db}.mixed_r r ON CAST(l.s AS BIGINT) = r.v AND l.k = r.k
ORDER BY lk NULLS LAST, rk NULLS LAST;

-- @explain_contains=HASH JOIN
SELECT l.k AS lk, r.k AS rk FROM ${case_db}.mixed_l l
INNER JOIN ${case_db}.mixed_r r ON l.k = r.k AND l.v = CAST(r.s AS BIGINT)
ORDER BY lk NULLS LAST, rk NULLS LAST;

-- @explain_contains=HASH JOIN
SELECT l.k AS lk, r.k AS rk FROM ${case_db}.mixed_l l
INNER JOIN ${case_db}.mixed_r r ON l.v = CAST(r.s AS BIGINT) AND l.k = r.k
ORDER BY lk NULLS LAST, rk NULLS LAST;

-- @explain_contains=HASH JOIN
SELECT l.k AS lk, r.k AS rk FROM ${case_db}.mixed_l l
LEFT JOIN ${case_db}.mixed_r r ON l.k = r.k AND CAST(l.s AS BIGINT) = r.v
ORDER BY lk NULLS LAST, rk NULLS LAST;

-- @explain_contains=HASH JOIN
SELECT l.k AS lk, r.k AS rk FROM ${case_db}.mixed_l l
LEFT JOIN ${case_db}.mixed_r r ON CAST(l.s AS BIGINT) = r.v AND l.k = r.k
ORDER BY lk NULLS LAST, rk NULLS LAST;

-- @explain_contains=HASH JOIN
SELECT l.k AS lk, r.k AS rk FROM ${case_db}.mixed_l l
LEFT JOIN ${case_db}.mixed_r r ON l.k = r.k AND l.v = CAST(r.s AS BIGINT)
ORDER BY lk NULLS LAST, rk NULLS LAST;

-- @explain_contains=HASH JOIN
SELECT l.k AS lk, r.k AS rk FROM ${case_db}.mixed_l l
LEFT JOIN ${case_db}.mixed_r r ON l.v = CAST(r.s AS BIGINT) AND l.k = r.k
ORDER BY lk NULLS LAST, rk NULLS LAST;

-- @explain_contains=HASH JOIN
SELECT l.k AS lk, r.k AS rk FROM ${case_db}.mixed_l l
FULL JOIN ${case_db}.mixed_r r ON l.k = r.k AND CAST(l.s AS BIGINT) = r.v
ORDER BY lk NULLS LAST, rk NULLS LAST;

-- @explain_contains=HASH JOIN
SELECT l.k AS lk, r.k AS rk FROM ${case_db}.mixed_l l
FULL JOIN ${case_db}.mixed_r r ON CAST(l.s AS BIGINT) = r.v AND l.k = r.k
ORDER BY lk NULLS LAST, rk NULLS LAST;

-- @explain_contains=HASH JOIN
SELECT l.k AS lk, r.k AS rk FROM ${case_db}.mixed_l l
FULL JOIN ${case_db}.mixed_r r ON l.k = r.k AND l.v = CAST(r.s AS BIGINT)
ORDER BY lk NULLS LAST, rk NULLS LAST;

-- @explain_contains=HASH JOIN
SELECT l.k AS lk, r.k AS rk FROM ${case_db}.mixed_l l
FULL JOIN ${case_db}.mixed_r r ON l.v = CAST(r.s AS BIGINT) AND l.k = r.k
ORDER BY lk NULLS LAST, rk NULLS LAST;
