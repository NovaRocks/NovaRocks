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

-- Each partition contains both groups. Unaggregated n varies within each group.
-- query 1
CREATE TABLE ${case_db}.having_input (
    p INTEGER, id INTEGER, dt VARCHAR, n INTEGER, s VARCHAR
) WITH (format_version = 3, partitioning = ARRAY['p']);

-- query 2
-- @expect_update_count=12
INSERT INTO ${case_db}.having_input VALUES
    (1,  1, 'a', 1, 'b'), (1,  2, 'b', 2, 'z'),
    (2,  3, 'a', 2, 'z'), (2,  4, 'b', 1, 'b'),
    (3,  5, 'a', 1, 'b'), (3,  6, 'b', 2, 'z'),
    (4,  7, 'a', 2, 'z'), (4,  8, 'b', 1, 'b'),
    (5,  9, 'a', 1, 'b'), (5, 10, 'b', 2, 'z'),
    (6, 11, 'a', 2, 'z'), (6, 12, 'b', 1, 'b');

-- query 3
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT dt, count(*) FROM ${case_db}.having_input GROUP BY dt HAVING n > 1;

-- query 4
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT count(*) FROM ${case_db}.having_input HAVING n > 1;

-- query 5
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT dt FROM ${case_db}.having_input GROUP BY dt HAVING n > 1 AND count(*) > 0;

-- query 6
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT dt FROM ${case_db}.having_input GROUP BY dt HAVING max(id) > n;

-- query 7
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT dt, count(*) FROM ${case_db}.having_input GROUP BY GROUPING SETS ((dt), (n)) HAVING s > '';

-- query 8
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT n FROM ${case_db}.having_input HAVING n > 1;

-- query 9
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT n FROM ${case_db}.having_input GROUP BY id;

-- query 10
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT n + 1 FROM ${case_db}.having_input GROUP BY id;

-- query 11
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT * FROM ${case_db}.having_input GROUP BY id;

-- query 12
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT n, count(*) FROM ${case_db}.having_input;

-- query 13
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT n FROM ${case_db}.having_input ORDER BY count(*);

-- query 14
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT DISTINCT n, min(id) FROM ${case_db}.having_input HAVING min(id) >= 1;

-- query 15
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT DISTINCT n FROM ${case_db}.having_input ORDER BY count(*);

-- query 16
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT DISTINCT dt FROM ${case_db}.having_input GROUP BY dt ORDER BY n;

-- query 17
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT (ROW(dt, n)).* FROM ${case_db}.having_input GROUP BY dt;

-- query 18
SELECT 1 AS one FROM ${case_db}.having_input HAVING TRUE;

-- query 19
SELECT 1 AS one FROM ${case_db}.having_input HAVING FALSE;

-- query 20
-- Even an empty input produces one global group.
SELECT 1 AS one FROM ${case_db}.having_input WHERE FALSE HAVING TRUE;

-- query 21
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT dt, count(*) AS cnt, sum(n) AS total FROM ${case_db}.having_input
GROUP BY dt HAVING count(*) > 3 ORDER BY dt;

-- query 22
SELECT upper(s) BETWEEN 'A' AND 'T' AS in_range, count(*) AS cnt
FROM ${case_db}.having_input GROUP BY upper(s) BETWEEN 'A' AND 'T' ORDER BY 1;

-- query 23
SELECT transform(ARRAY[n], x -> x + 1) AS shifted, count(*) AS cnt
FROM ${case_db}.having_input GROUP BY transform(ARRAY[n], x -> x + 1) ORDER BY 1;

-- query 24
SELECT upper(dt) AS name, count(*) AS cnt FROM ${case_db}.having_input
GROUP BY upper(dt) HAVING upper(dt) > '' ORDER BY 1;

-- query 25
SELECT dt || 'x' AS name, count(*) AS cnt FROM ${case_db}.having_input
GROUP BY dt HAVING dt || 'x' > '' ORDER BY 1;

-- query 26
SELECT r.a AS a, count(*) AS cnt
FROM (SELECT CAST(ROW(n) AS ROW(a INTEGER)) AS r FROM ${case_db}.having_input) t
GROUP BY r HAVING r.a > 1;

-- query 27
SELECT (ROW(dt, 1)).* AS (name, one) FROM ${case_db}.having_input GROUP BY dt ORDER BY 1;

-- query 28
SELECT grouping(dt) AS mask, count(*) AS cnt FROM ${case_db}.having_input
GROUP BY ROLLUP(dt) HAVING grouping(dt) = 1;

-- query 29
-- The condition is deterministic in outcome even though random() is volatile.
SELECT count(*) AS cnt FROM ${case_db}.having_input HAVING random() < 2;

-- query 30
SELECT dt, sum(count(*)) OVER () AS total FROM ${case_db}.having_input
GROUP BY dt HAVING count(*) > (SELECT 5) ORDER BY dt;

-- query 31
SELECT dt, count(*) AS cnt FROM ${case_db}.having_input
GROUP BY dt HAVING dt IN (SELECT 'b');

-- query 32
SELECT t.dt, count(*) AS cnt FROM ${case_db}.having_input t
GROUP BY t.dt HAVING EXISTS (SELECT 1 FROM (VALUES 'a') r(k) WHERE r.k = t.dt);

-- query 33
-- Only HAVING refers to the enclosing query.
SELECT id, (SELECT count(*) FROM (VALUES 1) r(k) HAVING count(*) < l.id) AS cnt
FROM (VALUES 1, 2) l(id) ORDER BY id;

-- query 34
SELECT id, (SELECT max(x) FROM (VALUES (1, 2), (3, 2)) u(x, y)
            GROUP BY u.y HAVING u.y > l.id) AS highest
FROM (VALUES 1, 2) l(id) ORDER BY id;

-- query 35
-- @skip_trino=Trino 484 rejects correlated WHERE and global HAVING. For id 2 the empty input yields count zero and passes HAVING.
SELECT id, (SELECT count(*) FROM (VALUES 1) r(k) WHERE r.k = l.id HAVING count(*) < l.id) AS cnt
FROM (VALUES 1, 2) l(id) ORDER BY id;

-- query 36
-- @skip_trino=Trino 484 rejects correlated WHERE and global HAVING. Only id 2 has a surviving group containing zero.
SELECT id, EXISTS (SELECT count(*) FROM (VALUES 1) r(k)
                   WHERE r.k = l.id HAVING count(*) < l.id) AS present
FROM (VALUES 1, 2) l(id) ORDER BY id;

-- query 37
-- @skip_trino=Trino 484 rejects correlated WHERE and global HAVING. The two sets are empty and {0}, respectively.
SELECT id, 0 IN (SELECT count(*) FROM (VALUES 1) r(k)
                 WHERE r.k = l.id HAVING count(*) < l.id) AS has_zero,
       0 NOT IN (SELECT count(*) FROM (VALUES 1) r(k)
                 WHERE r.k = l.id HAVING count(*) < l.id) AS lacks_zero
FROM (VALUES 1, 2) l(id) ORDER BY id;

-- query 38
-- @skip_trino=Trino 484 rejects correlated WHERE and global HAVING. The unmatched id 2 joins to a real zero count.
SELECT l.id, u.cnt FROM (VALUES 1, 2) l(id) CROSS JOIN LATERAL (
    SELECT count(*) AS cnt FROM (VALUES 1) r(k) WHERE r.k = l.id HAVING count(*) < l.id
) u ORDER BY l.id;
