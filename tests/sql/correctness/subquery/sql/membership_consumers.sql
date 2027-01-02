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
SELECT x, x IN (
    SELECT y FROM (VALUES 1, 1, 2) u(y) ORDER BY y LIMIT 2
) AS hit
FROM (VALUES 1, 2) t(x)
ORDER BY x;

-- query 2
SELECT x, x IN (
    SELECT y FROM (VALUES 1, 1, 2) u(y) ORDER BY y OFFSET 2 ROWS
) AS hit
FROM (VALUES 1, 2) t(x)
ORDER BY x;

-- query 3
WITH orders(id, k, x) AS (VALUES (1,1,10), (1,1,10), (2,2,10), (3,3,10)),
     history(k, v) AS (VALUES (1,5), (1,5), (2,CAST(NULL AS INTEGER)))
SELECT id,
       EXISTS (SELECT 1 FROM history h WHERE h.k = o.k) AS any_row,
       x IN (SELECT v FROM history h WHERE h.k = o.k) AS hit,
       x > ALL (SELECT v FROM history h WHERE h.k = o.k) AS above
FROM orders o
ORDER BY id;

-- query 4
WITH t(k, r) AS (VALUES (100, CAST(NULL AS INTEGER)), (200, 2))
SELECT t.k,
       ROW(t.k, t.r) = ROW(t.k, t.r) AS eq,
       ROW(t.k, t.r) IN (SELECT h.k, h.r FROM t h) AS independent_hit,
       ROW(t.k, t.r) IN (SELECT h.k, h.r FROM t h WHERE h.k = t.k) AS correlated_hit
FROM t
ORDER BY t.k;

-- query 5
WITH t(k,r) AS (VALUES (100, CAST(NULL AS INTEGER)), (200, 2))
SELECT count(*) FILTER (WHERE ROW(k,r) IN (SELECT k,r FROM t)) AS n
FROM t;

-- query 6
WITH SESSION rewrite_filtering_semi_join_to_inner_join=false WITH t(k,r) AS (VALUES (100, CAST(NULL AS INTEGER)), (200, 2))
SELECT count(*) FILTER (WHERE ROW(k,r) IN (SELECT k,r FROM t)) AS n
FROM t;

-- query 7
WITH t(k,r) AS (VALUES (100, CAST(NULL AS INTEGER)), (200, 2))
SELECT count(*) FILTER (WHERE ROW(k,r) IN (SELECT k,r FROM t)) AS n, count(*) AS total
FROM t;

-- query 8
SELECT n FROM (WITH t(k,r) AS (VALUES (100, CAST(NULL AS INTEGER)), (200, 2))
SELECT count(*) FILTER (WHERE ROW(k,r) IN (SELECT k,r FROM t)) AS n, count(*) AS total
FROM t) q;

-- query 9
SELECT k IN (VALUES 1) AS hit,
       count(*) AS total,
       count(*) FILTER (WHERE v IN (VALUES 10, NULL)) AS matched
FROM (VALUES (1,10), (1,20), (2,20), (3,30)) t(k,v)
GROUP BY 1
HAVING count(*) >= ALL (VALUES 1, 2)
ORDER BY (SELECT IF(hit, 0, 1));

-- query 10
SELECT ROW(ROW(1,2)) IN (SELECT ROW(1,2)), NULL IN (SELECT 1,2);

-- query 11
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT ROW(1,2) IN (SELECT ROW(1,2));

-- query 12
SELECT * FROM (VALUES 1,1) t(x) JOIN (VALUES 1) u(y) ON x=y AND EXISTS (SELECT 1 FROM (VALUES 1,1,1) s(z) WHERE z=t.x);

-- query 13
SELECT x FROM (VALUES 1,2) l(x) WHERE x NOT IN (SELECT k FROM (VALUES (1,1),(2,NULL)) r(ts,k) WHERE ts<x);

-- query 14
SELECT x FROM (VALUES 1,2) l(x) WHERE x NOT IN (SELECT k FROM (VALUES 1,1,1,NULL) r(k) WHERE k=x);

-- query 15
SELECT x IN (VALUES 1) AS hit, count(*) AS n
FROM (VALUES 1,1,2) l(x) GROUP BY x IN (VALUES 1) ORDER BY hit;

-- query 16
SELECT x IN (VALUES 1) AS hit, count(*) AS n
FROM (VALUES 1,1,2) l(x) GROUP BY AUTO ORDER BY hit;

-- query 17
SELECT x, x IN (SELECT y FROM (VALUES 1, 2) r(y) UNION SELECT 3) AS u,
       x IN (SELECT 1 INTERSECT SELECT 2) AS i,
       x IN (SELECT 1 EXCEPT SELECT 2) AS e,
       x IN (SELECT DISTINCT y FROM (VALUES 1, 1) r(y) UNION ALL SELECT NULL) AS d
FROM (VALUES 1, 2) l(x) ORDER BY x;

-- query 18
SELECT id, x NOT IN (SELECT y FROM (VALUES (1,nan())) r(k,y) WHERE k=l.id) AS correlated_hit,
       x NOT IN (VALUES nan()) AS independent_hit
FROM (VALUES (1,nan())) l(id,x);

-- query 19
SELECT id, ROW(id, v) NOT IN (SELECT k, y FROM (VALUES (1,CAST(NULL AS INTEGER))) r(k,y) WHERE k=l.id) AS correlated_hit,
       ROW(id, v) NOT IN (SELECT 1, CAST(NULL AS INTEGER)) AS independent_hit
FROM (VALUES (1,CAST(NULL AS INTEGER))) l(id,v);

-- query 20
SELECT x, CASE WHEN EXISTS (SELECT 1 FROM (VALUES 2) r(y) WHERE y=x) THEN 1
               WHEN (x IN (VALUES 1,NULL)) IS NULL THEN 2 ELSE 0 END AS flag
FROM (VALUES 1,2,3) l(x) ORDER BY x;

-- query 21
SELECT x, y FROM (VALUES 1,2) t(x) LEFT JOIN (VALUES 1,2) u(y)
ON x IN (VALUES 1) AND y IN (VALUES 2) ORDER BY x;

-- query 22
SELECT x, y FROM (VALUES 1,2) t(x) RIGHT JOIN (VALUES 1,2) u(y)
ON x IN (VALUES 1) AND y IN (VALUES 2) ORDER BY y;

-- query 23
SELECT x, y FROM (VALUES 1,2) t(x) FULL JOIN (VALUES 1,2) u(y)
ON x IN (VALUES 1) AND y IN (VALUES 2) ORDER BY x,y;

-- query 24
-- @skip_trino=Trino 484 reports an internal dependency error for this cross-side outer ON.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT x, y FROM (VALUES 1) t(x) LEFT JOIN (VALUES 1) u(y) ON x+y IN (VALUES 2);

-- query 25
SELECT row_number() OVER (ORDER BY x) IN (VALUES 1) AS hit FROM (VALUES 2,3) t(x) ORDER BY x;

-- query 26
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
SELECT x IN (VALUES 1) AS hit FROM (VALUES 1,2) t(x) GROUP BY hit;

-- query 27
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT (SELECT x) FROM (VALUES 1,2) t(x) GROUP BY ();

-- query 28
-- @expect_trino_error=EXPRESSION_NOT_IN_DISTINCT,USER_ERROR
SELECT DISTINCT x FROM (VALUES 1,2) t(x) ORDER BY x IN (VALUES 1);

-- query 29
SELECT x FROM (VALUES (1,nan()),(2,NULL)) t(x,y) WHERE y IN (VALUES nan(),NULL);

-- query 30
WITH SESSION rewrite_filtering_semi_join_to_inner_join=false SELECT x FROM (VALUES (1,nan()),(2,NULL)) t(x,y) WHERE y IN (VALUES nan(),NULL);

-- query 31
SELECT id,x IN (SELECT y FROM (VALUES CAST(nan() AS REAL)) r(y) WHERE k=id) AS c, x IN (VALUES CAST(nan() AS REAL)) AS u FROM (VALUES (1,1,cast(nan() as real))) t(id,k,x);

-- query 32
SELECT row(1,null) IN (SELECT 1, null) AS i, row(1,null) NOT IN (SELECT 1, null) AS n;

-- query 33
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT 2 IN (SELECT CAST('xx' AS INTEGER));

-- query 34
SELECT 2 IN (SELECT CAST('xx' AS INTEGER) WHERE FALSE);

-- query 35
SELECT id,x IN (SELECT y FROM (VALUES nan()) r(y) WHERE id=1 OR true) AS hit FROM (VALUES (2,nan())) t(id,x);

-- query 36
SELECT id FROM (VALUES (1,nan())) t(id,x) WHERE x IN (VALUES nan()) AND id IN (VALUES 1);

-- query 37
SELECT id FROM (VALUES (1,nan())) t(id,x) WHERE x IN (VALUES nan()) AND EXISTS (SELECT 1 WHERE id=1);

-- query 38
WITH SESSION rewrite_filtering_semi_join_to_inner_join=true WITH t(k,r) AS (VALUES (100, CAST(NULL AS INTEGER)), (200, 2))
SELECT count(*) FILTER (WHERE ROW(k,r) IN (SELECT k,r FROM t)) AS n,
       sum(k) FILTER (WHERE ROW(k,r) IN (SELECT k,r FROM t)) AS s FROM t;

-- query 39
WITH SESSION rewrite_filtering_semi_join_to_inner_join=true WITH t(k,r) AS (VALUES (100, CAST(NULL AS INTEGER)), (200, 2))
SELECT count(*) FILTER (WHERE ROW(k,r) IN (SELECT k,r FROM t)) AS n,
       sum(k) FILTER (WHERE k=100) AS s FROM t;

-- query 40
WITH SESSION rewrite_filtering_semi_join_to_inner_join=true WITH t(k,r) AS (VALUES (100, CAST(NULL AS INTEGER)), (200, 2))
SELECT k,count(*) FILTER (WHERE ROW(k,r) IN (SELECT k,r FROM t)) AS n
FROM t GROUP BY GROUPING SETS ((k),()) ORDER BY k;

-- query 41
-- @expect_trino_error=INVALID_COLUMN_REFERENCE,USER_ERROR
SELECT x, count(*) FROM (VALUES 1,2) t(x) GROUP BY x,ROLLUP(x IN (VALUES 1)) ORDER BY x;

-- query 42
-- @expect_trino_error=INVALID_COLUMN_REFERENCE,USER_ERROR
SELECT x FROM (VALUES 1,2) t(x) GROUP BY GROUPING SETS ((x IN (VALUES 1)));

-- query 43
SELECT x FROM (VALUES 2,1) t(x) ORDER BY x IN (VALUES 2) LIMIT 1;

-- query 44
-- Filtering consumes one membership result. The projected mark is still needed.
SELECT a.k, a.k IN (SELECT b.k FROM (VALUES 1, 1, NULL) b(k)) AS hit
FROM (VALUES 1, 2, 3) a(k) JOIN (VALUES 1, 1, 2) d(k) ON a.k = d.k
WHERE a.k IN (SELECT c.k FROM (VALUES 1, 1, NULL) c(k)) ORDER BY a.k;

-- query 45
-- The null in the list prevents a negative match, including the null extension.
SELECT a.k, d.k AS dk, d.k NOT IN (VALUES 1, NULL) AS absent
FROM (VALUES 1, 2, 3) a(k) LEFT JOIN (VALUES 1, 2) d(k) ON a.k = d.k
WHERE EXISTS (SELECT 1 FROM (VALUES 1, 2, 3) s(k) WHERE s.k = a.k) ORDER BY a.k;

-- query 46
SELECT count(*) AS n
FROM (VALUES 1, 2, 3) a(k) LEFT JOIN (VALUES 1, 2) d(k) ON a.k = d.k
WHERE d.k NOT IN (VALUES 1, NULL);
