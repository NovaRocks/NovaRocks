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

-- Migrated from dev/test/sql/test_grouping_sets/T/test_grouping_sets_v2
-- Test Objective:
-- 1. Validate GROUPING SETS, ROLLUP, CUBE with enable_rewrite_groupingsets_to_union_all=true.
-- 2. Validate grouping masks and the declared result widths.
-- 3. Cover NULL handling in grouping key columns.
-- 4. Combine grouping elements, count their sets, and give each empty set one row.
-- 5. Cover the widest masks, with and without input rows.
-- 6. Cover CTE + JOIN + multi_distinct_count / count(distinct) with grouping sets.

-- query 1
-- Setup: enable union-all rewrite; create and populate tables
-- @skip_result_check=true
USE ${case_db};
CREATE TABLE tbl_with_null1 (
    k1  date,
    k2  TIMESTAMP(6),
    k3  varchar(20),
    k4  varchar(20),
    k5  boolean,
    k6  tinyint,
    k7  smallint,
    k8  int,
    K9  bigint,
    K10 bigint,
    K11 REAL,
    K12 double,
    K13 decimal(27,9)
) WITH (format_version = 3);

-- query 2
-- @skip_result_check=true
USE ${case_db};
INSERT INTO tbl_with_null1 VALUES
 ROW(DATE '2020-10-22',TIMESTAMP '2020-10-23 12:12:12','k1','k4',FALSE,1,2,3,4,5,1.1,1.12,2.889)
,ROW(DATE '2020-10-23',TIMESTAMP '2020-10-23 12:12:12','k2','k4',FALSE,0,2,3,4,5,1.1,1.12,2.889)
,ROW(DATE '2020-10-24',TIMESTAMP '2020-10-23 12:12:12','k3','k4',FALSE,1,2,3,4,5,1.1,1.12,2.889)
,ROW(DATE '2020-10-25',TIMESTAMP '2020-10-23 12:12:12','k4','k4',FALSE,1,2,3,4,NULL,NULL,NULL,2.889)
,ROW(DATE '2020-10-26',NULL, NULL, NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL);

-- query 3
-- @skip_result_check=true
USE ${case_db};
CREATE TABLE tbl_with_null2 (
    k1  date,
    k2  TIMESTAMP(6),
    k3  varchar(20),
    k4  varchar(20),
    k5  boolean,
    k6  tinyint,
    k7  smallint,
    k8  int,
    K9  bigint,
    K10 bigint,
    K11 REAL,
    K12 double,
    K13 decimal(27,9)
) WITH (format_version = 3);

-- query 4
-- @skip_result_check=true
USE ${case_db};
INSERT INTO tbl_with_null2 VALUES
 ROW(DATE '2020-10-22',TIMESTAMP '2020-10-23 12:12:12','k1','k4',FALSE,1,2,3,4,5,1.1,1.12,2.889)
,ROW(DATE '2020-10-23',TIMESTAMP '2020-10-23 12:12:12','k2','k4',FALSE,0,2,3,4,5,1.1,1.12,2.889)
,ROW(DATE '2020-10-24',TIMESTAMP '2020-10-23 12:12:12','k3','k4',FALSE,1,2,3,4,5,1.1,1.12,2.889)
,ROW(DATE '2020-10-25',TIMESTAMP '2020-10-23 12:12:12','k4','k4',FALSE,1,2,3,4,NULL,NULL,NULL,2.889)
,ROW(DATE '2020-10-26',NULL, NULL, NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL);

-- query 5
-- GROUPING SETS: () and (k1)
-- @order_sensitive=true
USE ${case_db};
SELECT k1, sum(k8) AS v1
FROM tbl_with_null1 GROUP BY GROUPING SETS((), (k1)) ORDER BY k1, v1;

-- query 6
-- GROUPING SETS: () and (k1, k2)
-- @order_sensitive=true
USE ${case_db};
SELECT k1, k2, sum(k8) AS v1
FROM tbl_with_null1 GROUP BY GROUPING SETS((), (k1, k2)) ORDER BY k1, k2, v1;

-- query 7
-- ROLLUP(k1, k2)
-- @order_sensitive=true
USE ${case_db};
SELECT k1, k2, sum(k8) AS v1
FROM tbl_with_null1 GROUP BY ROLLUP(k1, k2) ORDER BY k1, k2, v1;

-- query 8
-- CUBE(k1, k2)
-- @order_sensitive=true
USE ${case_db};
SELECT k1, k2, sum(k8) AS v1
FROM tbl_with_null1 GROUP BY CUBE(k1, k2) ORDER BY k1, k2, v1;

-- query 9
-- grouping_id/grouping with GROUPING SETS (k1)
-- @order_sensitive=true
USE ${case_db};
SELECT k1, CAST(GROUPING(k1) AS BIGINT) AS f1, grouping(k1) AS f2, sum(k8) AS v1
FROM tbl_with_null1 GROUP BY GROUPING SETS((), (k1)) ORDER BY k1, f1, f2, v1;

-- query 10
-- grouping_id/grouping with GROUPING SETS (k1, k2)
-- @order_sensitive=true
USE ${case_db};
SELECT k1, k2, CAST(GROUPING(k1, k2) AS BIGINT) AS f1, grouping(k1, k2) AS f2, sum(k8) AS v1
FROM tbl_with_null1 GROUP BY GROUPING SETS((), (k1, k2)) ORDER BY f1, f2, k1, k2, v1;

-- query 11
-- grouping_id/grouping with CUBE(k1, k2)
-- @order_sensitive=true
USE ${case_db};
SELECT k1, k2, CAST(GROUPING(k1, k2) AS BIGINT) AS f1, grouping(k1, k2) AS f2, sum(k8) AS v1
FROM tbl_with_null1 GROUP BY CUBE(k1, k2) ORDER BY f1, f2, k1, k2, v1;

-- query 12
-- grouping_id/grouping with ROLLUP(k1, k2)
-- @order_sensitive=true
USE ${case_db};
SELECT k1, k2, CAST(GROUPING(k1, k2) AS BIGINT) AS f1, grouping(k1, k2) AS f2, sum(k8) AS v1
FROM tbl_with_null1 GROUP BY ROLLUP(k1, k2) ORDER BY f1, f2, k1, k2, v1;

-- query 13
-- CTE + multi_distinct_count + grouping sets with 3 grouping levels
-- @order_sensitive=true
USE ${case_db};
WITH cte1 AS (SELECT * FROM tbl_with_null1 ORDER BY k1)
SELECT count(DISTINCT k4) AS v1, k1, grouping(k1) AS f_k1, k2, grouping(k2) AS f_k2
FROM cte1 GROUP BY GROUPING SETS ((), (k1), (k1, k2))
ORDER BY f_k1 DESC, k1 ASC, f_k2 DESC, k2 ASC, v1 OFFSET 0 LIMIT 10;

-- query 14
-- CTE + JOIN on k1 + count(distinct) + grouping sets
-- @order_sensitive=true
USE ${case_db};
WITH cte1 AS (SELECT t1.k1, t2.k2, t1.k3, t2.k4, t2.k5 FROM tbl_with_null1 t1 JOIN tbl_with_null2 t2 ON t1.k1=t2.k1 ORDER BY t1.k1)
SELECT count(DISTINCT k3) AS v1, count(DISTINCT k4) AS v2, count(DISTINCT k5) AS v3, k1, grouping(k1) AS f_k1, k2, grouping(k2) AS f_k2
FROM cte1 GROUP BY GROUPING SETS ((), (k1), (k1, k2))
ORDER BY f_k1 DESC, k1 ASC, f_k2 DESC, k2 ASC, v1, v2, v3 OFFSET 0 LIMIT 10;

-- query 15
-- CTE + JOIN on k6 + count(distinct) + grouping sets
-- @order_sensitive=true
USE ${case_db};
WITH cte1 AS (SELECT t1.k1, t2.k2, t1.k3, t2.k4, t2.k5 FROM tbl_with_null1 t1 JOIN tbl_with_null2 t2 ON t1.k6=t2.k6 ORDER BY t1.k6)
SELECT count(DISTINCT k3) AS v1, count(DISTINCT k4) AS v2, count(DISTINCT k5) AS v3, k1, grouping(k1) AS f_k1, k2, grouping(k2) AS f_k2
FROM cte1 GROUP BY GROUPING SETS ((), (k1), (k1, k2))
ORDER BY f_k1 DESC, k1 ASC, f_k2 DESC, k2 ASC, v1, v2, v3 OFFSET 0 LIMIT 10;

-- query 16
-- Rows of one key pair land in different files, so several workers read them.
-- @skip_result_check=true
USE ${case_db};
CREATE TABLE t_sets (id INTEGER, a INTEGER, b INTEGER, x INTEGER) WITH (format_version = 3);
INSERT INTO t_sets VALUES (1, 1, 2, 10);
INSERT INTO t_sets VALUES (2, 1, NULL, 10);
INSERT INTO t_sets VALUES (3, 2, 2, NULL);
INSERT INTO t_sets VALUES (4, 2, 2, 30);

-- query 17
-- Every element multiplies the sets, and repeated sets keep their own rows.
-- @order_sensitive=true
USE ${case_db};
SELECT a, b, grouping(b) AS g, count(*) AS n FROM t_sets
GROUP BY a, ROLLUP(b), GROUPING SETS ((b), ()) ORDER BY a, g, b NULLS LAST, n;

-- query 18
-- @order_sensitive=true
USE ${case_db};
SELECT a, b, grouping(b) AS g, count(*) AS n FROM t_sets
GROUP BY DISTINCT a, ROLLUP(b), GROUPING SETS ((b), ()) ORDER BY a, g, b NULLS LAST, n;

-- query 19
-- Repetition does not depend on a grouping() call.
-- @order_sensitive=true
USE ${case_db};
SELECT a, count(*) AS n FROM t_sets GROUP BY GROUPING SETS ((a), (a), (), ()) ORDER BY a NULLS LAST;

-- query 20
-- An alias, a qualified name and a composite bind to the columns they read.
-- @order_sensitive=true
USE ${case_db};
SELECT a, b, grouping(a, b, t.a) AS g, sum(x) AS s FROM t_sets t
GROUP BY CUBE (a, (b, t.a)) ORDER BY g, a, b NULLS LAST, s;

-- query 21
-- @order_sensitive=true
USE ${case_db};
SELECT a, count(*) AS n FROM t_sets t GROUP BY ROLLUP (a, t.a) ORDER BY a NULLS LAST;

-- query 22
-- @order_sensitive=true
USE ${case_db};
SELECT a, count(*) AS n FROM t_sets t GROUP BY CUBE (a, t.a) ORDER BY a NULLS LAST;

-- query 23
-- Plain elements keep expressions and ordinals.
-- @order_sensitive=true
USE ${case_db};
SELECT a + 1 AS k, b, count(*) AS n FROM t_sets GROUP BY 1, ROLLUP (b) ORDER BY k, b NULLS LAST, n;

-- query 24
-- An empty element groups all rows.
USE ${case_db};
SELECT count(*) AS n, sum(x) AS s FROM t_sets GROUP BY ();

-- query 25
USE ${case_db};
SELECT 1 AS one FROM t_sets WHERE id > 9 GROUP BY ();

-- query 26
-- @order_sensitive=true
USE ${case_db};
SELECT a, count(*) AS n FROM t_sets GROUP BY (), a ORDER BY a;

-- query 27
-- Each empty set has one row, even if no worker reads any.
USE ${case_db};
SELECT a, count(*) AS n, sum(x) AS s FROM t_sets WHERE id > 9 GROUP BY GROUPING SETS ((a), (), ());

-- query 28
USE ${case_db};
SELECT a, b, grouping(a, b) AS g, count(*) AS n FROM t_sets WHERE id > 9 GROUP BY CUBE (a, b);

-- query 29
USE ${case_db};
SELECT a FROM t_sets WHERE id > 9 GROUP BY ROLLUP (a);

-- query 30
USE ${case_db};
SELECT a, count(*) AS n FROM t_sets WHERE id > 9 GROUP BY ROLLUP (a) HAVING count(*) > 0;

-- query 31
USE ${case_db};
SELECT count(*) AS n FROM t_sets WHERE id > 9 GROUP BY DISTINCT GROUPING SETS ((a), (), ());

-- query 32
-- One worker reads two rows and the others none.
-- @order_sensitive=true
USE ${case_db};
SELECT id, count(*) AS n, sum(x) AS s FROM t_sets WHERE id = 1
GROUP BY GROUPING SETS ((id), (), ()) ORDER BY id NULLS LAST;

-- query 33
-- A filter that accepts nothing keeps the groups of the rows that arrive.
-- @order_sensitive=true
USE ${case_db};
SELECT a, count(*) FILTER (WHERE id > 9) AS n FROM t_sets GROUP BY GROUPING SETS ((a), ()) ORDER BY a NULLS LAST;

-- query 34
-- DISTINCT calls cannot merge, and an empty input is not a NULL argument.
USE ${case_db};
SELECT a, array_agg(DISTINCT x) AS xs, count(*) AS n FROM t_sets WHERE id > 9
GROUP BY GROUPING SETS ((a), (), ());

-- query 35
-- @order_sensitive=true
USE ${case_db};
SELECT a, array_agg(DISTINCT x) AS xs, count(*) AS n FROM t_sets WHERE id = 1
GROUP BY GROUPING SETS ((a), (), ()) ORDER BY a NULLS LAST;

-- query 36
-- @order_sensitive=true
USE ${case_db};
SELECT a, array_agg(DISTINCT x) AS xs, count(*) AS n FROM t_sets WHERE id = 3
GROUP BY GROUPING SETS ((a), (), ()) ORDER BY a NULLS LAST;

-- query 37
-- @order_sensitive=true
USE ${case_db};
SELECT a, count(DISTINCT x) AS d, count(DISTINCT b) AS e, count(*) AS n FROM t_sets
GROUP BY GROUPING SETS ((a), (), ()) ORDER BY a NULLS LAST;

-- query 38
-- JSON keys and grouping sets.
-- @order_sensitive=true
USE ${case_db};
SELECT json_format(j) AS j, grouping(j) AS g, count(*) AS n
FROM (SELECT CAST(a AS JSON) AS j FROM t_sets) AS s GROUP BY GROUPING SETS ((j), (), ()) ORDER BY g, j;

-- query 39
USE ${case_db};
SELECT j IS NULL AS missing, count(*) AS n
FROM (SELECT CAST(a AS JSON) AS j FROM t_sets WHERE id > 9) AS s GROUP BY ROLLUP (j);

-- query 40
-- More than 64 keys are not a limit for the sets.
-- @order_sensitive=true
USE ${case_db};
SELECT c1, c70, count(*) AS n FROM (SELECT a AS c1, x + 2 AS c2, x + 3 AS c3, x + 4 AS c4, x + 5 AS c5, x + 6 AS c6, x + 7 AS c7, x + 8 AS c8, x + 9 AS c9, x + 10 AS c10, x + 11 AS c11, x + 12 AS c12, x + 13 AS c13, x + 14 AS c14, x + 15 AS c15, x + 16 AS c16, x + 17 AS c17, x + 18 AS c18, x + 19 AS c19, x + 20 AS c20, x + 21 AS c21, x + 22 AS c22, x + 23 AS c23, x + 24 AS c24, x + 25 AS c25, x + 26 AS c26, x + 27 AS c27, x + 28 AS c28, x + 29 AS c29, x + 30 AS c30, x + 31 AS c31, x + 32 AS c32, x + 33 AS c33, x + 34 AS c34, x + 35 AS c35, x + 36 AS c36, x + 37 AS c37, x + 38 AS c38, x + 39 AS c39, x + 40 AS c40, x + 41 AS c41, x + 42 AS c42, x + 43 AS c43, x + 44 AS c44, x + 45 AS c45, x + 46 AS c46, x + 47 AS c47, x + 48 AS c48, x + 49 AS c49, x + 50 AS c50, x + 51 AS c51, x + 52 AS c52, x + 53 AS c53, x + 54 AS c54, x + 55 AS c55, x + 56 AS c56, x + 57 AS c57, x + 58 AS c58, x + 59 AS c59, x + 60 AS c60, x + 61 AS c61, x + 62 AS c62, x + 63 AS c63, x + 64 AS c64, x + 65 AS c65, x + 66 AS c66, x + 67 AS c67, x + 68 AS c68, x + 69 AS c69, b AS c70 FROM t_sets) AS s
GROUP BY GROUPING SETS ((c1, c2, c3, c4, c5, c6, c7, c8, c9, c10, c11, c12, c13, c14, c15, c16, c17, c18, c19, c20, c21, c22, c23, c24, c25, c26, c27, c28, c29, c30, c31, c32, c33, c34, c35, c36, c37, c38, c39, c40, c41, c42, c43, c44, c45, c46, c47, c48, c49, c50, c51, c52, c53, c54, c55, c56, c57, c58, c59, c60, c61, c62, c63, c64, c65, c66, c67, c68, c69), (c70)) ORDER BY c1 NULLS LAST, c70 NULLS LAST;

-- query 41
-- The limit counts the written sets, before DISTINCT removes any.
-- @order_sensitive=true
USE ${case_db};
SELECT a, count(*) AS n FROM t_sets GROUP BY DISTINCT CUBE (a, a, a, a, a, a, a, a, a, a, a) ORDER BY a NULLS LAST;

-- query 42
-- @expect_trino_error=TOO_MANY_GROUPING_SETS,USER_ERROR
SELECT a, count(*) FROM ${case_db}.t_sets GROUP BY DISTINCT CUBE (a, a, a, a, a, a, a, a, a, a, a, a);

-- query 43
-- @expect_trino_error=INVALID_COLUMN_REFERENCE,USER_ERROR
SELECT count(*) FROM ${case_db}.t_sets GROUP BY ROLLUP (a + 1);

-- query 44
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT a, count(*) FROM ${case_db}.t_sets GROUP BY AUTO, ROLLUP (b);

-- query 45
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
SELECT grouping(a) FROM ${case_db}.t_sets GROUP BY ();

-- query 46
-- Every bit of an empty set is one. 63 of them are the largest BIGINT.
SELECT GROUPING(a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a) AS g31, typeof(GROUPING(a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a)) AS t31,
       GROUPING(a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a) AS g32, typeof(GROUPING(a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a)) AS t32,
       GROUPING(a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a) AS g62, typeof(GROUPING(a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a)) AS t62,
       GROUPING(a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a) AS g63, typeof(GROUPING(a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a)) AS t63
FROM (VALUES 1) t(a) GROUP BY GROUPING SETS ((a), ());

-- query 47
SELECT GROUPING(a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a) AS g31, typeof(GROUPING(a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a)) AS t31,
       GROUPING(a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a) AS g32, typeof(GROUPING(a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a)) AS t32,
       GROUPING(a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a) AS g62, typeof(GROUPING(a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a)) AS t62,
       GROUPING(a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a) AS g63, typeof(GROUPING(a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a)) AS t63
FROM (SELECT x AS a FROM (VALUES 1) t(x) WHERE x > 1) s GROUP BY GROUPING SETS ((a), ());

-- query 48
SELECT a, GROUPING(a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a) AS g FROM (VALUES 1, 2) t(a) GROUP BY ROLLUP (a);

-- query 49
SELECT a, GROUPING(a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a) AS g FROM (VALUES 1, 2) t(a) GROUP BY CUBE (a);

-- query 50
-- @order_sensitive=true
SELECT a, count(*) AS n FROM (VALUES 1) t(a) GROUP BY GROUPING SETS ((a), ())
ORDER BY GROUPING(t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a, t.a) DESC;
