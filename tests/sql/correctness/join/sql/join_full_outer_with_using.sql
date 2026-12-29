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

-- Test Objective:
-- Validate FULL OUTER JOIN with USING clause across single-key, multi-key, multi-table
-- chained joins, mixed join types, CTEs, subqueries, inline VALUES, and aggregations.
-- Covers: NULL coalescing in USING columns, ROLLUP/CUBE with FULL OUTER,
-- window functions over FULL OUTER results, and type promotion (TINYINT/SMALLINT/BIGINT).

-- query 1
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.t1;

-- query 2
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.t2;

-- query 3
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.t3;

-- query 4
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.t4;

-- query 5
-- @skip_result_check=true
CREATE TABLE ${case_db}.t1 (
    k1 INT,
    k2 INT,
    v1 VARCHAR(10)
) WITH (format_version = 3);

-- query 6
-- @skip_result_check=true
CREATE TABLE ${case_db}.t2 (
    k1 INT,
    k2 INT,
    v2 VARCHAR(10)
) WITH (format_version = 3);

-- query 7
-- @skip_result_check=true
CREATE TABLE ${case_db}.t3 (
    k1 INT,
    k2 INT,
    v3 VARCHAR(10)
) WITH (format_version = 3);

-- query 8
-- @skip_result_check=true
CREATE TABLE ${case_db}.t4 (
    k1 INT,
    k2 INT,
    v4 VARCHAR(10)
) WITH (format_version = 3);

-- query 9
-- @skip_result_check=true
INSERT INTO ${case_db}.t1 VALUES
    ROW(1, 10, 'a1'),
    ROW(2, 20, 'a2'),
    ROW(3, NULL, 'a3'),
    ROW(NULL, 40, 'a4'),
    ROW(NULL, NULL, 'a5');

-- query 10
-- @skip_result_check=true
INSERT INTO ${case_db}.t2 VALUES
    ROW(1, 10, 'b1'),
    ROW(4, 40, 'b2'),
    ROW(5, NULL, 'b3'),
    ROW(NULL, 60, 'b4'),
    ROW(NULL, NULL, 'b5');

-- query 11
-- @skip_result_check=true
INSERT INTO ${case_db}.t3 VALUES
    ROW(1, 10, 'c1'),
    ROW(2, 20, 'c2'),
    ROW(6, 60, 'c3'),
    ROW(NULL, 70, 'c4'),
    ROW(NULL, NULL, 'c5');

-- query 12
-- @skip_result_check=true
INSERT INTO ${case_db}.t4 VALUES
    ROW(1, 10, 'd1'),
    ROW(7, 70, 'd2'),
    ROW(8, NULL, 'd3'),
    ROW(NULL, 80, 'd4'),
    ROW(NULL, NULL, 'd5');

-- query 13
-- FULL OUTER JOIN single-key USING
-- @order_sensitive=true
SELECT k1, v1, v2
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1)
ORDER BY k1, v1, v2;

-- query 14
-- FULL OUTER JOIN multi-key USING
-- @order_sensitive=true
SELECT k1, k2, v1, v2
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
ORDER BY k1, k2, v1, v2;

-- query 15
-- FULL OUTER JOIN multi-key USING: SELECT *
-- @order_sensitive=true
SELECT *
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
ORDER BY k1, k2, v1, v2;

-- query 16
-- FULL OUTER JOIN with WHERE filter on USING column
-- @order_sensitive=true
SELECT k1, k2, v1, v2
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
WHERE k1 IS NOT NULL
ORDER BY k1, k2;

-- query 17
-- FULL OUTER JOIN single-key USING + aggregation
-- @order_sensitive=true
SELECT k1, COUNT(*) as cnt, COUNT(v1) as cnt_v1, COUNT(v2) as cnt_v2
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1)
GROUP BY k1
ORDER BY k1;

-- query 18
-- FULL OUTER JOIN single-key USING + HAVING
-- @order_sensitive=true
SELECT k1, COUNT(*) as cnt
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1)
GROUP BY k1
HAVING k1 > 1 OR k1 IS NULL
ORDER BY k1;

-- query 19
-- Three-table chained FULL OUTER JOIN USING
-- @order_sensitive=true
SELECT k1, k2, v1, v2, v3
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
         FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
ORDER BY k1, k2, v1, v2, v3;

-- query 20
-- Mixed: LEFT + FULL OUTER JOIN USING
-- @order_sensitive=true
SELECT k1, k2, v1, v2, v3
FROM ${case_db}.t1 LEFT JOIN ${case_db}.t2 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
ORDER BY k1, k2, v1, v2, v3;

-- query 21
-- Mixed: FULL OUTER + LEFT JOIN USING
-- @order_sensitive=true
SELECT k1, k2, v1, v2, v3
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
        LEFT JOIN ${case_db}.t3 USING(k1, k2)
ORDER BY k1, k2, v1, v2, v3;

-- query 22
-- Mixed: FULL OUTER + INNER JOIN USING
-- @order_sensitive=true
SELECT k1, k2, v1, v2, v3
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
        JOIN ${case_db}.t3 USING(k1, k2)
ORDER BY k1, k2, v1, v2, v3;

-- query 23
-- Mixed: INNER + FULL OUTER JOIN USING
-- @order_sensitive=true
SELECT k1, k2, v1, v2, v3
FROM ${case_db}.t1 INNER JOIN ${case_db}.t2 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
ORDER BY k1, k2, v1, v2, v3;

-- query 24
-- Four-table chained FULL OUTER JOIN USING
-- @order_sensitive=true
SELECT k1, k2, v1, v2, v3, v4
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t4 USING(k1, k2)
ORDER BY k1, k2, v1, v2, v3, v4;

-- query 25
-- LEFT + FULL OUTER + FULL OUTER + FULL OUTER
-- @order_sensitive=true
SELECT k1, k2, v1, v2, v3, v4
FROM ${case_db}.t1 LEFT JOIN ${case_db}.t2 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t4 USING(k1, k2)
ORDER BY k1, k2, v1, v2, v3, v4;

-- query 26
-- FULL OUTER + INNER + FULL OUTER
-- @order_sensitive=true
SELECT k1, k2, v1, v2, v3, v4
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
        INNER JOIN ${case_db}.t3 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t4 USING(k1, k2)
ORDER BY k1, k2, v1, v2, v3, v4;

-- query 27
-- FULL OUTER + FULL OUTER + RIGHT
-- @order_sensitive=true
SELECT k1, k2, v1, v2, v3, v4
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
        RIGHT JOIN ${case_db}.t4 USING(k1, k2)
ORDER BY k1, k2, v1, v2, v3, v4;

-- query 28
-- LEFT + RIGHT + FULL OUTER
-- @order_sensitive=true
SELECT k1, k2, v1, v2, v3, v4
FROM ${case_db}.t1 LEFT JOIN ${case_db}.t2 USING(k1, k2)
        RIGHT JOIN ${case_db}.t3 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t4 USING(k1, k2)
ORDER BY k1, k2, v1, v2, v3, v4;

-- query 29
-- FULL OUTER JOIN multi-key USING + GROUP BY aggregation
-- @order_sensitive=true
SELECT k1, k2, SUM(CASE WHEN v1 IS NOT NULL THEN 1 ELSE 0 END) as t1_count,
       SUM(CASE WHEN v2 IS NOT NULL THEN 1 ELSE 0 END) as t2_count
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
GROUP BY k1, k2
ORDER BY k1, k2;

-- query 30
-- Four-table FULL OUTER + WHERE filter
-- @order_sensitive=true
SELECT k1, k2, v1, v2, v3, v4
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t4 USING(k1, k2)
WHERE (k1 = 1 AND k2 = 10) OR (v1 IS NULL AND v2 IS NULL)
ORDER BY k1, k2, v1, v2, v3, v4;

-- query 31
-- Four-table FULL OUTER single-key USING + aggregation HAVING
-- @order_sensitive=true
SELECT k1,
       COUNT(*) as total_rows,
       COUNT(v1) as t1_rows,
       COUNT(v2) as t2_rows,
       COUNT(v3) as t3_rows,
       COUNT(v4) as t4_rows
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1)
        FULL OUTER JOIN ${case_db}.t3 USING(k1)
        FULL OUTER JOIN ${case_db}.t4 USING(k1)
GROUP BY k1
HAVING COUNT(*) > 1
ORDER BY k1;

-- query 32
-- Four-table FULL OUTER: DESC + ASC ordering
-- @order_sensitive=true
SELECT k1, k2, v1, v2, v3, v4
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t4 USING(k1, k2)
ORDER BY k1 DESC, k2 ASC, v1, v2, v3 DESC, v4;

-- query 33
-- Three-table FULL OUTER USING + DISTINCT
-- @order_sensitive=true
SELECT DISTINCT k1, k2
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
ORDER BY k1, k2;

-- query 34
-- Four-table FULL OUTER USING + IN subquery filter
-- @order_sensitive=true
SELECT k1, k2, v1, v2, v3, v4
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t4 USING(k1, k2)
WHERE k1 IN (SELECT k1 FROM ${case_db}.t1 WHERE k1 IS NOT NULL)
ORDER BY k1, k2, v1, v2, v3, v4;

-- query 35
-- Three-table FULL OUTER USING + CASE expression
-- @order_sensitive=false
SELECT k1, k2,
       CASE WHEN k1 IS NULL THEN 'NULL_K1'
            WHEN k1 < 3 THEN 'SMALL'
            ELSE 'LARGE' END as k1_category,
       v1, v2, v3
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
ORDER BY k1, k2;

-- query 36
-- Four-table FULL OUTER USING + aggregation with COUNT DISTINCT
-- @order_sensitive=true
SELECT k1, k2,
       COUNT(*) as cnt,
       COUNT(DISTINCT v1) as dist_v1,
       COUNT(DISTINCT v2) as dist_v2,
       MAX(v3) as max_v3,
       MIN(v4) as min_v4
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t4 USING(k1, k2)
GROUP BY k1, k2
ORDER BY k1, k2;

-- query 37
-- Four-table FULL OUTER USING + LIMIT
-- @order_sensitive=false
SELECT k1, k2, v1, v2, v3, v4
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t4 USING(k1, k2)
ORDER BY k1, k2
LIMIT 10;

-- query 38
-- Four-table FULL OUTER USING + COALESCE
-- @order_sensitive=false
SELECT k1, k2,
       COALESCE(v1, v2, v3, v4) as value
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t4 USING(k1, k2)
ORDER BY k1, k2;

-- query 39
-- Four-table FULL OUTER USING + complex WHERE
-- @order_sensitive=false
SELECT k1, k2, v1, v2, v3, v4
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t4 USING(k1, k2)
WHERE (k1 > 0 OR k1 IS NULL) AND (k2 < 50 OR k2 IS NULL)
ORDER BY k1, k2;

-- query 40
-- Four-table FULL OUTER USING + GROUP BY ROLLUP
-- @order_sensitive=false
SELECT k1, k2, COUNT(*) as cnt
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t4 USING(k1, k2)
GROUP BY ROLLUP(k1, k2)
ORDER BY k1, k2;

-- query 41
-- Four-table single-key FULL OUTER USING
-- @order_sensitive=true
SELECT k1, v1, v2, v3, v4
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1)
        FULL OUTER JOIN ${case_db}.t3 USING(k1)
        FULL OUTER JOIN ${case_db}.t4 USING(k1)
ORDER BY k1, v1, v2, v3, v4;

-- query 42
-- Four-table single-key FULL OUTER USING + a filter on non_null_values
-- @order_sensitive=true
SELECT k1, total, non_null_values
FROM (SELECT k1,
       COUNT(*) as total,
       SUM(CASE WHEN v1 IS NOT NULL THEN 1 ELSE 0 END) +
       SUM(CASE WHEN v2 IS NOT NULL THEN 1 ELSE 0 END) +
       SUM(CASE WHEN v3 IS NOT NULL THEN 1 ELSE 0 END) +
       SUM(CASE WHEN v4 IS NOT NULL THEN 1 ELSE 0 END) as non_null_values
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1)
        FULL OUTER JOIN ${case_db}.t3 USING(k1)
        FULL OUTER JOIN ${case_db}.t4 USING(k1)
GROUP BY k1) counts
WHERE non_null_values >= 2
ORDER BY k1;

-- query 43
-- INNER + FULL OUTER + LEFT chain
-- @order_sensitive=true
SELECT k1, k2, v1, v2, v3, v4
FROM ${case_db}.t1 INNER JOIN ${case_db}.t2 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
        LEFT JOIN ${case_db}.t4 USING(k1, k2)
ORDER BY k1, k2, v1, v2, v3, v4;

-- query 44
-- RIGHT + FULL OUTER + INNER chain
-- @order_sensitive=true
SELECT k1, k2, v1, v2, v3, v4
FROM ${case_db}.t1 RIGHT JOIN ${case_db}.t2 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
        INNER JOIN ${case_db}.t4 USING(k1, k2)
ORDER BY k1, k2, v1, v2, v3, v4;

-- query 45
-- Subquery with NOT NULL filter + FULL OUTER chain
-- @order_sensitive=true
SELECT k1, k2, v1, v2, v3
FROM (SELECT k1, k2, v1 FROM ${case_db}.t1 WHERE k1 IS NOT NULL) as sub1
     FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
     FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
ORDER BY k1, k2, v1, v2, v3;

-- query 46
-- FULL OUTER + subquery with WHERE filter
-- @order_sensitive=true
SELECT k1, k2, v1, v2, v3
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
        FULL OUTER JOIN (SELECT k1, k2, v3 FROM ${case_db}.t3 WHERE k2 > 0) as sub3 USING(k1, k2)
ORDER BY k1, k2, v1, v2, v3;

-- query 47
-- CTE + FULL OUTER JOIN USING
-- @order_sensitive=true
WITH cte1 AS (
    SELECT k1, k2, v1 FROM ${case_db}.t1 WHERE k1 <= 3 OR k1 IS NULL
),
cte2 AS (
    SELECT k1, k2, v2 FROM ${case_db}.t2 WHERE k1 >= 3 OR k1 IS NULL
)
SELECT k1, k2, v1, v2
FROM cte1 FULL OUTER JOIN cte2 USING(k1, k2)
ORDER BY k1, k2,
         CASE WHEN v1 IS NULL THEN 1 ELSE 0 END, v1,
         CASE WHEN v2 IS NULL THEN 1 ELSE 0 END, v2;

-- query 48
-- CTE wrapping FULL OUTER as base + another FULL OUTER
-- @order_sensitive=true
WITH base_join AS (
    SELECT k1, k2, v1, v2
    FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
)
SELECT k1, k2, v1, v2, v3
FROM base_join FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
ORDER BY k1, k2,
         CASE WHEN v1 IS NULL THEN 1 ELSE 0 END, v1,
         CASE WHEN v2 IS NULL THEN 1 ELSE 0 END, v2,
         CASE WHEN v3 IS NULL THEN 1 ELSE 0 END, v3;

-- query 49
-- Three-table FULL OUTER USING + aggregation HAVING
-- @order_sensitive=true
SELECT k1,
       MAX(v1) as max_v1,
       MIN(v2) as min_v2,
       AVG(CAST(k2 AS DOUBLE)) as avg_k2
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
GROUP BY k1
HAVING MAX(v1) IS NOT NULL OR MIN(v2) IS NOT NULL
ORDER BY k1;

-- query 50
-- FULL OUTER USING + UNION ALL
-- @order_sensitive=true
SELECT k1, v1, v2
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1)
WHERE k1 = 1
UNION ALL
SELECT k1, v1, v2
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1)
WHERE k1 = 2
ORDER BY k1, v1, v2;

-- query 51
-- Mixed LEFT + FULL OUTER + RIGHT + FULL OUTER with subquery
-- @order_sensitive=true
SELECT k1, v1, v2, v3, v4
FROM ${case_db}.t1 LEFT JOIN ${case_db}.t2 USING(k1)
        FULL OUTER JOIN ${case_db}.t3 USING(k1)
        RIGHT JOIN ${case_db}.t4 USING(k1)
        FULL OUTER JOIN (SELECT k1, 'extra' as v_extra FROM ${case_db}.t1 WHERE k1 < 5) sub USING(k1)
ORDER BY k1;

-- query 52
-- FULL OUTER USING + window functions
-- @order_sensitive=true
SELECT k1, k2, v1, v2,
       ROW_NUMBER() OVER (
         PARTITION BY k1
         ORDER BY k2 NULLS FIRST,
                  CASE
                    WHEN v1 IS NOT NULL AND v2 IS NOT NULL THEN 'BOTH'
                    WHEN v1 IS NOT NULL THEN 'T1_ONLY'
                    WHEN v2 IS NOT NULL THEN 'T2_ONLY'
                    ELSE 'NEITHER'
                  END,
                  COALESCE(v1, v2)
       ) as rn,
       COUNT(*) OVER (PARTITION BY k1) as cnt_per_k1
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
ORDER BY k1, k2,
         CASE
           WHEN v1 IS NOT NULL AND v2 IS NOT NULL THEN 'BOTH'
           WHEN v1 IS NOT NULL THEN 'T1_ONLY'
           WHEN v2 IS NOT NULL THEN 'T2_ONLY'
           ELSE 'NEITHER'
         END,
         COALESCE(v1, v2);

-- query 53
-- Four-table FULL OUTER USING + BETWEEN + complex OR filter
-- @order_sensitive=true
SELECT k1, k2, v1, v2, v3, v4
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t4 USING(k1, k2)
WHERE (k1 BETWEEN 1 AND 5) OR
      (k1 IS NULL AND k2 IS NOT NULL) OR
      (k2 > 50 AND k1 IS NOT NULL)
ORDER BY k1, k2;

-- query 54
-- FULL OUTER USING + EXISTS subquery
-- @order_sensitive=true
SELECT k1, k2, v1, v2
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
WHERE EXISTS (
    SELECT 1 FROM ${case_db}.t3 WHERE t3.k1 = k1 AND t3.k2 = k2
)
ORDER BY k1, k2, COALESCE(v1, v2);

-- query 55
-- FULL OUTER USING + NOT EXISTS (empty result)
-- @order_sensitive=true
SELECT k1, k2, v1, v2
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
WHERE NOT EXISTS (
    SELECT 1 FROM ${case_db}.t3 WHERE t3.k1 = k1
)
ORDER BY k1, k2;

-- query 56
-- FULL OUTER USING + CASE match_status
-- @order_sensitive=true
SELECT k1, k2,
       CASE
         WHEN v1 IS NOT NULL AND v2 IS NOT NULL THEN 'BOTH'
         WHEN v1 IS NOT NULL THEN 'T1_ONLY'
         WHEN v2 IS NOT NULL THEN 'T2_ONLY'
         ELSE 'NEITHER'
       END as match_status,
       COALESCE(v1, v2) as value
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
ORDER BY k1, k2, match_status, value;

-- query 57
-- INNER + FULL OUTER + INNER + FULL OUTER chain
-- @order_sensitive=true
SELECT k1, k2, v1, v2, v3, v4
FROM ${case_db}.t1 INNER JOIN ${case_db}.t2 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
        INNER JOIN ${case_db}.t4 USING(k1, k2)
ORDER BY k1, k2;

-- query 58
-- FULL OUTER USING + IN subquery + IS NULL
-- @order_sensitive=true
SELECT k1, k2, v1, v2
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
WHERE k1 IN (SELECT k1 FROM ${case_db}.t3 WHERE k1 IS NOT NULL)
ORDER BY k1, k2;

-- query 59
-- FULL OUTER USING + ORDER BY COALESCE
-- @order_sensitive=true
SELECT k1, k2, v1, v2, v3
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
ORDER BY COALESCE(k1, 999), COALESCE(k2, 999), v1, COALESCE(v2, v3);

-- query 60
-- FULL OUTER + LEFT + FULL OUTER + RIGHT chain with dup subquery
-- @order_sensitive=true
SELECT k1, k2, v1, v2, v3, v4
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
        LEFT JOIN ${case_db}.t3 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t4 USING(k1, k2)
        RIGHT JOIN (SELECT k1, k2, v1 as v1_dup FROM ${case_db}.t1) dup USING(k1, k2)
ORDER BY k1, k2
LIMIT 15;

-- query 61
-- FULL OUTER USING with WHERE on both USING columns
-- @order_sensitive=true
SELECT k1, k2, v1, v2
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
WHERE (k1 = 1 OR k1 IS NULL) AND (k2 = 10 OR k2 IS NULL)
ORDER BY k1, k2,
         CASE WHEN v1 IS NULL THEN 1 ELSE 0 END, v1,
         CASE WHEN v2 IS NULL THEN 1 ELSE 0 END, v2;

-- query 62
-- FULL OUTER single-key USING + match_score aggregation
-- @order_sensitive=true
SELECT k1,
       SUM(CASE
           WHEN v1 IS NOT NULL AND v2 IS NOT NULL THEN 2
           WHEN v1 IS NOT NULL OR v2 IS NOT NULL THEN 1
           ELSE 0
       END) as match_score,
       COUNT(*) as total
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1)
GROUP BY k1
ORDER BY match_score DESC, k1;

-- query 63
-- Four-table FULL OUTER USING + COALESCE + tables_present count
-- @order_sensitive=true
SELECT DISTINCT
       COALESCE(k1, -1) as k1_coalesced,
       COALESCE(k2, -1) as k2_coalesced,
       CASE WHEN v1 IS NOT NULL THEN 1 ELSE 0 END +
       CASE WHEN v2 IS NOT NULL THEN 1 ELSE 0 END +
       CASE WHEN v3 IS NOT NULL THEN 1 ELSE 0 END +
       CASE WHEN v4 IS NOT NULL THEN 1 ELSE 0 END as tables_present
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t4 USING(k1, k2)
ORDER BY k1_coalesced, k2_coalesced;

-- query 64
-- FULL OUTER USING + IN subquery with v3 filter
-- @order_sensitive=true
SELECT k1, k2, v1, v2
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
WHERE k1 IN (SELECT k1 FROM ${case_db}.t3 WHERE v3 IS NOT NULL)
   OR k1 IS NULL
ORDER BY k1, k2,
         CASE WHEN v1 IS NULL THEN 1 ELSE 0 END, v1,
         CASE WHEN v2 IS NULL THEN 1 ELSE 0 END, v2;

-- query 65
-- Inline VALUES: single-key FULL OUTER JOIN USING
-- @order_sensitive=true
SELECT * FROM
    (VALUES ROW(1, 'a')) AS t(k, v1) FULL OUTER JOIN
    (VALUES ROW(2, 'b')) AS u(k, v2) USING (k)
ORDER BY k;

-- query 66
-- Inline VALUES: multi-key FULL OUTER JOIN USING
-- @order_sensitive=true
SELECT * FROM
    (VALUES ROW(0, 1, 2), ROW(3, 6, 5)) a(x1, y, z1) FULL OUTER JOIN
    (VALUES ROW(3, 1, 5), ROW(0, 4, 2)) b(x2, y, z2) USING (y)
ORDER BY y, x1, z1, x2, z2;

-- query 67
-- Inline VALUES: FULL OUTER with NULLs
-- @order_sensitive=true
SELECT y, x1, x2 FROM
    (VALUES ROW(0, 1, 2), ROW(3, 6, 5), ROW(3, NULL, 5)) a(x1, y, z1) FULL OUTER JOIN
    (VALUES ROW(3, 1, 5), ROW(0, 4, 2)) b(x2, y, z2) USING (y)
ORDER BY y, x1, x2;

-- query 68
-- Inline VALUES: type promotion TINYINT vs INT
-- @order_sensitive=true
SELECT * FROM
    (VALUES ROW(CAST(1 AS TINYINT), 'a')) AS t(k, v1) JOIN
    (VALUES ROW(1, 'b')) AS u(k, v2) USING (k);

-- query 69
-- Inline VALUES: type promotion SMALLINT vs BIGINT
-- @order_sensitive=true
SELECT * FROM
    (VALUES ROW(CAST(1 AS SMALLINT), 'a')) AS t(k, v1) JOIN
    (VALUES ROW(CAST(1 AS BIGINT), 'b')) AS u(k, v2) USING (k);

-- query 70
-- Inline VALUES: USING column not first position
-- @order_sensitive=true
SELECT * FROM
    (VALUES ROW('a', 1)) AS t(v1, k) JOIN
    (VALUES ROW(1, 'b')) AS u(k, v2) USING (k);

-- query 71
-- Inline VALUES + persistent table USING
-- @order_sensitive=true
SELECT * FROM
    (VALUES ROW(1, 'inline')) AS inline_t(k1, val) LEFT JOIN ${case_db}.t1 USING(k1)
ORDER BY k1, val;

-- query 72
-- Persistent table + Inline VALUES FULL OUTER USING
-- @order_sensitive=true
SELECT * FROM
    ${case_db}.t1 FULL OUTER JOIN
    (VALUES ROW(10, 20, 'inline')) AS inline_t(k1, k2, val) USING(k1, k2)
ORDER BY k1, k2;

-- query 73
-- Persistent + Inline VALUES FULL OUTER + LEFT chain
-- @order_sensitive=true
SELECT k1, k2, v1, val, v2 FROM
    ${case_db}.t1 FULL OUTER JOIN
    (VALUES ROW(1, 10, 'inline1'), ROW(2, 20, 'inline2')) AS inline_t(k1, k2, val) USING(k1, k2)
    LEFT JOIN ${case_db}.t2 USING(k1, k2)
ORDER BY k1, k2;

-- query 74
-- Three inline VALUES FULL OUTER chained
-- @order_sensitive=true
SELECT * FROM
    (VALUES ROW(1, 'a')) AS t1_val(k, v1) FULL OUTER JOIN
    (VALUES ROW(2, 'b')) AS t2_val(k, v2) USING (k) FULL OUTER JOIN
    (VALUES ROW(1, 'c'), ROW(3, 'd')) AS t3_val(k, v3) USING (k)
ORDER BY k;

-- query 75
-- Inline VALUES FULL OUTER + aggregation
-- @order_sensitive=true
SELECT k, COUNT() as cnt, COUNT(v1) as cnt_v1, COUNT(v2) as cnt_v2
FROM
    (VALUES ROW(1, 'a'), ROW(1, 'aa'), ROW(2, 'b')) AS t(k, v1) FULL OUTER JOIN
    (VALUES ROW(1, 'x'), ROW(3, 'y')) AS u(k, v2) USING (k)
GROUP BY k
ORDER BY k;

-- query 76
-- Inline VALUES FULL OUTER as subquery
-- @order_sensitive=true
SELECT k, v1, v2 FROM (
    SELECT * FROM
        (VALUES ROW(1, 'a')) AS t(k, v1) FULL OUTER JOIN
        (VALUES ROW(1, 'b'), ROW(2, 'c')) AS u(k, v2) USING (k)
) sub
ORDER BY k;

-- query 77
-- Inline VALUES FULL OUTER + WHERE filter
-- @order_sensitive=true
SELECT * FROM
    (VALUES ROW(1, 'a'), ROW(2, 'b'), ROW(3, 'c')) AS t(k, v1) FULL OUTER JOIN
    (VALUES ROW(2, 'x'), ROW(3, 'y'), ROW(4, 'z')) AS u(k, v2) USING (k)
WHERE k >= 2
ORDER BY k;

-- query 78
-- Inline VALUES FULL OUTER + expression columns
-- @order_sensitive=true
SELECT k, k * 10 as k_scaled, CONCAT('K', CAST(k AS VARCHAR)) as k_str, v1, v2
FROM
    (VALUES ROW(1, 'a'), ROW(2, 'b')) AS t(k, v1) FULL OUTER JOIN
    (VALUES ROW(2, 'x'), ROW(3, 'y')) AS u(k, v2) USING (k)
WHERE k IS NOT NULL
ORDER BY k;

-- query 79
-- Inline VALUES FULL OUTER + CASE + COALESCE
-- @order_sensitive=true
SELECT k,
       CASE WHEN k < 2 THEN 'SMALL' ELSE 'LARGE' END as size_cat,
       COALESCE(v1, 'NULL_V1') as v1_safe,
       COALESCE(v2, 'NULL_V2') as v2_safe
FROM
    (VALUES ROW(1, 'a'), ROW(3, 'c')) AS t(k, v1) FULL OUTER JOIN
    (VALUES ROW(2, 'b'), ROW(3, 'd')) AS u(k, v2) USING (k)
ORDER BY k;

-- query 80
-- Inline VALUES: larger overlapping sets
-- @order_sensitive=true
SELECT * FROM
    (VALUES ROW(1, 'a'), ROW(2, 'b'), ROW(3, 'c'), ROW(4, 'd'), ROW(5, 'e')) AS t(k, v1) FULL OUTER JOIN
    (VALUES ROW(3, 'x'), ROW(4, 'y'), ROW(5, 'z'), ROW(6, 'w'), ROW(7, 'v')) AS u(k, v2) USING (k)
ORDER BY k;

-- query 81
-- Inline VALUES: NULLs in join keys
-- @order_sensitive=true
SELECT * FROM
    (VALUES ROW(1, 'a'), ROW(NULL, 'b'), ROW(2, 'c')) AS t(k, v1) FULL OUTER JOIN
    (VALUES ROW(1, 'x'), ROW(NULL, 'y'), ROW(3, 'z')) AS u(k, v2) USING (k)
ORDER BY k, v1, v2;

-- query 82
-- Three inline VALUES with increasing sizes
-- @order_sensitive=true
SELECT * FROM
    (VALUES ROW(1, 'a')) AS t1_val(k, v1) FULL OUTER JOIN
    (VALUES ROW(1, 'b'), ROW(2, 'bb')) AS t2_val(k, v2) USING (k) FULL OUTER JOIN
    (VALUES ROW(1, 'c'), ROW(2, 'cc'), ROW(3, 'ccc')) AS t3_val(k, v3) USING (k)
ORDER BY k;

-- query 83
-- Persistent + Inline VALUES with TINYINT cast
-- @order_sensitive=true
SELECT k1, v1, val, v2 FROM
    ${case_db}.t1 FULL OUTER JOIN
    (VALUES ROW(CAST(1 AS TINYINT), 100), ROW(CAST(5 AS TINYINT), 500)) AS inline_t(k1, val) USING(k1)
    LEFT JOIN ${case_db}.t2 USING(k1)
ORDER BY k1;

-- query 84
-- Inline VALUES FULL OUTER + complex WHERE with BETWEEN
-- @order_sensitive=true
SELECT * FROM
    (VALUES ROW(1, 10), ROW(2, 20), ROW(3, 30)) AS t(k, v1) FULL OUTER JOIN
    (VALUES ROW(2, 100), ROW(3, 200), ROW(4, 300)) AS u(k, v2) USING (k)
WHERE k IS NULL OR (k BETWEEN 2 AND 3 AND (v1 > 15 OR v2 > 150))
ORDER BY k;

-- query 85
-- Inline VALUES FULL OUTER + computed expressions + ORDER BY COALESCE
-- @order_sensitive=true
SELECT k, v1, v2,
       k + 100 as k_offset,
       CASE WHEN k IS NULL THEN -1 ELSE k END as k_safe
FROM
    (VALUES ROW(1, 'a'), ROW(3, 'c')) AS t(k, v1) FULL OUTER JOIN
    (VALUES ROW(2, 'b'), ROW(3, 'd'), ROW(4, 'e')) AS u(k, v2) USING (k)
ORDER BY COALESCE(k, 999), v1, v2;

-- query 86
-- Inline VALUES FULL OUTER + DISTINCT on USING column with duplicates
-- @order_sensitive=true
SELECT DISTINCT k
FROM
    (VALUES ROW(1, 'a'), ROW(1, 'aa'), ROW(2, 'b')) AS t(k, v1) FULL OUTER JOIN
    (VALUES ROW(1, 'x'), ROW(1, 'xx'), ROW(2, 'y')) AS u(k, v2) USING (k)
ORDER BY k;

-- query 87
-- Inline VALUES FULL OUTER with STRING keys
-- @order_sensitive=true
SELECT * FROM
    (VALUES ROW('apple', 1), ROW('banana', 2)) AS t(name, v1) FULL OUTER JOIN
    (VALUES ROW('banana', 10), ROW('cherry', 20)) AS u(name, v2) USING (name)
ORDER BY name;

-- query 88
-- Persistent + two Inline VALUES: FULL OUTER + LEFT + FULL OUTER chain
-- @order_sensitive=true
SELECT k1, v1, val1, v2, val2 FROM
    ${case_db}.t1 FULL OUTER JOIN
    (VALUES ROW(1, 'V1'), ROW(2, 'V2')) AS v1_t(k1, val1) USING(k1) LEFT JOIN
    ${case_db}.t2 USING(k1) FULL OUTER JOIN
    (VALUES ROW(1, 'V3'), ROW(5, 'V5')) AS v2_t(k1, val2) USING(k1)
ORDER BY k1, v1, val1, v2, val2
LIMIT 20;

-- query 89
-- Derived table (LEFT JOIN) FULL OUTER derived table (RIGHT JOIN)
-- @order_sensitive=true
SELECT k1, k2, v1, v2, v3, v4
FROM (
    SELECT k1, k2, v1, v2
    FROM ${case_db}.t1 LEFT JOIN ${case_db}.t2 USING(k1, k2)
) left_result
FULL OUTER JOIN (
    SELECT k1, k2, v3, v4
    FROM ${case_db}.t3 RIGHT JOIN ${case_db}.t4 USING(k1, k2)
) right_result USING(k1, k2)
ORDER BY k1, k2,
         CASE WHEN v1 IS NULL THEN 1 ELSE 0 END, v1,
         CASE WHEN v2 IS NULL THEN 1 ELSE 0 END, v2,
         CASE WHEN v3 IS NULL THEN 1 ELSE 0 END, v3,
         CASE WHEN v4 IS NULL THEN 1 ELSE 0 END, v4;

-- query 90
-- FULL OUTER USING + arithmetic on USING columns
-- @order_sensitive=true
SELECT k1, k2,
       k1 + k2 as sum_k,
       k1 * k2 as product_k,
       v1, v2
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
WHERE k1 IS NOT NULL AND k2 IS NOT NULL
ORDER BY k1, k2;

-- query 91
-- FULL OUTER USING + string functions on values
-- @order_sensitive=true
SELECT k1, k2,
       CONCAT('K1:', CAST(k1 AS VARCHAR)) as k1_str,
       LENGTH(v1) as len_v1,
       UPPER(v2) as v2_upper
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
WHERE k1 IS NOT NULL
ORDER BY k1, k2;

-- query 92
-- INNER + FULL OUTER + INNER + FULL OUTER (all tables)
-- @order_sensitive=true
SELECT k1, k2, v1, v2, v3, v4
FROM ${case_db}.t1 INNER JOIN ${case_db}.t2 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
        INNER JOIN ${case_db}.t4 USING(k1, k2)
ORDER BY k1, k2;

-- query 93
-- Three-table FULL OUTER USING + aggregation HAVING with AVG
-- @order_sensitive=true
SELECT k1, COUNT(*) as cnt, AVG(k2) as avg_k2
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1, k2)
        FULL OUTER JOIN ${case_db}.t3 USING(k1, k2)
GROUP BY k1
HAVING k1 > 0 AND AVG(k2) > 10
ORDER BY k1;

-- query 94
-- Four chained joins read the merged column in every clause.
-- @order_sensitive=true
SELECT k1, k1 * 2 AS twice, COUNT(*) AS cnt
FROM ${case_db}.t1 FULL OUTER JOIN ${case_db}.t2 USING(k1)
        FULL OUTER JOIN ${case_db}.t3 USING(k1)
        FULL OUTER JOIN ${case_db}.t4 USING(k1)
        FULL OUTER JOIN (VALUES 3, 100) t5(k1) USING(k1)
WHERE k1 > 0 AND k1 IS NOT NULL
GROUP BY k1
HAVING k1 + 1 > 2
ORDER BY k1 DESC, twice;

-- query 95
-- Each side misses keys and the merged columns have different types.
-- @order_sensitive=true
SELECT *, k + 1 AS next_k, typeof(k) AS k_type
FROM (VALUES (SMALLINT '1', 'a'), (SMALLINT '2', 'b')) l(k, x)
FULL JOIN (VALUES (BIGINT '2', 'c'), (BIGINT '3', 'd')) r(k, y) USING (k)
FULL JOIN (VALUES (DECIMAL '3.5', 'e'), (DECIMAL '1.0', 'f')) s(k, z) USING (k)
ORDER BY k;

-- query 96
-- @order_sensitive=true
SELECT *, typeof(k) AS k_type
FROM (VALUES (SMALLINT '1', 'a'), (SMALLINT '2', 'b')) l(k, x)
RIGHT JOIN (VALUES (BIGINT '2', 'c'), (BIGINT '3', 'd')) r(k, y) USING (k)
LEFT JOIN (VALUES (3, 'e')) s(k, z) USING (k)
ORDER BY k;

-- query 97
-- Nested subqueries read the merged column.
-- @order_sensitive=true
SELECT k, (SELECT max(m.v) FROM (VALUES (1, 10), (3, 30)) m(j, v) WHERE m.j = k) AS v
FROM (VALUES 1, 2) l(k) FULL JOIN (VALUES 2, 3) r(k) USING (k)
WHERE k IN (SELECT k FROM (VALUES 1) a(k) FULL JOIN (VALUES 3) b(k) USING (k)
            WHERE EXISTS (SELECT 1 FROM (VALUES 1, 3) c(j) WHERE c.j = k))
ORDER BY k;

-- query 98
-- @non_trino=Trino fails with QUERY_EXCEEDED_COMPILER_LIMIT.
-- Forty joins and 1,600 references.
-- @order_sensitive=true
SELECT k
FROM (VALUES 0) t0(k)
  FULL JOIN (VALUES 1) t1(k) USING (k)
  FULL JOIN (VALUES 2) t2(k) USING (k)
  FULL JOIN (VALUES 3) t3(k) USING (k)
  FULL JOIN (VALUES 4) t4(k) USING (k)
  FULL JOIN (VALUES 0) t5(k) USING (k)
  FULL JOIN (VALUES 1) t6(k) USING (k)
  FULL JOIN (VALUES 2) t7(k) USING (k)
  FULL JOIN (VALUES 3) t8(k) USING (k)
  FULL JOIN (VALUES 4) t9(k) USING (k)
  FULL JOIN (VALUES 0) t10(k) USING (k)
  FULL JOIN (VALUES 1) t11(k) USING (k)
  FULL JOIN (VALUES 2) t12(k) USING (k)
  FULL JOIN (VALUES 3) t13(k) USING (k)
  FULL JOIN (VALUES 4) t14(k) USING (k)
  FULL JOIN (VALUES 0) t15(k) USING (k)
  FULL JOIN (VALUES 1) t16(k) USING (k)
  FULL JOIN (VALUES 2) t17(k) USING (k)
  FULL JOIN (VALUES 3) t18(k) USING (k)
  FULL JOIN (VALUES 4) t19(k) USING (k)
  FULL JOIN (VALUES 0) t20(k) USING (k)
  FULL JOIN (VALUES 1) t21(k) USING (k)
  FULL JOIN (VALUES 2) t22(k) USING (k)
  FULL JOIN (VALUES 3) t23(k) USING (k)
  FULL JOIN (VALUES 4) t24(k) USING (k)
  FULL JOIN (VALUES 0) t25(k) USING (k)
  FULL JOIN (VALUES 1) t26(k) USING (k)
  FULL JOIN (VALUES 2) t27(k) USING (k)
  FULL JOIN (VALUES 3) t28(k) USING (k)
  FULL JOIN (VALUES 4) t29(k) USING (k)
  FULL JOIN (VALUES 0) t30(k) USING (k)
  FULL JOIN (VALUES 1) t31(k) USING (k)
  FULL JOIN (VALUES 2) t32(k) USING (k)
  FULL JOIN (VALUES 3) t33(k) USING (k)
  FULL JOIN (VALUES 4) t34(k) USING (k)
  FULL JOIN (VALUES 0) t35(k) USING (k)
  FULL JOIN (VALUES 1) t36(k) USING (k)
  FULL JOIN (VALUES 2) t37(k) USING (k)
  FULL JOIN (VALUES 3) t38(k) USING (k)
  FULL JOIN (VALUES 4) t39(k) USING (k)
  FULL JOIN (VALUES 0) t40(k) USING (k)
WHERE k <> 1000 AND k <> 1001 AND k <> 1002 AND k <> 1003 AND k <> 1004 AND k <> 1005 AND k <> 1006 AND k <> 1007 AND k <> 1008 AND k <> 1009 AND k <> 1010 AND k <> 1011 AND k <> 1012 AND k <> 1013 AND k <> 1014 AND k <> 1015 AND k <> 1016 AND k <> 1017 AND k <> 1018 AND k <> 1019
  AND k <> 1020 AND k <> 1021 AND k <> 1022 AND k <> 1023 AND k <> 1024 AND k <> 1025 AND k <> 1026 AND k <> 1027 AND k <> 1028 AND k <> 1029 AND k <> 1030 AND k <> 1031 AND k <> 1032 AND k <> 1033 AND k <> 1034 AND k <> 1035 AND k <> 1036 AND k <> 1037 AND k <> 1038 AND k <> 1039
  AND k <> 1040 AND k <> 1041 AND k <> 1042 AND k <> 1043 AND k <> 1044 AND k <> 1045 AND k <> 1046 AND k <> 1047 AND k <> 1048 AND k <> 1049 AND k <> 1050 AND k <> 1051 AND k <> 1052 AND k <> 1053 AND k <> 1054 AND k <> 1055 AND k <> 1056 AND k <> 1057 AND k <> 1058 AND k <> 1059
  AND k <> 1060 AND k <> 1061 AND k <> 1062 AND k <> 1063 AND k <> 1064 AND k <> 1065 AND k <> 1066 AND k <> 1067 AND k <> 1068 AND k <> 1069 AND k <> 1070 AND k <> 1071 AND k <> 1072 AND k <> 1073 AND k <> 1074 AND k <> 1075 AND k <> 1076 AND k <> 1077 AND k <> 1078 AND k <> 1079
  AND k <> 1080 AND k <> 1081 AND k <> 1082 AND k <> 1083 AND k <> 1084 AND k <> 1085 AND k <> 1086 AND k <> 1087 AND k <> 1088 AND k <> 1089 AND k <> 1090 AND k <> 1091 AND k <> 1092 AND k <> 1093 AND k <> 1094 AND k <> 1095 AND k <> 1096 AND k <> 1097 AND k <> 1098 AND k <> 1099
  AND k <> 1100 AND k <> 1101 AND k <> 1102 AND k <> 1103 AND k <> 1104 AND k <> 1105 AND k <> 1106 AND k <> 1107 AND k <> 1108 AND k <> 1109 AND k <> 1110 AND k <> 1111 AND k <> 1112 AND k <> 1113 AND k <> 1114 AND k <> 1115 AND k <> 1116 AND k <> 1117 AND k <> 1118 AND k <> 1119
  AND k <> 1120 AND k <> 1121 AND k <> 1122 AND k <> 1123 AND k <> 1124 AND k <> 1125 AND k <> 1126 AND k <> 1127 AND k <> 1128 AND k <> 1129 AND k <> 1130 AND k <> 1131 AND k <> 1132 AND k <> 1133 AND k <> 1134 AND k <> 1135 AND k <> 1136 AND k <> 1137 AND k <> 1138 AND k <> 1139
  AND k <> 1140 AND k <> 1141 AND k <> 1142 AND k <> 1143 AND k <> 1144 AND k <> 1145 AND k <> 1146 AND k <> 1147 AND k <> 1148 AND k <> 1149 AND k <> 1150 AND k <> 1151 AND k <> 1152 AND k <> 1153 AND k <> 1154 AND k <> 1155 AND k <> 1156 AND k <> 1157 AND k <> 1158 AND k <> 1159
  AND k <> 1160 AND k <> 1161 AND k <> 1162 AND k <> 1163 AND k <> 1164 AND k <> 1165 AND k <> 1166 AND k <> 1167 AND k <> 1168 AND k <> 1169 AND k <> 1170 AND k <> 1171 AND k <> 1172 AND k <> 1173 AND k <> 1174 AND k <> 1175 AND k <> 1176 AND k <> 1177 AND k <> 1178 AND k <> 1179
  AND k <> 1180 AND k <> 1181 AND k <> 1182 AND k <> 1183 AND k <> 1184 AND k <> 1185 AND k <> 1186 AND k <> 1187 AND k <> 1188 AND k <> 1189 AND k <> 1190 AND k <> 1191 AND k <> 1192 AND k <> 1193 AND k <> 1194 AND k <> 1195 AND k <> 1196 AND k <> 1197 AND k <> 1198 AND k <> 1199
  AND k <> 1200 AND k <> 1201 AND k <> 1202 AND k <> 1203 AND k <> 1204 AND k <> 1205 AND k <> 1206 AND k <> 1207 AND k <> 1208 AND k <> 1209 AND k <> 1210 AND k <> 1211 AND k <> 1212 AND k <> 1213 AND k <> 1214 AND k <> 1215 AND k <> 1216 AND k <> 1217 AND k <> 1218 AND k <> 1219
  AND k <> 1220 AND k <> 1221 AND k <> 1222 AND k <> 1223 AND k <> 1224 AND k <> 1225 AND k <> 1226 AND k <> 1227 AND k <> 1228 AND k <> 1229 AND k <> 1230 AND k <> 1231 AND k <> 1232 AND k <> 1233 AND k <> 1234 AND k <> 1235 AND k <> 1236 AND k <> 1237 AND k <> 1238 AND k <> 1239
  AND k <> 1240 AND k <> 1241 AND k <> 1242 AND k <> 1243 AND k <> 1244 AND k <> 1245 AND k <> 1246 AND k <> 1247 AND k <> 1248 AND k <> 1249 AND k <> 1250 AND k <> 1251 AND k <> 1252 AND k <> 1253 AND k <> 1254 AND k <> 1255 AND k <> 1256 AND k <> 1257 AND k <> 1258 AND k <> 1259
  AND k <> 1260 AND k <> 1261 AND k <> 1262 AND k <> 1263 AND k <> 1264 AND k <> 1265 AND k <> 1266 AND k <> 1267 AND k <> 1268 AND k <> 1269 AND k <> 1270 AND k <> 1271 AND k <> 1272 AND k <> 1273 AND k <> 1274 AND k <> 1275 AND k <> 1276 AND k <> 1277 AND k <> 1278 AND k <> 1279
  AND k <> 1280 AND k <> 1281 AND k <> 1282 AND k <> 1283 AND k <> 1284 AND k <> 1285 AND k <> 1286 AND k <> 1287 AND k <> 1288 AND k <> 1289 AND k <> 1290 AND k <> 1291 AND k <> 1292 AND k <> 1293 AND k <> 1294 AND k <> 1295 AND k <> 1296 AND k <> 1297 AND k <> 1298 AND k <> 1299
  AND k <> 1300 AND k <> 1301 AND k <> 1302 AND k <> 1303 AND k <> 1304 AND k <> 1305 AND k <> 1306 AND k <> 1307 AND k <> 1308 AND k <> 1309 AND k <> 1310 AND k <> 1311 AND k <> 1312 AND k <> 1313 AND k <> 1314 AND k <> 1315 AND k <> 1316 AND k <> 1317 AND k <> 1318 AND k <> 1319
  AND k <> 1320 AND k <> 1321 AND k <> 1322 AND k <> 1323 AND k <> 1324 AND k <> 1325 AND k <> 1326 AND k <> 1327 AND k <> 1328 AND k <> 1329 AND k <> 1330 AND k <> 1331 AND k <> 1332 AND k <> 1333 AND k <> 1334 AND k <> 1335 AND k <> 1336 AND k <> 1337 AND k <> 1338 AND k <> 1339
  AND k <> 1340 AND k <> 1341 AND k <> 1342 AND k <> 1343 AND k <> 1344 AND k <> 1345 AND k <> 1346 AND k <> 1347 AND k <> 1348 AND k <> 1349 AND k <> 1350 AND k <> 1351 AND k <> 1352 AND k <> 1353 AND k <> 1354 AND k <> 1355 AND k <> 1356 AND k <> 1357 AND k <> 1358 AND k <> 1359
  AND k <> 1360 AND k <> 1361 AND k <> 1362 AND k <> 1363 AND k <> 1364 AND k <> 1365 AND k <> 1366 AND k <> 1367 AND k <> 1368 AND k <> 1369 AND k <> 1370 AND k <> 1371 AND k <> 1372 AND k <> 1373 AND k <> 1374 AND k <> 1375 AND k <> 1376 AND k <> 1377 AND k <> 1378 AND k <> 1379
  AND k <> 1380 AND k <> 1381 AND k <> 1382 AND k <> 1383 AND k <> 1384 AND k <> 1385 AND k <> 1386 AND k <> 1387 AND k <> 1388 AND k <> 1389 AND k <> 1390 AND k <> 1391 AND k <> 1392 AND k <> 1393 AND k <> 1394 AND k <> 1395 AND k <> 1396 AND k <> 1397 AND k <> 1398 AND k <> 1399
  AND k <> 1400 AND k <> 1401 AND k <> 1402 AND k <> 1403 AND k <> 1404 AND k <> 1405 AND k <> 1406 AND k <> 1407 AND k <> 1408 AND k <> 1409 AND k <> 1410 AND k <> 1411 AND k <> 1412 AND k <> 1413 AND k <> 1414 AND k <> 1415 AND k <> 1416 AND k <> 1417 AND k <> 1418 AND k <> 1419
  AND k <> 1420 AND k <> 1421 AND k <> 1422 AND k <> 1423 AND k <> 1424 AND k <> 1425 AND k <> 1426 AND k <> 1427 AND k <> 1428 AND k <> 1429 AND k <> 1430 AND k <> 1431 AND k <> 1432 AND k <> 1433 AND k <> 1434 AND k <> 1435 AND k <> 1436 AND k <> 1437 AND k <> 1438 AND k <> 1439
  AND k <> 1440 AND k <> 1441 AND k <> 1442 AND k <> 1443 AND k <> 1444 AND k <> 1445 AND k <> 1446 AND k <> 1447 AND k <> 1448 AND k <> 1449 AND k <> 1450 AND k <> 1451 AND k <> 1452 AND k <> 1453 AND k <> 1454 AND k <> 1455 AND k <> 1456 AND k <> 1457 AND k <> 1458 AND k <> 1459
  AND k <> 1460 AND k <> 1461 AND k <> 1462 AND k <> 1463 AND k <> 1464 AND k <> 1465 AND k <> 1466 AND k <> 1467 AND k <> 1468 AND k <> 1469 AND k <> 1470 AND k <> 1471 AND k <> 1472 AND k <> 1473 AND k <> 1474 AND k <> 1475 AND k <> 1476 AND k <> 1477 AND k <> 1478 AND k <> 1479
  AND k <> 1480 AND k <> 1481 AND k <> 1482 AND k <> 1483 AND k <> 1484 AND k <> 1485 AND k <> 1486 AND k <> 1487 AND k <> 1488 AND k <> 1489 AND k <> 1490 AND k <> 1491 AND k <> 1492 AND k <> 1493 AND k <> 1494 AND k <> 1495 AND k <> 1496 AND k <> 1497 AND k <> 1498 AND k <> 1499
  AND k <> 1500 AND k <> 1501 AND k <> 1502 AND k <> 1503 AND k <> 1504 AND k <> 1505 AND k <> 1506 AND k <> 1507 AND k <> 1508 AND k <> 1509 AND k <> 1510 AND k <> 1511 AND k <> 1512 AND k <> 1513 AND k <> 1514 AND k <> 1515 AND k <> 1516 AND k <> 1517 AND k <> 1518 AND k <> 1519
  AND k <> 1520 AND k <> 1521 AND k <> 1522 AND k <> 1523 AND k <> 1524 AND k <> 1525 AND k <> 1526 AND k <> 1527 AND k <> 1528 AND k <> 1529 AND k <> 1530 AND k <> 1531 AND k <> 1532 AND k <> 1533 AND k <> 1534 AND k <> 1535 AND k <> 1536 AND k <> 1537 AND k <> 1538 AND k <> 1539
  AND k <> 1540 AND k <> 1541 AND k <> 1542 AND k <> 1543 AND k <> 1544 AND k <> 1545 AND k <> 1546 AND k <> 1547 AND k <> 1548 AND k <> 1549 AND k <> 1550 AND k <> 1551 AND k <> 1552 AND k <> 1553 AND k <> 1554 AND k <> 1555 AND k <> 1556 AND k <> 1557 AND k <> 1558 AND k <> 1559
  AND k <> 1560 AND k <> 1561 AND k <> 1562 AND k <> 1563 AND k <> 1564 AND k <> 1565 AND k <> 1566 AND k <> 1567 AND k <> 1568 AND k <> 1569 AND k <> 1570 AND k <> 1571 AND k <> 1572 AND k <> 1573 AND k <> 1574 AND k <> 1575 AND k <> 1576 AND k <> 1577 AND k <> 1578 AND k <> 1579
  AND k <> 1580 AND k <> 1581 AND k <> 1582 AND k <> 1583 AND k <> 1584 AND k <> 1585 AND k <> 1586 AND k <> 1587 AND k <> 1588 AND k <> 1589 AND k <> 1590 AND k <> 1591 AND k <> 1592 AND k <> 1593 AND k <> 1594 AND k <> 1595 AND k <> 1596 AND k <> 1597 AND k <> 1598 AND k <> 1599
  AND k <> 1600 AND k <> 1601 AND k <> 1602 AND k <> 1603 AND k <> 1604 AND k <> 1605 AND k <> 1606 AND k <> 1607 AND k <> 1608 AND k <> 1609 AND k <> 1610 AND k <> 1611 AND k <> 1612 AND k <> 1613 AND k <> 1614 AND k <> 1615 AND k <> 1616 AND k <> 1617 AND k <> 1618 AND k <> 1619
  AND k <> 1620 AND k <> 1621 AND k <> 1622 AND k <> 1623 AND k <> 1624 AND k <> 1625 AND k <> 1626 AND k <> 1627 AND k <> 1628 AND k <> 1629 AND k <> 1630 AND k <> 1631 AND k <> 1632 AND k <> 1633 AND k <> 1634 AND k <> 1635 AND k <> 1636 AND k <> 1637 AND k <> 1638 AND k <> 1639
  AND k <> 1640 AND k <> 1641 AND k <> 1642 AND k <> 1643 AND k <> 1644 AND k <> 1645 AND k <> 1646 AND k <> 1647 AND k <> 1648 AND k <> 1649 AND k <> 1650 AND k <> 1651 AND k <> 1652 AND k <> 1653 AND k <> 1654 AND k <> 1655 AND k <> 1656 AND k <> 1657 AND k <> 1658 AND k <> 1659
  AND k <> 1660 AND k <> 1661 AND k <> 1662 AND k <> 1663 AND k <> 1664 AND k <> 1665 AND k <> 1666 AND k <> 1667 AND k <> 1668 AND k <> 1669 AND k <> 1670 AND k <> 1671 AND k <> 1672 AND k <> 1673 AND k <> 1674 AND k <> 1675 AND k <> 1676 AND k <> 1677 AND k <> 1678 AND k <> 1679
  AND k <> 1680 AND k <> 1681 AND k <> 1682 AND k <> 1683 AND k <> 1684 AND k <> 1685 AND k <> 1686 AND k <> 1687 AND k <> 1688 AND k <> 1689 AND k <> 1690 AND k <> 1691 AND k <> 1692 AND k <> 1693 AND k <> 1694 AND k <> 1695 AND k <> 1696 AND k <> 1697 AND k <> 1698 AND k <> 1699
  AND k <> 1700 AND k <> 1701 AND k <> 1702 AND k <> 1703 AND k <> 1704 AND k <> 1705 AND k <> 1706 AND k <> 1707 AND k <> 1708 AND k <> 1709 AND k <> 1710 AND k <> 1711 AND k <> 1712 AND k <> 1713 AND k <> 1714 AND k <> 1715 AND k <> 1716 AND k <> 1717 AND k <> 1718 AND k <> 1719
  AND k <> 1720 AND k <> 1721 AND k <> 1722 AND k <> 1723 AND k <> 1724 AND k <> 1725 AND k <> 1726 AND k <> 1727 AND k <> 1728 AND k <> 1729 AND k <> 1730 AND k <> 1731 AND k <> 1732 AND k <> 1733 AND k <> 1734 AND k <> 1735 AND k <> 1736 AND k <> 1737 AND k <> 1738 AND k <> 1739
  AND k <> 1740 AND k <> 1741 AND k <> 1742 AND k <> 1743 AND k <> 1744 AND k <> 1745 AND k <> 1746 AND k <> 1747 AND k <> 1748 AND k <> 1749 AND k <> 1750 AND k <> 1751 AND k <> 1752 AND k <> 1753 AND k <> 1754 AND k <> 1755 AND k <> 1756 AND k <> 1757 AND k <> 1758 AND k <> 1759
  AND k <> 1760 AND k <> 1761 AND k <> 1762 AND k <> 1763 AND k <> 1764 AND k <> 1765 AND k <> 1766 AND k <> 1767 AND k <> 1768 AND k <> 1769 AND k <> 1770 AND k <> 1771 AND k <> 1772 AND k <> 1773 AND k <> 1774 AND k <> 1775 AND k <> 1776 AND k <> 1777 AND k <> 1778 AND k <> 1779
  AND k <> 1780 AND k <> 1781 AND k <> 1782 AND k <> 1783 AND k <> 1784 AND k <> 1785 AND k <> 1786 AND k <> 1787 AND k <> 1788 AND k <> 1789 AND k <> 1790 AND k <> 1791 AND k <> 1792 AND k <> 1793 AND k <> 1794 AND k <> 1795 AND k <> 1796 AND k <> 1797 AND k <> 1798 AND k <> 1799
  AND k <> 1800 AND k <> 1801 AND k <> 1802 AND k <> 1803 AND k <> 1804 AND k <> 1805 AND k <> 1806 AND k <> 1807 AND k <> 1808 AND k <> 1809 AND k <> 1810 AND k <> 1811 AND k <> 1812 AND k <> 1813 AND k <> 1814 AND k <> 1815 AND k <> 1816 AND k <> 1817 AND k <> 1818 AND k <> 1819
  AND k <> 1820 AND k <> 1821 AND k <> 1822 AND k <> 1823 AND k <> 1824 AND k <> 1825 AND k <> 1826 AND k <> 1827 AND k <> 1828 AND k <> 1829 AND k <> 1830 AND k <> 1831 AND k <> 1832 AND k <> 1833 AND k <> 1834 AND k <> 1835 AND k <> 1836 AND k <> 1837 AND k <> 1838 AND k <> 1839
  AND k <> 1840 AND k <> 1841 AND k <> 1842 AND k <> 1843 AND k <> 1844 AND k <> 1845 AND k <> 1846 AND k <> 1847 AND k <> 1848 AND k <> 1849 AND k <> 1850 AND k <> 1851 AND k <> 1852 AND k <> 1853 AND k <> 1854 AND k <> 1855 AND k <> 1856 AND k <> 1857 AND k <> 1858 AND k <> 1859
  AND k <> 1860 AND k <> 1861 AND k <> 1862 AND k <> 1863 AND k <> 1864 AND k <> 1865 AND k <> 1866 AND k <> 1867 AND k <> 1868 AND k <> 1869 AND k <> 1870 AND k <> 1871 AND k <> 1872 AND k <> 1873 AND k <> 1874 AND k <> 1875 AND k <> 1876 AND k <> 1877 AND k <> 1878 AND k <> 1879
  AND k <> 1880 AND k <> 1881 AND k <> 1882 AND k <> 1883 AND k <> 1884 AND k <> 1885 AND k <> 1886 AND k <> 1887 AND k <> 1888 AND k <> 1889 AND k <> 1890 AND k <> 1891 AND k <> 1892 AND k <> 1893 AND k <> 1894 AND k <> 1895 AND k <> 1896 AND k <> 1897 AND k <> 1898 AND k <> 1899
  AND k <> 1900 AND k <> 1901 AND k <> 1902 AND k <> 1903 AND k <> 1904 AND k <> 1905 AND k <> 1906 AND k <> 1907 AND k <> 1908 AND k <> 1909 AND k <> 1910 AND k <> 1911 AND k <> 1912 AND k <> 1913 AND k <> 1914 AND k <> 1915 AND k <> 1916 AND k <> 1917 AND k <> 1918 AND k <> 1919
  AND k <> 1920 AND k <> 1921 AND k <> 1922 AND k <> 1923 AND k <> 1924 AND k <> 1925 AND k <> 1926 AND k <> 1927 AND k <> 1928 AND k <> 1929 AND k <> 1930 AND k <> 1931 AND k <> 1932 AND k <> 1933 AND k <> 1934 AND k <> 1935 AND k <> 1936 AND k <> 1937 AND k <> 1938 AND k <> 1939
  AND k <> 1940 AND k <> 1941 AND k <> 1942 AND k <> 1943 AND k <> 1944 AND k <> 1945 AND k <> 1946 AND k <> 1947 AND k <> 1948 AND k <> 1949 AND k <> 1950 AND k <> 1951 AND k <> 1952 AND k <> 1953 AND k <> 1954 AND k <> 1955 AND k <> 1956 AND k <> 1957 AND k <> 1958 AND k <> 1959
  AND k <> 1960 AND k <> 1961 AND k <> 1962 AND k <> 1963 AND k <> 1964 AND k <> 1965 AND k <> 1966 AND k <> 1967 AND k <> 1968 AND k <> 1969 AND k <> 1970 AND k <> 1971 AND k <> 1972 AND k <> 1973 AND k <> 1974 AND k <> 1975 AND k <> 1976 AND k <> 1977 AND k <> 1978 AND k <> 1979
  AND k <> 1980 AND k <> 1981 AND k <> 1982 AND k <> 1983 AND k <> 1984 AND k <> 1985 AND k <> 1986 AND k <> 1987 AND k <> 1988 AND k <> 1989 AND k <> 1990 AND k <> 1991 AND k <> 1992 AND k <> 1993 AND k <> 1994 AND k <> 1995 AND k <> 1996 AND k <> 1997 AND k <> 1998 AND k <> 1999
  AND k <> 2000 AND k <> 2001 AND k <> 2002 AND k <> 2003 AND k <> 2004 AND k <> 2005 AND k <> 2006 AND k <> 2007 AND k <> 2008 AND k <> 2009 AND k <> 2010 AND k <> 2011 AND k <> 2012 AND k <> 2013 AND k <> 2014 AND k <> 2015 AND k <> 2016 AND k <> 2017 AND k <> 2018 AND k <> 2019
  AND k <> 2020 AND k <> 2021 AND k <> 2022 AND k <> 2023 AND k <> 2024 AND k <> 2025 AND k <> 2026 AND k <> 2027 AND k <> 2028 AND k <> 2029 AND k <> 2030 AND k <> 2031 AND k <> 2032 AND k <> 2033 AND k <> 2034 AND k <> 2035 AND k <> 2036 AND k <> 2037 AND k <> 2038 AND k <> 2039
  AND k <> 2040 AND k <> 2041 AND k <> 2042 AND k <> 2043 AND k <> 2044 AND k <> 2045 AND k <> 2046 AND k <> 2047 AND k <> 2048 AND k <> 2049 AND k <> 2050 AND k <> 2051 AND k <> 2052 AND k <> 2053 AND k <> 2054 AND k <> 2055 AND k <> 2056 AND k <> 2057 AND k <> 2058 AND k <> 2059
  AND k <> 2060 AND k <> 2061 AND k <> 2062 AND k <> 2063 AND k <> 2064 AND k <> 2065 AND k <> 2066 AND k <> 2067 AND k <> 2068 AND k <> 2069 AND k <> 2070 AND k <> 2071 AND k <> 2072 AND k <> 2073 AND k <> 2074 AND k <> 2075 AND k <> 2076 AND k <> 2077 AND k <> 2078 AND k <> 2079
  AND k <> 2080 AND k <> 2081 AND k <> 2082 AND k <> 2083 AND k <> 2084 AND k <> 2085 AND k <> 2086 AND k <> 2087 AND k <> 2088 AND k <> 2089 AND k <> 2090 AND k <> 2091 AND k <> 2092 AND k <> 2093 AND k <> 2094 AND k <> 2095 AND k <> 2096 AND k <> 2097 AND k <> 2098 AND k <> 2099
  AND k <> 2100 AND k <> 2101 AND k <> 2102 AND k <> 2103 AND k <> 2104 AND k <> 2105 AND k <> 2106 AND k <> 2107 AND k <> 2108 AND k <> 2109 AND k <> 2110 AND k <> 2111 AND k <> 2112 AND k <> 2113 AND k <> 2114 AND k <> 2115 AND k <> 2116 AND k <> 2117 AND k <> 2118 AND k <> 2119
  AND k <> 2120 AND k <> 2121 AND k <> 2122 AND k <> 2123 AND k <> 2124 AND k <> 2125 AND k <> 2126 AND k <> 2127 AND k <> 2128 AND k <> 2129 AND k <> 2130 AND k <> 2131 AND k <> 2132 AND k <> 2133 AND k <> 2134 AND k <> 2135 AND k <> 2136 AND k <> 2137 AND k <> 2138 AND k <> 2139
  AND k <> 2140 AND k <> 2141 AND k <> 2142 AND k <> 2143 AND k <> 2144 AND k <> 2145 AND k <> 2146 AND k <> 2147 AND k <> 2148 AND k <> 2149 AND k <> 2150 AND k <> 2151 AND k <> 2152 AND k <> 2153 AND k <> 2154 AND k <> 2155 AND k <> 2156 AND k <> 2157 AND k <> 2158 AND k <> 2159
  AND k <> 2160 AND k <> 2161 AND k <> 2162 AND k <> 2163 AND k <> 2164 AND k <> 2165 AND k <> 2166 AND k <> 2167 AND k <> 2168 AND k <> 2169 AND k <> 2170 AND k <> 2171 AND k <> 2172 AND k <> 2173 AND k <> 2174 AND k <> 2175 AND k <> 2176 AND k <> 2177 AND k <> 2178 AND k <> 2179
  AND k <> 2180 AND k <> 2181 AND k <> 2182 AND k <> 2183 AND k <> 2184 AND k <> 2185 AND k <> 2186 AND k <> 2187 AND k <> 2188 AND k <> 2189 AND k <> 2190 AND k <> 2191 AND k <> 2192 AND k <> 2193 AND k <> 2194 AND k <> 2195 AND k <> 2196 AND k <> 2197 AND k <> 2198 AND k <> 2199
  AND k <> 2200 AND k <> 2201 AND k <> 2202 AND k <> 2203 AND k <> 2204 AND k <> 2205 AND k <> 2206 AND k <> 2207 AND k <> 2208 AND k <> 2209 AND k <> 2210 AND k <> 2211 AND k <> 2212 AND k <> 2213 AND k <> 2214 AND k <> 2215 AND k <> 2216 AND k <> 2217 AND k <> 2218 AND k <> 2219
  AND k <> 2220 AND k <> 2221 AND k <> 2222 AND k <> 2223 AND k <> 2224 AND k <> 2225 AND k <> 2226 AND k <> 2227 AND k <> 2228 AND k <> 2229 AND k <> 2230 AND k <> 2231 AND k <> 2232 AND k <> 2233 AND k <> 2234 AND k <> 2235 AND k <> 2236 AND k <> 2237 AND k <> 2238 AND k <> 2239
  AND k <> 2240 AND k <> 2241 AND k <> 2242 AND k <> 2243 AND k <> 2244 AND k <> 2245 AND k <> 2246 AND k <> 2247 AND k <> 2248 AND k <> 2249 AND k <> 2250 AND k <> 2251 AND k <> 2252 AND k <> 2253 AND k <> 2254 AND k <> 2255 AND k <> 2256 AND k <> 2257 AND k <> 2258 AND k <> 2259
  AND k <> 2260 AND k <> 2261 AND k <> 2262 AND k <> 2263 AND k <> 2264 AND k <> 2265 AND k <> 2266 AND k <> 2267 AND k <> 2268 AND k <> 2269 AND k <> 2270 AND k <> 2271 AND k <> 2272 AND k <> 2273 AND k <> 2274 AND k <> 2275 AND k <> 2276 AND k <> 2277 AND k <> 2278 AND k <> 2279
  AND k <> 2280 AND k <> 2281 AND k <> 2282 AND k <> 2283 AND k <> 2284 AND k <> 2285 AND k <> 2286 AND k <> 2287 AND k <> 2288 AND k <> 2289 AND k <> 2290 AND k <> 2291 AND k <> 2292 AND k <> 2293 AND k <> 2294 AND k <> 2295 AND k <> 2296 AND k <> 2297 AND k <> 2298 AND k <> 2299
  AND k <> 2300 AND k <> 2301 AND k <> 2302 AND k <> 2303 AND k <> 2304 AND k <> 2305 AND k <> 2306 AND k <> 2307 AND k <> 2308 AND k <> 2309 AND k <> 2310 AND k <> 2311 AND k <> 2312 AND k <> 2313 AND k <> 2314 AND k <> 2315 AND k <> 2316 AND k <> 2317 AND k <> 2318 AND k <> 2319
  AND k <> 2320 AND k <> 2321 AND k <> 2322 AND k <> 2323 AND k <> 2324 AND k <> 2325 AND k <> 2326 AND k <> 2327 AND k <> 2328 AND k <> 2329 AND k <> 2330 AND k <> 2331 AND k <> 2332 AND k <> 2333 AND k <> 2334 AND k <> 2335 AND k <> 2336 AND k <> 2337 AND k <> 2338 AND k <> 2339
  AND k <> 2340 AND k <> 2341 AND k <> 2342 AND k <> 2343 AND k <> 2344 AND k <> 2345 AND k <> 2346 AND k <> 2347 AND k <> 2348 AND k <> 2349 AND k <> 2350 AND k <> 2351 AND k <> 2352 AND k <> 2353 AND k <> 2354 AND k <> 2355 AND k <> 2356 AND k <> 2357 AND k <> 2358 AND k <> 2359
  AND k <> 2360 AND k <> 2361 AND k <> 2362 AND k <> 2363 AND k <> 2364 AND k <> 2365 AND k <> 2366 AND k <> 2367 AND k <> 2368 AND k <> 2369 AND k <> 2370 AND k <> 2371 AND k <> 2372 AND k <> 2373 AND k <> 2374 AND k <> 2375 AND k <> 2376 AND k <> 2377 AND k <> 2378 AND k <> 2379
  AND k <> 2380 AND k <> 2381 AND k <> 2382 AND k <> 2383 AND k <> 2384 AND k <> 2385 AND k <> 2386 AND k <> 2387 AND k <> 2388 AND k <> 2389 AND k <> 2390 AND k <> 2391 AND k <> 2392 AND k <> 2393 AND k <> 2394 AND k <> 2395 AND k <> 2396 AND k <> 2397 AND k <> 2398 AND k <> 2399
  AND k <> 2400 AND k <> 2401 AND k <> 2402 AND k <> 2403 AND k <> 2404 AND k <> 2405 AND k <> 2406 AND k <> 2407 AND k <> 2408 AND k <> 2409 AND k <> 2410 AND k <> 2411 AND k <> 2412 AND k <> 2413 AND k <> 2414 AND k <> 2415 AND k <> 2416 AND k <> 2417 AND k <> 2418 AND k <> 2419
  AND k <> 2420 AND k <> 2421 AND k <> 2422 AND k <> 2423 AND k <> 2424 AND k <> 2425 AND k <> 2426 AND k <> 2427 AND k <> 2428 AND k <> 2429 AND k <> 2430 AND k <> 2431 AND k <> 2432 AND k <> 2433 AND k <> 2434 AND k <> 2435 AND k <> 2436 AND k <> 2437 AND k <> 2438 AND k <> 2439
  AND k <> 2440 AND k <> 2441 AND k <> 2442 AND k <> 2443 AND k <> 2444 AND k <> 2445 AND k <> 2446 AND k <> 2447 AND k <> 2448 AND k <> 2449 AND k <> 2450 AND k <> 2451 AND k <> 2452 AND k <> 2453 AND k <> 2454 AND k <> 2455 AND k <> 2456 AND k <> 2457 AND k <> 2458 AND k <> 2459
  AND k <> 2460 AND k <> 2461 AND k <> 2462 AND k <> 2463 AND k <> 2464 AND k <> 2465 AND k <> 2466 AND k <> 2467 AND k <> 2468 AND k <> 2469 AND k <> 2470 AND k <> 2471 AND k <> 2472 AND k <> 2473 AND k <> 2474 AND k <> 2475 AND k <> 2476 AND k <> 2477 AND k <> 2478 AND k <> 2479
  AND k <> 2480 AND k <> 2481 AND k <> 2482 AND k <> 2483 AND k <> 2484 AND k <> 2485 AND k <> 2486 AND k <> 2487 AND k <> 2488 AND k <> 2489 AND k <> 2490 AND k <> 2491 AND k <> 2492 AND k <> 2493 AND k <> 2494 AND k <> 2495 AND k <> 2496 AND k <> 2497 AND k <> 2498 AND k <> 2499
  AND k <> 2500 AND k <> 2501 AND k <> 2502 AND k <> 2503 AND k <> 2504 AND k <> 2505 AND k <> 2506 AND k <> 2507 AND k <> 2508 AND k <> 2509 AND k <> 2510 AND k <> 2511 AND k <> 2512 AND k <> 2513 AND k <> 2514 AND k <> 2515 AND k <> 2516 AND k <> 2517 AND k <> 2518 AND k <> 2519
  AND k <> 2520 AND k <> 2521 AND k <> 2522 AND k <> 2523 AND k <> 2524 AND k <> 2525 AND k <> 2526 AND k <> 2527 AND k <> 2528 AND k <> 2529 AND k <> 2530 AND k <> 2531 AND k <> 2532 AND k <> 2533 AND k <> 2534 AND k <> 2535 AND k <> 2536 AND k <> 2537 AND k <> 2538 AND k <> 2539
  AND k <> 2540 AND k <> 2541 AND k <> 2542 AND k <> 2543 AND k <> 2544 AND k <> 2545 AND k <> 2546 AND k <> 2547 AND k <> 2548 AND k <> 2549 AND k <> 2550 AND k <> 2551 AND k <> 2552 AND k <> 2553 AND k <> 2554 AND k <> 2555 AND k <> 2556 AND k <> 2557 AND k <> 2558 AND k <> 2559
  AND k <> 2560 AND k <> 2561 AND k <> 2562 AND k <> 2563 AND k <> 2564 AND k <> 2565 AND k <> 2566 AND k <> 2567 AND k <> 2568 AND k <> 2569 AND k <> 2570 AND k <> 2571 AND k <> 2572 AND k <> 2573 AND k <> 2574 AND k <> 2575 AND k <> 2576 AND k <> 2577 AND k <> 2578 AND k <> 2579
  AND k <> 2580 AND k <> 2581 AND k <> 2582 AND k <> 2583 AND k <> 2584 AND k <> 2585 AND k <> 2586 AND k <> 2587 AND k <> 2588 AND k <> 2589 AND k <> 2590 AND k <> 2591 AND k <> 2592 AND k <> 2593 AND k <> 2594 AND k <> 2595 AND k <> 2596 AND k <> 2597 AND k <> 2598 AND k <> 2599
ORDER BY k;

-- query 99
-- @skip_result_check=true
DROP SCHEMA IF EXISTS ${case_db} CASCADE;
