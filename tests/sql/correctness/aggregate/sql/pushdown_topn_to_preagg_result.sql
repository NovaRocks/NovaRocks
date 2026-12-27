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
-- 1. Preserve all contributions for the returned complete grouping keys.
-- 2. Compare normal SplitTopN with a single-stage Rows budget. The independent
--    union-all sums are a=26, b=12, c=14 for both plans.

CREATE TABLE ${case_db}.t_pushdown_topn_preagg_result (
    city VARCHAR(16),
    sales INT
) WITH (format_version = 3);

INSERT INTO ${case_db}.t_pushdown_topn_preagg_result VALUES
    ROW('a', 1),
    ROW('a', 2),
    ROW('a', 10),
    ROW('b', 5),
    ROW('b', 1),
    ROW('c', 3),
    ROW('c', 4),
    ROW('d', 9),
    ROW('d', 2),
    ROW('e', 7),
    ROW('e', 1),
    ROW('f', 8);

ANALYZE ${case_db}.t_pushdown_topn_preagg_result;

SET SESSION novarocks_disable_optimizer_rules = '';

SELECT city, SUM(sales) AS total_sales
FROM (
    SELECT city, sales FROM ${case_db}.t_pushdown_topn_preagg_result
    UNION ALL
    SELECT city, sales FROM ${case_db}.t_pushdown_topn_preagg_result
) o
GROUP BY city
ORDER BY city
LIMIT 3;

SET SESSION novarocks_disable_optimizer_rules = 'SplitTopN';

SELECT city, SUM(sales) AS total_sales
FROM (
    SELECT city, sales FROM ${case_db}.t_pushdown_topn_preagg_result
    UNION ALL
    SELECT city, sales FROM ${case_db}.t_pushdown_topn_preagg_result
) o
GROUP BY city
ORDER BY city
LIMIT 3;

SET SESSION novarocks_disable_optimizer_rules = '';

-- Expose the two calls in reverse order below the final projection.
CREATE TABLE ${case_db}.preagg_pairs (a INT, b INT) WITH (format_version = 3);
INSERT INTO ${case_db}.preagg_pairs VALUES ROW(1, 10), ROW(2, 20);

SELECT total_a, total_b
FROM (SELECT SUM(b) AS total_b, SUM(a) AS total_a FROM ${case_db}.preagg_pairs) totals;

INSERT INTO ${case_db}.preagg_pairs VALUES ROW(1, 11), ROW(1, NULL), ROW(1, -3);

-- Group 1 has four rows across both branches. Its non-null inputs sum
-- to 10 + 11 - 3, irrespective of the number of local partial states.
SELECT a, COUNT(*) AS n, SUM(b) AS total
FROM (
    SELECT a, b FROM ${case_db}.preagg_pairs WHERE b <= 10 OR b IS NULL
    UNION ALL
    SELECT a, b FROM ${case_db}.preagg_pairs WHERE b > 10
) contributions
GROUP BY a
ORDER BY a ASC NULLS LAST LIMIT 1;

SET SESSION novarocks_disable_optimizer_rules = 'PushDownTopNToPreAgg';

SELECT a, COUNT(*) AS n, SUM(b) AS total
FROM (
    SELECT a, b FROM ${case_db}.preagg_pairs WHERE b <= 10 OR b IS NULL
    UNION ALL
    SELECT a, b FROM ${case_db}.preagg_pairs WHERE b > 10
) contributions
GROUP BY a
ORDER BY a ASC NULLS LAST LIMIT 1;

SET SESSION novarocks_disable_optimizer_rules = '';

SELECT a, SUM(b) FILTER (WHERE b > 0) AS positive_total,
       COUNT(DISTINCT b) AS distinct_values, COUNT(*) AS n
FROM ${case_db}.preagg_pairs
GROUP BY a ORDER BY a;

-- Distinct pairs can collapse when both aliases read a.
WITH pairs(a, b) AS (VALUES (1, 1), (1, 2), (2, 1))
SELECT DISTINCT a AS x, a AS y
FROM (SELECT DISTINCT a, b FROM pairs) unique_pairs
ORDER BY x, y LIMIT 2;

-- Each side contributes a single copy of key 1. The union contains two.
SELECT DISTINCT a
FROM (
    SELECT DISTINCT a FROM ${case_db}.preagg_pairs WHERE b <= 10
    UNION ALL
    SELECT DISTINCT a FROM ${case_db}.preagg_pairs WHERE b > 10
) branch_keys
ORDER BY a LIMIT 2;
