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
-- 1. Validate ORDER BY on expressions that are not projected in output.
-- 2. Prevent regressions where hidden sort expressions are mis-evaluated with NULL handling.
-- Test Flow:
-- 1. Create/reset source table.
-- 2. Insert deterministic rows covering NULL and non-NULL operands.
-- 3. Sort by computed distance expression and assert ordered projected ids.
-- 4. Compare an ORDER BY that no reader observes with one that the result or a
--    row count in the same query layer needs.
-- query 1
DROP TABLE IF EXISTS ${case_db}.t_sort_hidden_expression_order;
-- query 2
CREATE TABLE ${case_db}.t_sort_hidden_expression_order (
  id INT,
  base INT,
  delta INT
) WITH (format_version = 3);
-- query 3
INSERT INTO ${case_db}.t_sort_hidden_expression_order VALUES
  ROW(1, 10, 1),
  ROW(2, 8, NULL),
  ROW(3, 5, 5),
  ROW(4, NULL, 2),
  ROW(5, 7, 9);
-- query 4
SELECT id
FROM ${case_db}.t_sort_hidden_expression_order
ORDER BY ABS(COALESCE(base, 0) - COALESCE(delta, 0)) ASC, id DESC
LIMIT 5;

-- query 5
SELECT element_at(m,1) AS carried
FROM (VALUES (2,MAP(ARRAY[1],ARRAY[9])), (1,MAP(ARRAY[1],ARRAY[8]))) t(k,m)
ORDER BY k + 1;

-- query 6
SELECT x, dense_rank() OVER (ORDER BY x) AS r FROM (VALUES NULL,1) t(x) ORDER BY x;

-- query 7
-- The derived table has no row count, so its order is not computed.
-- @order_sensitive=false
-- @explain_not_contains=SORT BY
SELECT id
FROM (SELECT id FROM ${case_db}.t_sort_hidden_expression_order
      ORDER BY ABS(COALESCE(base, 0) - COALESCE(delta, 0)), id DESC) s;

-- query 8
-- @order_sensitive=false
-- @explain_contains=SORT BY
WITH SESSION skip_redundant_sort = false
SELECT id
FROM (SELECT id FROM ${case_db}.t_sort_hidden_expression_order
      ORDER BY ABS(COALESCE(base, 0) - COALESCE(delta, 0)), id DESC) s;

-- query 9
-- A parenthesized query is a layer below the statement result.
-- @order_sensitive=false
-- @explain_not_contains=SORT BY
(SELECT id, base FROM ${case_db}.t_sort_hidden_expression_order ORDER BY base, id);

-- query 10
-- The row count of the same layer needs the order.
-- @order_sensitive=false
-- @explain_contains=TOP-N
SELECT id
FROM (SELECT id FROM ${case_db}.t_sort_hidden_expression_order
      ORDER BY ABS(COALESCE(base, 0) - COALESCE(delta, 0)), id DESC LIMIT 2) s;

-- query 11
-- The outer order still decides the result.
SELECT id, base
FROM (SELECT id, base FROM ${case_db}.t_sort_hidden_expression_order ORDER BY delta) s
ORDER BY base DESC NULLS LAST, id;

-- query 12
-- The skipped order still makes its query a global aggregation.
SELECT count(*) AS n
FROM (SELECT 1 FROM (VALUES 1, 2) t(x) ORDER BY count(*)) q;

-- query 13
WITH SESSION skip_redundant_sort = false
SELECT count(*) AS n
FROM (SELECT 1 FROM (VALUES 1, 2) t(x) ORDER BY count(*)) q;

-- query 14
-- OFFSET 0 skips no row, and its layer keeps the order.
SELECT x FROM (VALUES 3, 1, 2) t(x) ORDER BY x OFFSET 0;
