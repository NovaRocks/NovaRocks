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
-- 1. Lock in physical ordering reuse for standalone window planning.
-- 2. A child Sort that already provides the required ORDER BY for a
--    non-partitioned window must not be wrapped in another equivalent Sort.
-- 3. By default the unlimited inner ORDER BY is skipped and the window orders
--    its own input. The first two steps keep it.
-- query 1
-- @non_trino=The verbose plan includes NovaRocks fragment placement and driver domains.
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE', skip_redundant_sort = false
SELECT SUM(v) OVER (ORDER BY id NULLS FIRST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_sum
FROM (
    SELECT id, v
    FROM (
        SELECT 2 AS id, 20 AS v
        UNION ALL SELECT 1 AS id, 10 AS v
        UNION ALL SELECT 3 AS id, 30 AS v
    ) t
    ORDER BY id NULLS FIRST
) s;

-- query 2
-- @explain_contains=SORT BY [column_0 ASC NULLS LAST]
-- @explain_contains=SORT BY [column_0 ASC NULLS FIRST]
WITH SESSION skip_redundant_sort = false
SELECT id, sum(v) OVER (ORDER BY id NULLS FIRST ROWS UNBOUNDED PRECEDING) AS running_sum
FROM (SELECT id, v FROM (VALUES (NULL,10),(1,20),(2,30)) t(id,v) ORDER BY id) s
ORDER BY id NULLS FIRST;

-- query 3
-- The single producer preserves its ordering within each destination.
-- @skip_result_check=true
-- @result_contains=LOCAL EXCHANGE
-- @result_contains=HashToLanes H=[
-- @result_contains=scope=PartitionLanes
-- @result_contains=prefix=2, sort=Direct
-- @result_not_contains=lane-input [
-- @result_not_contains=SORT BY [
EXPLAIN WITH SESSION task_concurrency = 4
SELECT rank() OVER (PARTITION BY a ORDER BY b)
FROM (SELECT a,b FROM (VALUES (2,3),(1,1),(1,2)) t(a,b)
      ORDER BY a NULLS FIRST,b LIMIT 100) s;

-- query 4
-- Only the peer suffix is missing from the delivered order.
-- @skip_result_check=true
-- @result_contains=prefix=1, sort=Incremental
-- @result_not_contains=LOCAL EXCHANGE
EXPLAIN WITH SESSION task_concurrency = 1
SELECT rank() OVER (PARTITION BY a ORDER BY b)
FROM (SELECT a,b FROM (VALUES (2,3),(1,1),(1,2)) t(a,b)
      ORDER BY a DESC LIMIT 100) s;

-- query 5
-- @explain_contains=SORT BY [column_0 ASC NULLS FIRST]
-- @explain_not_contains=SORT BY [column_0 ASC NULLS LAST]
SELECT id, sum(v) OVER (ORDER BY id NULLS FIRST ROWS UNBOUNDED PRECEDING) AS running_sum
FROM (SELECT id, v FROM (VALUES (NULL,10),(1,20),(2,30)) t(id,v) ORDER BY id) s
ORDER BY id NULLS FIRST;

-- query 6
-- Both windows read one order. The shorter window still finds its own peers.
-- @explain_contains=SORT BY [column_0 ASC NULLS LAST, column_1 ASC NULLS LAST]
-- @explain_not_contains=SORT BY [column_0 ASC NULLS LAST]
SELECT b, c, rank() OVER (ORDER BY b) AS r, row_number() OVER (ORDER BY b, c) AS n
FROM (VALUES (2, 1), (1, 2), (1, 1), (2, 2)) t(b, c)
ORDER BY b, c;

-- query 7
WITH SESSION distributed_sort = false
SELECT b, c, rank() OVER (ORDER BY b) AS r, row_number() OVER (ORDER BY b, c) AS n
FROM (VALUES (2, 1), (1, 2), (1, 1), (2, 2)) t(b, c)
ORDER BY b, c;

-- query 8
-- A window over the whole relation does not hide the order of its neighbour.
SELECT ts, count(*) OVER () AS total, row_number() OVER (ORDER BY ts) AS n
FROM (VALUES 30, 10, 20) t(ts)
ORDER BY ts;
