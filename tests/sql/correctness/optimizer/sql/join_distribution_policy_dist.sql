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

CREATE TABLE ${case_db}.a (k BIGINT, v BIGINT);
CREATE TABLE ${case_db}.b (k BIGINT, w BIGINT);
INSERT INTO ${case_db}.a VALUES (1, 10), (2, 20), (NULL, 30);
INSERT INTO ${case_db}.b VALUES (1, 100), (1, 101), (3, 300), (NULL, 400);

-- A zero automatic limit distinguishes forced and required broadcasts.
SET SESSION join_max_broadcast_table_size = '0B';

SET SESSION join_distribution_type = 'BROADCAST';

-- @explain_contains=HASH JOIN (BROADCAST, INNER
-- @explain_contains=bcast_verdict=forced
SELECT a.k AS ak, a.v, b.k AS bk, b.w
FROM ${case_db}.a a INNER JOIN ${case_db}.b b ON a.k = b.k
ORDER BY a.v NULLS LAST, b.w NULLS LAST;

-- @explain_contains=HASH JOIN (BROADCAST, LEFT OUTER
-- @explain_contains=bcast_verdict=forced
SELECT a.k AS ak, a.v, b.k AS bk, b.w
FROM ${case_db}.a a LEFT JOIN ${case_db}.b b ON a.k = b.k
ORDER BY a.v NULLS LAST, b.w NULLS LAST;

-- Commuting the right join permits building the left input.
-- @explain_contains=HASH JOIN (BROADCAST, LEFT OUTER
-- @explain_contains=bcast_verdict=forced
SELECT a.k AS ak, a.v, b.k AS bk, b.w
FROM ${case_db}.a a RIGHT JOIN ${case_db}.b b ON a.k = b.k
ORDER BY a.v NULLS LAST, b.w NULLS LAST;

-- @explain_contains=HASH JOIN (PARTITIONED, FULL OUTER
SELECT a.k AS ak, a.v, b.k AS bk, b.w
FROM ${case_db}.a a FULL JOIN ${case_db}.b b ON a.k = b.k
ORDER BY a.v NULLS LAST, b.w NULLS LAST;

-- @explain_contains=HASH JOIN (BROADCAST, LEFT SEMI
-- @explain_contains=bcast_verdict=forced
SELECT a.k, a.v FROM ${case_db}.a a
WHERE EXISTS (SELECT 1 FROM ${case_db}.b b WHERE b.k = a.k)
ORDER BY a.v;

-- @explain_contains=HASH JOIN (BROADCAST, LEFT ANTI
-- @explain_contains=bcast_verdict=forced
SELECT a.k, a.v FROM ${case_db}.a a
WHERE NOT EXISTS (SELECT 1 FROM ${case_db}.b b WHERE b.k = a.k)
ORDER BY a.v;

-- @explain_contains=HASH JOIN (BROADCAST, LEFT OUTER
-- @explain_contains=bcast_verdict=forced
SELECT a.k, a.v FROM ${case_db}.a a
WHERE a.k IN (SELECT b.k FROM ${case_db}.b b) OR a.v = 20
ORDER BY a.v;

-- @explain_contains=HASH JOIN (BROADCAST, NULL AWARE LEFT ANTI
-- @explain_contains=bcast_verdict=required
SELECT a.k, a.v FROM ${case_db}.a a
WHERE a.k NOT IN (SELECT b.k FROM ${case_db}.b b WHERE b.k IS NOT NULL)
ORDER BY a.v;

SET SESSION join_distribution_type = 'PARTITIONED';

-- @explain_contains=HASH JOIN (PARTITIONED, INNER
SELECT a.k AS ak, a.v, b.k AS bk, b.w
FROM ${case_db}.a a INNER JOIN ${case_db}.b b ON a.k = b.k
ORDER BY a.v NULLS LAST, b.w NULLS LAST;

-- @explain_contains=HASH JOIN (PARTITIONED, LEFT OUTER
SELECT a.k AS ak, a.v, b.k AS bk, b.w
FROM ${case_db}.a a LEFT JOIN ${case_db}.b b ON a.k = b.k
ORDER BY a.v NULLS LAST, b.w NULLS LAST;

-- @explain_contains=HASH JOIN (PARTITIONED, RIGHT OUTER
SELECT a.k AS ak, a.v, b.k AS bk, b.w
FROM ${case_db}.a a RIGHT JOIN ${case_db}.b b ON a.k = b.k
ORDER BY a.v NULLS LAST, b.w NULLS LAST;

-- @explain_contains=HASH JOIN (PARTITIONED, FULL OUTER
SELECT a.k AS ak, a.v, b.k AS bk, b.w
FROM ${case_db}.a a FULL JOIN ${case_db}.b b ON a.k = b.k
ORDER BY a.v NULLS LAST, b.w NULLS LAST;

-- @explain_contains=HASH JOIN (PARTITIONED, LEFT SEMI
SELECT a.k, a.v FROM ${case_db}.a a
WHERE EXISTS (SELECT 1 FROM ${case_db}.b b WHERE b.k = a.k)
ORDER BY a.v;

-- @explain_contains=HASH JOIN (PARTITIONED, LEFT ANTI
SELECT a.k, a.v FROM ${case_db}.a a
WHERE NOT EXISTS (SELECT 1 FROM ${case_db}.b b WHERE b.k = a.k)
ORDER BY a.v;

-- Mark joins have no partitioned implementation. The zero limit leaves singleton.
-- @explain_contains=HASH JOIN (PARTITIONED, LEFT OUTER
SELECT a.k, a.v FROM ${case_db}.a a
WHERE a.k IN (SELECT b.k FROM ${case_db}.b b) OR a.v = 20
ORDER BY a.v;

-- @explain_contains=HASH JOIN (BROADCAST, NULL AWARE LEFT ANTI
-- @explain_contains=bcast_verdict=required
SELECT a.k, a.v FROM ${case_db}.a a
WHERE a.k NOT IN (SELECT b.k FROM ${case_db}.b b WHERE b.k IS NOT NULL)
ORDER BY a.v;

-- Override the partitioned session for one statement.
-- @explain_contains=HASH JOIN (BROADCAST, INNER
-- @explain_contains=bcast_verdict=forced
WITH SESSION join_distribution_type = 'BROADCAST'
SELECT a.k AS ak, a.v, b.k AS bk, b.w
FROM ${case_db}.a a INNER JOIN ${case_db}.b b ON a.k = b.k
ORDER BY a.v NULLS LAST, b.w NULLS LAST;

-- @explain_contains=HASH JOIN (PARTITIONED, INNER
SELECT a.k AS ak, a.v, b.k AS bk, b.w
FROM ${case_db}.a a INNER JOIN ${case_db}.b b ON a.k = b.k
ORDER BY a.v NULLS LAST, b.w NULLS LAST;

-- @expect_update_count=NULL
RESET SESSION join_distribution_type;
-- @expect_update_count=NULL
RESET SESSION join_max_broadcast_table_size;

-- @explain_contains=HASH JOIN (BROADCAST, INNER
-- @explain_contains=bcast_verdict=feasible
SELECT a.k AS ak, a.v, b.k AS bk, b.w
FROM ${case_db}.a a INNER JOIN ${case_db}.b b ON a.k = b.k
ORDER BY a.v NULLS LAST, b.w NULLS LAST;

-- The worker count changes costs while the query still runs on the real workers.
SET SESSION cost_estimation_worker_count = 16;

-- @skip_result_check=true
-- @result_contains=HASH JOIN (BROADCAST, INNER
-- @result_contains=verdict=feasible, policy=AUTOMATIC
-- @result_contains=costing_workers=16]
EXPLAIN WITH SESSION novarocks_explain_detail = 'COSTS'
SELECT a.k AS ak, a.v, b.k AS bk, b.w
FROM ${case_db}.a a INNER JOIN ${case_db}.b b ON a.k = b.k
ORDER BY a.v NULLS LAST, b.w NULLS LAST;

-- @explain_contains=HASH JOIN (BROADCAST, INNER
-- @explain_contains=bcast_verdict=feasible
SELECT a.k AS ak, a.v, b.k AS bk, b.w
FROM ${case_db}.a a INNER JOIN ${case_db}.b b ON a.k = b.k
ORDER BY a.v NULLS LAST, b.w NULLS LAST;

SET SESSION query_max_memory_per_node = '64MB';

-- @explain_contains=HASH JOIN (BROADCAST, INNER
-- @explain_contains=bcast_verdict=feasible
SELECT a.k AS ak, a.v, b.k AS bk, b.w
FROM ${case_db}.a a INNER JOIN ${case_db}.b b ON a.k = b.k
ORDER BY a.v NULLS LAST, b.w NULLS LAST;

-- Scalar IN under OR uses an outer join with null markers. JSON membership
-- exercises the dedicated mark join with the same values and null cases.
SET SESSION join_max_broadcast_table_size = '0B';
SET SESSION join_distribution_type = 'BROADCAST';
-- @explain_contains=HASH JOIN (BROADCAST, NULL AWARE LEFT MARK
-- @explain_contains=bcast_verdict=forced
SELECT a.k, a.v FROM ${case_db}.a a
WHERE json_parse(CAST(a.k AS VARCHAR)) IN
    (SELECT json_parse(CAST(b.k AS VARCHAR)) FROM ${case_db}.b b) OR a.v = 20
ORDER BY a.v;

SET SESSION join_distribution_type = 'PARTITIONED';
-- @explain_contains=HASH JOIN (SINGLETON, NULL AWARE LEFT MARK
SELECT a.k, a.v FROM ${case_db}.a a
WHERE json_parse(CAST(a.k AS VARCHAR)) IN
    (SELECT json_parse(CAST(b.k AS VARCHAR)) FROM ${case_db}.b b) OR a.v = 20
ORDER BY a.v;
