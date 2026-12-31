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
SELECT a.k AS ak, a.v, b.k AS bk, b.w
FROM ${case_db}.a a INNER JOIN ${case_db}.b b ON a.k = b.k
ORDER BY a.v NULLS LAST, b.w NULLS LAST;

-- @explain_contains=HASH JOIN (BROADCAST, LEFT OUTER
SELECT a.k AS ak, a.v, b.k AS bk, b.w
FROM ${case_db}.a a LEFT JOIN ${case_db}.b b ON a.k = b.k
ORDER BY a.v NULLS LAST, b.w NULLS LAST;

-- The left input only supplies matches, so it can be copied and built.
-- @explain_contains=HASH JOIN (BROADCAST, RIGHT OUTER
SELECT a.k AS ak, a.v, b.k AS bk, b.w
FROM ${case_db}.a a RIGHT JOIN ${case_db}.b b ON a.k = b.k
ORDER BY a.v NULLS LAST, b.w NULLS LAST;

-- @explain_contains=HASH JOIN (PARTITIONED, FULL OUTER
SELECT a.k AS ak, a.v, b.k AS bk, b.w
FROM ${case_db}.a a FULL JOIN ${case_db}.b b ON a.k = b.k
ORDER BY a.v NULLS LAST, b.w NULLS LAST;

-- @explain_contains=HASH JOIN (BROADCAST, LEFT SEMI
SELECT a.k, a.v FROM ${case_db}.a a
WHERE EXISTS (SELECT 1 FROM ${case_db}.b b WHERE b.k = a.k)
ORDER BY a.v;

-- @explain_contains=HASH JOIN (BROADCAST, LEFT ANTI
SELECT a.k, a.v FROM ${case_db}.a a
WHERE NOT EXISTS (SELECT 1 FROM ${case_db}.b b WHERE b.k = a.k)
ORDER BY a.v;

-- @explain_contains=HASH JOIN (BROADCAST, NULL AWARE LEFT MARK
SELECT a.k, a.v FROM ${case_db}.a a
WHERE a.k IN (SELECT b.k FROM ${case_db}.b b) OR a.v = 20
ORDER BY a.v;

-- @explain_contains=HASH JOIN (BROADCAST, NULL AWARE LEFT ANTI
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

-- An independent mark requires the complete build at the receiver.
-- @explain_contains=HASH JOIN (SINGLETON, NULL AWARE LEFT MARK
SELECT a.k, a.v FROM ${case_db}.a a
WHERE a.k IN (SELECT b.k FROM ${case_db}.b b) OR a.v = 20
ORDER BY a.v;

-- @explain_contains=HASH JOIN (SINGLETON, NULL AWARE LEFT ANTI
SELECT a.k, a.v FROM ${case_db}.a a
WHERE a.k NOT IN (SELECT b.k FROM ${case_db}.b b WHERE b.k IS NOT NULL)
ORDER BY a.v;

-- Override the partitioned session for one statement.
-- @explain_contains=HASH JOIN (BROADCAST, INNER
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
SELECT a.k AS ak, a.v, b.k AS bk, b.w
FROM ${case_db}.a a INNER JOIN ${case_db}.b b ON a.k = b.k
ORDER BY a.v NULLS LAST, b.w NULLS LAST;

-- The worker count changes costs while the query still runs on the real workers.
SET SESSION cost_estimation_worker_count = 16;

-- @skip_result_check=true
-- @result_contains=HASH JOIN (BROADCAST, INNER
-- @result_contains=network: 576B}
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT a.k AS ak, a.v, b.k AS bk, b.w
FROM ${case_db}.a a INNER JOIN ${case_db}.b b ON a.k = b.k
ORDER BY a.v NULLS LAST, b.w NULLS LAST;

-- @explain_contains=HASH JOIN (BROADCAST, INNER
SELECT a.k AS ak, a.v, b.k AS bk, b.w
FROM ${case_db}.a a INNER JOIN ${case_db}.b b ON a.k = b.k
ORDER BY a.v NULLS LAST, b.w NULLS LAST;

SET SESSION query_max_memory_per_node = '64MB';

-- @explain_contains=HASH JOIN (BROADCAST, INNER
SELECT a.k AS ak, a.v, b.k AS bk, b.w
FROM ${case_db}.a a INNER JOIN ${case_db}.b b ON a.k = b.k
ORDER BY a.v NULLS LAST, b.w NULLS LAST;

-- JSON membership uses the same complete build as other independent marks.
SET SESSION join_max_broadcast_table_size = '0B';
SET SESSION join_distribution_type = 'BROADCAST';
-- @explain_contains=HASH JOIN (BROADCAST, NULL AWARE LEFT MARK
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

-- Only the correlation key partitions the two inputs. The compared
-- values can differ from the key and NULLs belong to their own scope.
-- @explain_contains=HASH JOIN (PARTITIONED, NULL AWARE LEFT MARK
SELECT a.v, a.v IN (SELECT b.w FROM ${case_db}.b b WHERE b.k=a.k) AS hit
FROM ${case_db}.a a ORDER BY a.v;

-- @explain_contains=HASH JOIN (PARTITIONED, NULL AWARE LEFT ANTI
SELECT a.v FROM ${case_db}.a a
WHERE a.v NOT IN (SELECT b.w FROM ${case_db}.b b WHERE b.k=a.k)
ORDER BY a.v;

-- Either input of these joins can be built. Only the matching one can be
-- copied, so the policy decides which directions compete.
-- @skip_result_check=true
RESET SESSION query_max_memory_per_node;
-- @skip_result_check=true
RESET SESSION cost_estimation_worker_count;
CREATE TABLE ${case_db}.few (k BIGINT);
CREATE TABLE ${case_db}.many (k BIGINT);
INSERT INTO ${case_db}.few SELECT i * 1000 FROM TABLE(sequence(1, 30)) AS t(i);
INSERT INTO ${case_db}.many SELECT i FROM TABLE(sequence(1, 20000)) AS t(i);

-- @skip_result_check=true
-- @result_contains=kind=LEFT ANTI, build-side=left, distribution=PARTITIONED
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
SELECT f.k FROM ${case_db}.few f
WHERE NOT EXISTS (SELECT 1 FROM ${case_db}.many m WHERE m.k = f.k);

-- @skip_result_check=true
-- @result_contains=kind=LEFT ANTI, build-side=right, distribution=PARTITIONED
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
SELECT m.k FROM ${case_db}.many m
WHERE NOT EXISTS (SELECT 1 FROM ${case_db}.few f WHERE m.k = f.k);

SET SESSION join_distribution_type = 'BROADCAST';
-- @skip_result_check=true
-- @result_contains=kind=LEFT ANTI, build-side=right, distribution=BROADCAST
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
SELECT f.k FROM ${case_db}.few f
WHERE NOT EXISTS (SELECT 1 FROM ${case_db}.many m WHERE m.k = f.k);

-- @skip_result_check=true
RESET SESSION join_distribution_type;
-- The zero limit rules out a copy, which leaves the smaller preserved build.
-- @skip_result_check=true
-- @result_contains=kind=LEFT ANTI, build-side=left, distribution=PARTITIONED
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
SELECT f.k FROM ${case_db}.few f
WHERE NOT EXISTS (SELECT 1 FROM ${case_db}.many m WHERE m.k = f.k);

SELECT count(*) AS missing, sum(f.k) AS total FROM ${case_db}.few f
WHERE NOT EXISTS (SELECT 1 FROM ${case_db}.many m WHERE m.k = f.k);

SET SESSION novarocks_disable_optimizer_rules = 'ChooseHashJoinBuildSide';
-- @skip_result_check=true
-- @result_contains=kind=LEFT ANTI, build-side=right, distribution=PARTITIONED
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
SELECT f.k FROM ${case_db}.few f
WHERE NOT EXISTS (SELECT 1 FROM ${case_db}.many m WHERE m.k = f.k);

SELECT count(*) AS missing, sum(f.k) AS total FROM ${case_db}.few f
WHERE NOT EXISTS (SELECT 1 FROM ${case_db}.many m WHERE m.k = f.k);
