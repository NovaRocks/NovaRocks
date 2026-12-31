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
-- 1. Validate ORDER BY on multiple keys with mixed directions.
-- 2. Prevent regressions in tie-breaking behavior for same primary sort key.
-- Test Flow:
-- 1. Create/reset source table.
-- 2. Insert deterministic duplicate-key rows.
-- 3. Sort by multiple keys and assert exact row order.
DROP TABLE IF EXISTS ${case_db}.t_sort_multi_key;
CREATE TABLE ${case_db}.t_sort_multi_key (
  grp VARCHAR,
  v INT,
  id INT
) WITH (format_version = 3);
INSERT INTO ${case_db}.t_sort_multi_key VALUES
  ROW('B', 2, 1),
  ROW('A', 3, 2),
  ROW('A', 1, 3),
  ROW('B', 1, 4),
  ROW('A', 1, 5);
SELECT grp, v, id
FROM ${case_db}.t_sort_multi_key
ORDER BY grp ASC, v ASC, id DESC;

-- No LIMIT. The tail straddles the first page of a full sort.
-- There are 4097 even keys, followed by 4098 odd keys in descending order.
SELECT CAST(i AS INTEGER) AS id
FROM TABLE(sequence(1, 8195)) AS source(i)
ORDER BY i % 2, i DESC
OFFSET 8190 ROWS;

-- Several files spread the keys, so that no worker holds a complete run.
CREATE TABLE ${case_db}.t_sort_spread (k INT, id INT) WITH (format_version = 3);
INSERT INTO ${case_db}.t_sort_spread VALUES ROW(3, 1), ROW(NULL, 2), ROW(8, 3);
INSERT INTO ${case_db}.t_sort_spread VALUES ROW(1, 4), ROW(8, 5);
INSERT INTO ${case_db}.t_sort_spread VALUES ROW(NULL, 6), ROW(5, 7), ROW(2, 8);
INSERT INTO ${case_db}.t_sort_spread VALUES ROW(4, 9);

-- @explain_contains=MERGING-EXCHANGE [k DESC NULLS FIRST, id ASC NULLS LAST]
SELECT k, id FROM ${case_db}.t_sort_spread ORDER BY k DESC NULLS FIRST, id;

-- @explain_not_contains=MERGING-EXCHANGE
WITH SESSION distributed_sort = false
SELECT k, id FROM ${case_db}.t_sort_spread ORDER BY k DESC NULLS FIRST, id;

-- The hidden key orders the rows and leaves the result.
SELECT id FROM ${case_db}.t_sort_spread ORDER BY k NULLS FIRST, id DESC;

-- An offset without a limit still selects from one global order.
SELECT k, id FROM ${case_db}.t_sort_spread ORDER BY k, id OFFSET 6 ROWS;

-- An offset beyond the last row returns nothing.
SELECT k, id FROM ${case_db}.t_sort_spread ORDER BY k, id OFFSET 9 ROWS;

-- The inner layer drops its smallest row before the outer layer reverses the
-- rest. Pushing the outer order into the inner layer would return 2 and 1.
SELECT id FROM (SELECT id FROM (VALUES 1, 2, 3) t(id) ORDER BY id OFFSET 1 ROW) s ORDER BY id DESC;
