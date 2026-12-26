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
-- 1. Validate rank-based partition topn behavior with tie expansion at partition boundary.
-- 2. Cover FE partition-topn rewrite path for rank window filter predicates.
-- Test Flow:
-- 1. Create/reset source table.
-- 2. Insert deterministic rows with duplicated scores in each partition.
-- 3. Compute RANK over partition and filter with rk <= 2, then assert stable output order.
-- query 1
DROP TABLE IF EXISTS ${case_db}.t_topn_rank_partition_filter_tie_expand;
-- query 2
CREATE TABLE ${case_db}.t_topn_rank_partition_filter_tie_expand (
  id INT,
  grp INT,
  score INT
) WITH (format_version = 3);
-- query 3
INSERT INTO ${case_db}.t_topn_rank_partition_filter_tie_expand VALUES
  ROW(1, 1, 100),
  ROW(2, 1, 95),
  ROW(3, 1, 95),
  ROW(4, 1, 90),
  ROW(5, 2, 88),
  ROW(6, 2, 88),
  ROW(7, 2, 70),
  ROW(8, 2, 60);
-- query 4
SELECT id, grp, score, rk
FROM (
  SELECT
    id,
    grp,
    score,
    RANK() OVER (PARTITION BY grp ORDER BY score DESC) AS rk
  FROM ${case_db}.t_topn_rank_partition_filter_tie_expand
) t
WHERE rk <= 2
ORDER BY grp ASC, rk ASC, id ASC;

-- query 5
SELECT id, r FROM (
    SELECT id, rank() OVER (PARTITION BY g ORDER BY x + 1) AS r
    FROM (VALUES (1,1,2),(2,1,2),(3,1,NULL),(4,2,3),(5,2,NULL)) t(id,g,x)
) t WHERE r <= 1 ORDER BY id;
