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

-- Daily join correctness. Pin the tree and make only the eight-row
-- dimension eligible for broadcast. Check the actual edges separately
-- with the distributed plan, since the answers alone cannot prove reuse.
SET SESSION join_reordering_strategy = 'NONE';
SET SESSION novarocks_disable_optimizer_rules = 'JoinCommutativity';
SET SESSION join_max_broadcast_table_size = '128B';

-- Each of 254 matching rows finds two copies in c. The last join needs no result columns.
WITH a AS (
    SELECT id, IF(id <= 254, (id - 1) % 8 + 1, id) AS k,
           CASE id WHEN 255 THEN BIGINT '20' WHEN 256 THEN BIGINT '30'
                   ELSE BIGINT '1' END AS revenue
    FROM TABLE(sequence(1, 256)) AS t(id)
)
SELECT count(*) AS copies
FROM a
JOIN TABLE(sequence(1, 256)) AS d(dk) ON a.k = d.dk
JOIN TABLE(sequence(1, 8)) AS b(bk) ON a.k = b.bk
JOIN (SELECT ck FROM TABLE(sequence(1, 256)) AS t(ck)
      UNION ALL SELECT ck FROM TABLE(sequence(1, 256)) AS t(ck)) AS c ON b.bk = c.ck;

-- Distribute on a different column first. The same multiplicities must survive.
WITH a AS (
    SELECT id, IF(id <= 254, (id - 1) % 8 + 1, id) AS k,
           CASE id WHEN 255 THEN BIGINT '20' WHEN 256 THEN BIGINT '30'
                   ELSE BIGINT '1' END AS revenue
    FROM TABLE(sequence(1, 256)) AS t(id)
)
SELECT count(*) AS copies
FROM a
JOIN TABLE(sequence(1, 256)) AS d(dk) ON a.id = d.dk
JOIN TABLE(sequence(1, 8)) AS b(bk) ON a.k = b.bk
JOIN (SELECT ck FROM TABLE(sequence(1, 256)) AS t(ck)
      UNION ALL SELECT ck FROM TABLE(sequence(1, 256)) AS t(ck)) AS c ON b.bk = c.ck;

-- Six keys have 32 rows, two have 31. The sum of window totals is 6*32*32 + 2*31*31.
WITH a AS (
    SELECT id, IF(id <= 254, (id - 1) % 8 + 1, id) AS k,
           CASE id WHEN 255 THEN BIGINT '20' WHEN 256 THEN BIGINT '30'
                   ELSE BIGINT '1' END AS revenue
    FROM TABLE(sequence(1, 256)) AS t(id)
), totals AS (
    SELECT sum(a.revenue) OVER (PARTITION BY b.bk) AS total
    FROM a
    JOIN TABLE(sequence(1, 256)) AS d(dk) ON a.k = d.dk
    JOIN TABLE(sequence(1, 8)) AS b(bk) ON a.k = b.bk
)
SELECT count(*) AS copies, min(total) AS smallest, max(total) AS largest, sum(total) AS combined
FROM totals;

-- The two unmatched rows share a NULL partition. Each now contributes 20 + 30.
WITH a AS (
    SELECT id, IF(id <= 254, (id - 1) % 8 + 1, id) AS k,
           CASE id WHEN 255 THEN BIGINT '20' WHEN 256 THEN BIGINT '30'
                   ELSE BIGINT '1' END AS revenue
    FROM TABLE(sequence(1, 256)) AS t(id)
), totals AS (
    SELECT sum(a.revenue) OVER (PARTITION BY b.bk) AS total
    FROM a
    JOIN TABLE(sequence(1, 256)) AS d(dk) ON a.k = d.dk
    LEFT JOIN TABLE(sequence(1, 8)) AS b(bk) ON a.k = b.bk
)
SELECT count(*) AS copies, min(total) AS smallest, max(total) AS largest, sum(total) AS combined
FROM totals;
