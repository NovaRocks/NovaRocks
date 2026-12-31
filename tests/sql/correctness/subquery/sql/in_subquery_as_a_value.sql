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
-- IN over an independent query as a value, in a projection, under OR and in ON. The query can select
-- constants and expressions, limit its rows and be a set operation. NULL on either side gives NULL
-- only without a match, and never for an empty query.

-- query 1
-- Constants and expressions.
SELECT x, x IN (SELECT 1) AS a, x NOT IN (SELECT 1) AS b, x + 1 IN (SELECT y * 2 FROM (VALUES 1, 2) s(y)) AS c,
       NOT x IN (SELECT 1) AS d
FROM (VALUES 1, 2, 3, NULL) t(x)
ORDER BY x;

-- query 2
-- The query counts its rows before duplicates go.
SELECT x, x IN (SELECT y FROM (VALUES 1, 1, 2, 3) s(y) ORDER BY y LIMIT 2) AS a,
       x IN (SELECT y FROM (VALUES 1, 1, 2, 3) s(y) ORDER BY y OFFSET 2 ROWS FETCH FIRST 1 ROW ONLY) AS b
FROM (VALUES 1, 2, 3) t(x)
ORDER BY x;

-- query 3
-- Queries other than SELECT.
SELECT x, x IN (VALUES 1, 2) AS a, x IN (SELECT 2 UNION ALL SELECT 2) AS b,
       x NOT IN (SELECT 1 UNION SELECT NULL) AS c, x IN (SELECT 1 EXCEPT SELECT 1) AS d
FROM (VALUES 1, 2, NULL) t(x)
ORDER BY x;

-- query 4
-- An empty query has no match, not even an unknown one.
SELECT x, x IN (SELECT y FROM (VALUES 1, NULL) s(y) WHERE y > 5) AS a,
       x NOT IN (SELECT y FROM (VALUES 1, NULL) s(y) WHERE y > 5) AS b
FROM (VALUES 1, NULL) t(x)
ORDER BY x;

-- query 5
-- Under OR.
SELECT x FROM (VALUES 1, 2, 3) t(x)
WHERE x = 3 OR x IN (SELECT y FROM (VALUES 1, 1, 2) s(y) ORDER BY y LIMIT 2)
ORDER BY x;

-- query 6
-- In the condition of a join.
SELECT x, y FROM (VALUES 1, 2, 3) t(x)
LEFT JOIN (VALUES 1, 2, 3) u(y) ON x = y AND x IN (SELECT z FROM (VALUES 1, 1, 2) s(z) ORDER BY z LIMIT 2)
ORDER BY x;

-- query 7
SELECT x, y FROM (VALUES 1, 2, 3) t(x)
JOIN (VALUES 1, 2, 3) u(y) ON x = y AND (x IN (VALUES 2) OR y = 3)
ORDER BY x;
