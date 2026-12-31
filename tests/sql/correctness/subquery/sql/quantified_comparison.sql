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

-- query 1
SELECT NULL = ALL (VALUES 1,2), NULL <> ANY (VALUES 1,2), 2e0 > ALL (VALUES 1e0,nan()), ROW(100,2) > ALL (VALUES (100,1),(100,NULL));

-- query 2
SELECT ARRAY[1] < ARRAY[1,NULL], ARRAY[1,NULL] <= ARRAY[1,NULL], ARRAY[nan()] <= ARRAY[nan()];

-- query 3
SELECT CHAR '   ' = VARCHAR '  ', CHAR '   ' IN (VARCHAR '  '), CHAR '   ' = ANY (VALUES VARCHAR '  ');

-- query 4
SELECT x, x = ANY (VALUES 1, NULL) AS eq, x <> ALL (VALUES 1, NULL) AS ne,
       x < SOME (VALUES 1, 2) AS lt, x <= ALL (VALUES 1, 2) AS le,
       x > ALL (VALUES 1, NULL) AS gt, x >= ANY (VALUES 1, NULL) AS ge
FROM (VALUES 0,1,2,3,NULL) t(x) ORDER BY x;

-- query 5
SELECT NULL > ALL (SELECT 1 WHERE false) AS no_counterexample,
       NULL <= ANY (SELECT 1 WHERE false) AS no_match,
       DECIMAL '1.5' = ALL (VALUES 1.50,1.50) AS same,
       1 <> SOME (VALUES 1,NULL) AS unknown_result;

-- query 6
SELECT ROW(100,2) > ALL (VALUES (100,1),(99,2)) AS above,
       ROW(100,2) IN (VALUES (100,1),(99,2)) AS absent,
       ROW(100,2) > ALL (VALUES (100,1),(99,2),(100,2)) AS tied,
       ROW(100,2) IN (VALUES (100,1),(99,2),(100,2)) AS present;

-- query 7
SELECT x, CASE x WHEN > ALL (VALUES 1,3) THEN 1 WHEN <= ANY (VALUES 2,4) THEN 2 ELSE 0 END AS bucket
FROM (VALUES 0,2,5) t(x) ORDER BY x;

-- query 8
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT MAP(ARRAY[1],ARRAY[2]) > ALL (VALUES MAP(ARRAY[1],ARRAY[2]));

-- query 9
WITH orders(id, k, x) AS (VALUES (1,1,10), (1,1,10), (2,2,10), (3,3,10)),
     history(k, v) AS (VALUES (1,5), (1,5), (2,CAST(NULL AS INTEGER)))
SELECT id, x > ALL (SELECT max(v) FROM history h WHERE h.k=o.k GROUP BY h.k) FROM orders o ORDER BY id;

-- query 10
-- @skip_trino=Trino 484 cannot decorrelate this shape. History for keys 1, 2 and 3 contains two fives, one NULL and no rows.
WITH orders(id, k, x) AS (VALUES (1,1,10), (1,1,10), (2,2,10), (3,3,10)),
     history(k, v) AS (VALUES (1,5), (1,5), (2,CAST(NULL AS INTEGER)))
SELECT id, x > ALL (SELECT max(v) FROM history h WHERE h.k=o.k) FROM orders o ORDER BY id;

-- query 11
-- @skip_trino=Trino 484 cannot decorrelate this shape. History for keys 1, 2 and 3 contains two fives, one NULL and no rows.
WITH orders(id, k, x) AS (VALUES (1,1,10), (1,1,10), (2,2,10), (3,3,10)),
     history(k, v) AS (VALUES (1,5), (1,5), (2,CAST(NULL AS INTEGER)))
SELECT id, x IN (SELECT v FROM history h WHERE h.k=o.k ORDER BY v LIMIT 1) FROM orders o ORDER BY id;

-- query 12
-- @skip_trino=Trino 484 cannot decorrelate this shape. History for keys 1, 2 and 3 contains two fives, one NULL and no rows.
WITH orders(id, k, x) AS (VALUES (1,1,10), (1,1,10), (2,2,10), (3,3,10)),
     history(k, v) AS (VALUES (1,5), (1,5), (2,CAST(NULL AS INTEGER)))
SELECT id, x > ALL (SELECT v FROM history h WHERE h.k=o.k LIMIT 1) FROM orders o ORDER BY id;

-- query 13
WITH orders(id, k, x) AS (VALUES (1,1,10), (1,1,10), (2,2,10), (3,3,10)),
     history(k, v) AS (VALUES (1,5), (1,5), (2,CAST(NULL AS INTEGER)))
SELECT id, x > ALL (SELECT v FROM history h WHERE h.k=o.k LIMIT 2) FROM orders o ORDER BY id;

-- query 14
WITH orders(id, k, x) AS (VALUES (1,1,10), (1,1,10), (2,2,10), (3,3,10)),
     history(k, v) AS (VALUES (1,5), (1,5), (2,CAST(NULL AS INTEGER)))
SELECT id, x > ALL (SELECT v FROM history h WHERE h.k=o.k ORDER BY v LIMIT 1) FROM orders o ORDER BY id;

-- query 15
SELECT id, ROW(100,2) IN (SELECT k,v FROM (VALUES (1,100,1),(1,99,2),(2,100,2)) r(i,k,v) WHERE r.i=id) AS hit, ROW(100,2) > ALL (SELECT k,v FROM (VALUES (1,100,1),(1,99,2),(2,100,2)) r(i,k,v) WHERE r.i=id) AS above FROM (VALUES 1,2) l(id) ORDER BY id;

-- query 16
SELECT CAST('   ' AS CHAR(3)) = CAST('  ' AS VARCHAR(2)) AS eq, CAST('   ' AS CHAR(3)) IN (CAST('  ' AS VARCHAR(2))) AS lst, CAST('   ' AS CHAR(3)) = ANY (VALUES CAST('  ' AS VARCHAR(2))) AS hit;

-- query 17
SELECT CAST(1.0 AS DECIMAL(4,1)) = ALL (VALUES 1,1.00), CAST(1.1 AS DECIMAL(4,1)) <> ALL (VALUES 1,1.00);

-- query 18
SELECT count(*) AS n FROM (VALUES CAST('   ' AS CHAR(3))) t(x) JOIN (VALUES CAST('  ' AS VARCHAR(2))) u(y) ON x=y;

-- query 19
SELECT CASE random() WHEN < ALL (VALUES 0e0) THEN 0 WHEN >= ALL (VALUES 0e0) THEN 1 END AS n;
