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
-- An output alias is visible in ORDER BY only. SELECT items, GROUP BY and
-- HAVING read the columns of FROM, also when an alias has the same name.

-- query 1
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.t;
CREATE TABLE ${case_db}.t (a INT, v INT) WITH (format_version = 3);
INSERT INTO ${case_db}.t VALUES ROW(1, 10), ROW(1, 20), ROW(2, 30), ROW(NULL, 40);

-- query 2
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
SELECT a + 1 AS b, b * 2 FROM ${case_db}.t;

-- query 3
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
SELECT a + 1 AS b, count(*) FROM ${case_db}.t GROUP BY b;

-- query 4
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
SELECT a, sum(v) AS s FROM ${case_db}.t GROUP BY a HAVING s > 10;

-- query 5
-- The second item reads t.a.
SELECT -a AS a, a * 2 AS twice, v FROM ${case_db}.t ORDER BY v;

-- query 6
-- The groups are the values of t.a. Two of them have the same sum.
SELECT a % 2 AS a, count(*) AS n, sum(v) AS s FROM ${case_db}.t GROUP BY a ORDER BY s, n;

-- query 7
-- The filter reads t.a, and its rows are 1 and 2. The sort reads the alias.
SELECT -a AS a, sum(v) AS s FROM ${case_db}.t GROUP BY a HAVING a > 0 ORDER BY s, a;

-- query 8
SELECT a + 1 AS b, count(*) AS n FROM ${case_db}.t GROUP BY 1, 1 ORDER BY b;

-- query 9
SELECT a + 1 AS b, count(*) AS n FROM ${case_db}.t GROUP BY 1, a + 1 HAVING a + 1 > 2 ORDER BY b;
