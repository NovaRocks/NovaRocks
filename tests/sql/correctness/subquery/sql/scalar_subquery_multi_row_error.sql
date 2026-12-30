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

-- A scalar subquery that returns more than one row must raise a
-- runtime AssertOneRow error.  This is the base guarantee that
-- RankingWindowPredicatePushdown must not change: returning >1 row in a scalar
-- position must always error, regardless of whether the rule fires or not.
CREATE SCHEMA IF NOT EXISTS ${case_db};
USE ${case_db};
CREATE TABLE smr (k INT, v INT) WITH (format_version = 3);
INSERT INTO smr VALUES ROW(1, 10), ROW(1, 20);
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT (SELECT v FROM smr WHERE k = 1);

WITH o(k) AS (VALUES (1), (2)),
     i(k,v) AS (VALUES (1,10), (1,20), (2,30)),
     t AS (SELECT o.k, (SELECT i.v FROM i WHERE i.k=o.k) AS s FROM o)
SELECT k,s FROM t WHERE k=2;

-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
WITH o(k) AS (VALUES (1), (2)),
     i(k,v) AS (VALUES (1,10), (1,20), (2,30)),
     t AS (SELECT o.k, (SELECT i.v FROM i WHERE i.k=o.k) AS s FROM o)
SELECT k,s FROM t WHERE k=1;

-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
WITH o(k) AS (VALUES (1), (2)),
     i(k,v) AS (VALUES (1,10), (1,20), (2,30)),
     t AS (SELECT o.k, (SELECT i.v FROM i WHERE i.k=o.k) AS s FROM o)
SELECT k FROM t WHERE s=99;

-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
WITH o(k) AS (VALUES (1), (2)),
     i(k,v) AS (VALUES (1,10), (1,20), (2,30)),
     t AS (SELECT o.k, (SELECT i.v FROM i WHERE i.k=o.k) AS s FROM o)
SELECT k FROM t WHERE s=10;

-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
WITH o(k) AS (VALUES (1), (2)),
     i(k,v) AS (VALUES (1,10), (1,20), (2,30)),
     t AS (SELECT o.k, (SELECT i.v FROM i WHERE i.k=o.k) AS s FROM o)
SELECT k FROM (SELECT k, s AS z FROM t) a WHERE z=99;

-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
WITH o(k) AS (VALUES (1), (2)),
     i(k,v) AS (VALUES (1,10), (1,20), (2,30)),
     t AS (SELECT o.k, (SELECT i.v FROM i WHERE i.k=o.k) AS s FROM o)
SELECT k FROM (SELECT k, s AS z FROM t) a WHERE z=10;

-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
WITH o(k) AS (VALUES (1), (2)),
     i(k,v) AS (VALUES (1,10), (1,20), (2,30)),
     t AS (SELECT o.k, (SELECT i.v FROM i WHERE i.k=o.k) AS s FROM o)
SELECT k FROM t ORDER BY k;

-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT (SELECT * FROM (VALUES (1,2),(3,4)) t(a,b)).*;

-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT (SELECT i.k AS a,i.v AS b FROM (VALUES (1,10),(1,20)) i(k,v) WHERE i.k=o.k).* FROM (VALUES 1) o(k);

-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT a FROM (SELECT (SELECT x AS a,x AS b FROM (VALUES 1,2) t(x)).*);
