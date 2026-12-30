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
SELECT (ROW(1, 'Alice')).* AS (id, name);

-- query 2
SELECT ROW(1, 2).* AS ("id", "Name");

-- query 3
SELECT t.* AS (id, name) FROM (VALUES (1,'Alice')) t(i,n);

-- query 4
SELECT "fake.t".* FROM (VALUES 7) "fake.t"(x);

-- query 5
-- @expect_trino_error=TABLE_NOT_FOUND,USER_ERROR
SELECT fake.t.* FROM (VALUES 7) t(x);

-- query 6
-- @expect_trino_error=TABLE_NOT_FOUND,USER_ERROR
SELECT "fake.t".* FROM (VALUES 7) t(x);

-- query 7
SELECT p.t.* FROM (VALUES ROW(ROW(1,2))) p(t) CROSS JOIN (VALUES 7) t(x);

-- query 8
SELECT t.* FROM (VALUES ROW(ROW(1,2))) p(t) CROSS JOIN (VALUES 7) t(x);

-- query 9
-- @expect_trino_error=TABLE_NOT_FOUND,USER_ERROR
SELECT r.* FROM (VALUES ROW(ROW(1,2))) t(r);

-- query 10
-- @expect_trino_error=TABLE_NOT_FOUND,USER_ERROR
SELECT t.r.* FROM (VALUES 1) t(r);

-- query 11
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT (1).*;

-- query 12
-- @expect_trino_error=MISMATCHED_COLUMN_ALIASES,USER_ERROR
SELECT ROW(1, 2).* AS (x);

-- query 13
-- @expect_trino_error=MISMATCHED_COLUMN_ALIASES,USER_ERROR
SELECT t.* AS (x) FROM (VALUES (1,2)) t(i,j);

-- query 14
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
SELECT _col0 FROM (SELECT ROW(1,2).*);

-- query 15
SELECT t.r.f.* FROM (VALUES ROW(CAST(ROW(ROW(1,2)) AS ROW(f ROW(x int,y int))))) t(r);

-- query 16
SELECT p.id,p.profile.* AS (level, name) FROM (VALUES (1, ROW(10,'Alice')), (2, ROW(20,CAST(NULL AS VARCHAR(5)))), (3,NULL)) p(id,profile) ORDER BY 1;

-- query 17
SELECT id FROM (SELECT ROW(x, 1 / x).* AS (id,bad) FROM (VALUES 0) t(x));

-- query 18
SELECT ROW(min(i),max(i)).* AS (lo,hi) FROM (VALUES 1,3) t(i);

-- query 19
SELECT ROW(i,row_number() OVER (ORDER BY i)).* AS (i,n) FROM (VALUES 3,1) t(i) ORDER BY 2;

-- query 20
SELECT DISTINCT ROW(i,j).* AS (id, n) FROM (VALUES (1,10),(1,10),(2,20)) t(i,j) ORDER BY 2 DESC;

-- query 21
-- @expect_trino_error=INVALID_COLUMN_REFERENCE,USER_ERROR
SELECT ROW(1,2).* ORDER BY 3;

-- query 22
-- @expect_trino_error=INVALID_COLUMN_REFERENCE,USER_ERROR
SELECT ROW(1,2).* GROUP BY 3;

-- query 23
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT t.r.*,count(*) FROM (VALUES ROW(ROW(1,2)), ROW(ROW(1,2))) t(r) GROUP BY 1,2;

-- query 24
SELECT t.r.*,count(*) FROM (VALUES ROW(ROW(1,2)), ROW(ROW(1,2))) t(r) GROUP BY r;

-- query 25
SELECT (SELECT 1 AS a,2 AS b).*;

-- query 26
SELECT (SELECT 1,2 WHERE false) IS NULL, (SELECT ROW(1,2) WHERE false) IS NULL;

-- query 27
SELECT (SELECT 1 AS a,2 AS b WHERE false).*;

-- query 28
SELECT (SELECT 1 AS x,2 AS x).*;

-- query 29
SELECT o.k,(SELECT i.v AS a,i.v + 1 AS b FROM (VALUES (1,10),(2,20)) i(k,v) WHERE i.k=o.k).* FROM (VALUES 1,3) o(k) ORDER BY 1;

-- query 30
SELECT o.k,(SELECT count(*) AS n,max(i.v) AS v FROM (VALUES (1,10),(1,20)) i(k,v) WHERE i.k=o.k).* FROM (VALUES 1,3) o(k) ORDER BY 1;

-- query 31
SELECT 0, ROW(3,4).* AS (a,b), count(*) FROM (VALUES 1,2) t(i) GROUP BY 1,2,3;

-- query 32
SELECT ROW(1,2).* AS (id,name) ORDER BY id;

-- query 33
SELECT (IF(true,ROW(3,4),ROW(5,6))).* AS (x,y);

-- query 34
SELECT x = y AS same_value FROM (SELECT (SELECT v AS a,v AS b FROM (SELECT rand() AS v)).* AS (x,y));

-- query 35
WITH SESSION hide_inaccessible_columns=true SELECT t.* FROM (VALUES 1) t(i);

-- query 36
SELECT ROW(1, 'A').* UNION ALL SELECT ROW(2, 'B').* ORDER BY 1;

-- query 37
SELECT (ROW(1, 1 / 0)).* LIMIT 0;

-- query 38
WITH profiles(seq, profile) AS (
    VALUES
        (1, CAST(ROW(1, 'Alice') AS ROW(uid INTEGER, label VARCHAR(5)))),
        (2, CAST(NULL AS ROW(uid INTEGER, label VARCHAR(5)))),
        (3, CAST(ROW(3, NULL) AS ROW(uid INTEGER, label VARCHAR(5))))
)
SELECT p.seq, p.profile.* AS (id, name), p.profile IS NULL AS missing
FROM profiles p
ORDER BY p.seq;

-- query 39
WITH profiles(seq, profile) AS (
    VALUES
        (1, CAST(ROW(1, 'Alice') AS ROW(uid INTEGER, label VARCHAR(5)))),
        (2, CAST(NULL AS ROW(uid INTEGER, label VARCHAR(5)))),
        (3, CAST(ROW(3, NULL) AS ROW(uid INTEGER, label VARCHAR(5))))
)
SELECT p.seq, p.profile.* AS (id, name), p.profile IS NULL AS missing
FROM profiles p
ORDER BY 3, 1;

-- query 40
SELECT ROW(ROW(1,2),3).* AS (pair,n);

-- query 41
SELECT ROW(1,2).* AS (x,x);

-- query 42
SELECT a FROM (SELECT ROW(1,2).* AS (a,b));

-- query 43
SELECT (SELECT x AS a,x AS b FROM (VALUES 1) t(x)).*;

-- query 44
-- @expect_trino_error=INVALID_COLUMN_REFERENCE,USER_ERROR
SELECT (SELECT ROW(1,2).* GROUP BY 3).*;

-- query 45
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT (SELECT ROW(i,i).* AS (a,b) FROM (VALUES 1,1) t(i) GROUP BY 1,2).*;

-- query 46
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT ROW(i,i+1).* AS (a,b) FROM (VALUES 1,1) t(i) GROUP BY 1,2;

-- query 47
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT ROW(i,i+1).* AS (a,b) FROM (VALUES 1,1) t(i) GROUP BY 2;

-- query 48
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT ROW(i, count(*)).* FROM (VALUES 1) t(i) GROUP BY AUTO;

-- query 49
SELECT (SELECT i AS a, i AS b FROM (VALUES 1,2) t(i) ORDER BY 1 DESC LIMIT 1).*;

-- query 50
SELECT (SELECT ROW(1,2)).*;

-- query 51
SELECT (SELECT ROW(1,2) WHERE false).*;

-- query 52
SELECT (SELECT r.* FROM (VALUES 1) r(x)) FROM (VALUES 2) r(y);

-- query 53
WITH profiles(seq, profile) AS (
    VALUES (1, ROW(1, 'Alice')),
           (2, CAST(NULL AS ROW(integer, varchar(5)))),
           (3, ROW(1, 'Alice')),
           (4, ROW(3, CAST(NULL AS varchar(5))))
), visits AS (
    SELECT p.seq, p.profile.* AS (id, name)
    FROM profiles p
)
SELECT seq, id, name,
       count(DISTINCT id) OVER (
           ORDER BY seq ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
       ) AS uv,
       count(DISTINCT id) OVER (
           ORDER BY seq ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING
       ) AS previous_uv
FROM visits
ORDER BY seq;
