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

-- A subquery whose result nobody reads is neither scanned nor checked for more
-- than one row.

-- query 1
CREATE TABLE ${case_db}.outer_rows (k INTEGER, v INTEGER);
INSERT INTO ${case_db}.outer_rows VALUES (1, 1), (2, 2);
CREATE TABLE ${case_db}.unread_rows (k INTEGER, v INTEGER);
INSERT INTO ${case_db}.unread_rows VALUES (1, 10), (1, 20), (2, 30);
CREATE VIEW ${case_db}.with_subquery AS SELECT k, (SELECT v FROM ${case_db}.unread_rows) AS s FROM ${case_db}.outer_rows;

-- query 2
-- A derived column that nobody reads.
-- @explain_not_contains=unread_rows
SELECT k FROM (SELECT k, (SELECT v FROM ${case_db}.unread_rows) AS s FROM ${case_db}.outer_rows) q;

-- query 3
-- @explain_not_contains=unread_rows
SELECT k
FROM (SELECT o.k, (SELECT r.v FROM ${case_db}.unread_rows r WHERE r.k = o.k) AS s FROM ${case_db}.outer_rows o) q;

-- query 4
-- @explain_not_contains=unread_rows
SELECT k FROM ${case_db}.with_subquery;

-- query 5
-- @explain_not_contains=unread_rows
WITH q AS (SELECT k, (SELECT v FROM ${case_db}.unread_rows) AS s FROM ${case_db}.outer_rows)
SELECT a.k, b.k AS other FROM q a JOIN q b ON a.k = b.k;

-- query 6
-- @explain_not_contains=unread_rows
SELECT count(*) AS n FROM (SELECT k, (SELECT v FROM ${case_db}.unread_rows) AS s FROM ${case_db}.outer_rows) q;

-- query 7
-- Two derived tables pass the column on.
-- @explain_not_contains=unread_rows
SELECT k FROM (SELECT k, s FROM (SELECT k, (SELECT v FROM ${case_db}.unread_rows) AS s FROM ${case_db}.outer_rows) q) r;

-- query 8
-- Only another unread column reads it.
-- @explain_not_contains=unread_rows
SELECT k FROM (SELECT k, row_number() OVER (ORDER BY s) AS n FROM (SELECT k, (SELECT v FROM ${case_db}.unread_rows) AS s FROM ${case_db}.outer_rows) q) r;

-- query 9
-- @explain_not_contains=unread_rows
SELECT k FROM (SELECT k, max((SELECT v FROM ${case_db}.unread_rows)) AS m FROM ${case_db}.outer_rows GROUP BY k) q;

-- query 10
-- @explain_not_contains=unread_rows
SELECT k
FROM (SELECT k, (SELECT v FROM ${case_db}.unread_rows) AS s FROM ${case_db}.outer_rows UNION ALL SELECT 3, 3) q;

-- query 11
-- EXISTS reads no output of its query.
-- @explain_not_contains=unread_rows
SELECT k
FROM ${case_db}.outer_rows
WHERE EXISTS (SELECT (SELECT v FROM ${case_db}.unread_rows) FROM ${case_db}.outer_rows x WHERE x.k = 1);

-- query 12
-- An order without LIMIT is skipped in a derived table.
-- @explain_not_contains=unread_rows
SELECT k FROM (SELECT k FROM ${case_db}.outer_rows ORDER BY (SELECT v FROM ${case_db}.unread_rows)) q;

-- query 13
-- Every kind of subquery.
-- @explain_not_contains=unread_rows
SELECT k
FROM (
    SELECT k,
           EXISTS (SELECT 1 FROM ${case_db}.unread_rows r WHERE r.k = o.k) AS present,
           k IN (SELECT r.k FROM ${case_db}.unread_rows r) AS member,
           v NOT IN (SELECT r.v FROM ${case_db}.unread_rows r WHERE r.k = o.k) AS missing,
           v > ALL (SELECT r.v FROM ${case_db}.unread_rows r) AS above
    FROM ${case_db}.outer_rows o
) q;

-- query 14
-- A subquery inside an unread subquery.
-- @explain_not_contains=unread_rows
SELECT k FROM (SELECT k, (SELECT max((SELECT v FROM ${case_db}.unread_rows)) FROM ${case_db}.outer_rows) AS s FROM ${case_db}.outer_rows) q;

-- query 15
-- @explain_not_contains=unread_rows
SELECT k
FROM (
    SELECT k, CASE v WHEN (SELECT v FROM ${case_db}.unread_rows) THEN 1 WHEN (SELECT r.v FROM ${case_db}.unread_rows r WHERE r.k = 2) THEN 2 END AS c
    FROM ${case_db}.outer_rows
) q;

-- query 16
-- A column that is read keeps its scan.
-- @explain_contains=unread_rows
SELECT k, max_v FROM (SELECT k, (SELECT max(v) FROM ${case_db}.unread_rows) AS max_v FROM ${case_db}.outer_rows) q;

-- query 17
-- Each query below reads the column.
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT k FROM (SELECT k, (SELECT v FROM ${case_db}.unread_rows) AS s FROM ${case_db}.outer_rows) q WHERE s > 100;

-- query 18
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT o.k FROM ${case_db}.outer_rows o JOIN (SELECT k, (SELECT v FROM ${case_db}.unread_rows) AS s FROM ${case_db}.outer_rows) q ON o.k = q.s;

-- query 19
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT k FROM (SELECT k, (SELECT v FROM ${case_db}.unread_rows) AS s FROM ${case_db}.outer_rows) q ORDER BY s;

-- query 20
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT count(*) FROM (SELECT k, (SELECT v FROM ${case_db}.unread_rows) AS s FROM ${case_db}.outer_rows) q GROUP BY s;

-- query 21
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT n FROM (SELECT (SELECT v FROM ${case_db}.unread_rows) AS s, count(*) AS n FROM ${case_db}.outer_rows GROUP BY 1) q;

-- query 22
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT k FROM (SELECT DISTINCT k, (SELECT v FROM ${case_db}.unread_rows) AS s FROM ${case_db}.outer_rows) q;

-- query 23
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT k
FROM (SELECT k, (SELECT v FROM ${case_db}.unread_rows) AS s FROM ${case_db}.outer_rows INTERSECT SELECT k, v FROM ${case_db}.outer_rows) q;

-- query 24
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT k
FROM (SELECT k, (SELECT v FROM ${case_db}.unread_rows) AS s FROM ${case_db}.outer_rows INTERSECT ALL SELECT k, v FROM ${case_db}.outer_rows) q;

-- query 25
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT k
FROM (SELECT k, (SELECT v FROM ${case_db}.unread_rows) AS s FROM ${case_db}.outer_rows EXCEPT SELECT k, v FROM ${case_db}.outer_rows) q;

-- query 26
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT k
FROM (SELECT k, (SELECT v FROM ${case_db}.unread_rows) AS s FROM ${case_db}.outer_rows EXCEPT ALL SELECT k, v FROM ${case_db}.outer_rows) q;

-- query 27
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT k
FROM (SELECT k, (SELECT v FROM ${case_db}.unread_rows) AS s FROM ${case_db}.outer_rows UNION SELECT k, v FROM ${case_db}.outer_rows) q;

-- query 28
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT k FROM ${case_db}.outer_rows GROUP BY k HAVING k > (SELECT v FROM ${case_db}.unread_rows);

-- query 29
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT o.v FROM ${case_db}.outer_rows o JOIN (SELECT (SELECT v FROM ${case_db}.unread_rows) AS k) q USING (k);

-- query 30
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT k
FROM (SELECT o.k, x FROM ${case_db}.outer_rows o CROSS JOIN UNNEST(ARRAY[(SELECT v FROM ${case_db}.unread_rows)]) AS u(x)) q;

-- query 31
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT n FROM (SELECT s, count(*) AS n FROM (SELECT k, (SELECT v FROM ${case_db}.unread_rows) AS s FROM ${case_db}.outer_rows) q GROUP BY ROLLUP (s)) r;

-- query 32
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT m
FROM (SELECT k, (SELECT v FROM ${case_db}.unread_rows) AS s FROM ${case_db}.outer_rows)
MATCH_RECOGNIZE (PARTITION BY s ORDER BY k MEASURES LAST(A.k) AS m PATTERN (A) DEFINE A AS true);

-- query 33
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT k FROM (SELECT k FROM ${case_db}.outer_rows ORDER BY (SELECT v FROM ${case_db}.unread_rows) LIMIT 5) q;

-- query 34
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT k FROM (SELECT (SELECT v FROM ${case_db}.unread_rows) AS s, k FROM ${case_db}.outer_rows ORDER BY 1 LIMIT 5) q;

-- query 35
-- The sort subquery reads the output alias.
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT k
FROM (
    SELECT k, (SELECT v FROM ${case_db}.unread_rows) AS s
    FROM ${case_db}.outer_rows
    ORDER BY (SELECT max(x.k) FROM ${case_db}.outer_rows x WHERE x.v = s) LIMIT 1
) q;

-- query 36
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
WITH SESSION skip_redundant_sort = false
SELECT k FROM (SELECT k FROM ${case_db}.outer_rows ORDER BY (SELECT v FROM ${case_db}.unread_rows)) q;

-- query 37
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT q.k FROM (SELECT k, (SELECT v FROM ${case_db}.unread_rows) AS s FROM ${case_db}.outer_rows) q CROSS JOIN LATERAL (SELECT q.s AS x WHERE q.s > 0) l;

-- query 38
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
WITH q AS (SELECT k, (SELECT v FROM ${case_db}.unread_rows) AS s FROM ${case_db}.outer_rows)
SELECT a.k, b.s FROM q a JOIN q b ON a.k = b.k;

-- query 39
-- A correlated WITH query reads the outer column.
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT q.k, l.x
FROM (SELECT k, (SELECT v FROM ${case_db}.unread_rows) AS s FROM ${case_db}.outer_rows) q
CROSS JOIN LATERAL (WITH w AS (SELECT q.s AS x) SELECT x FROM w) l;

-- query 40
-- Nobody reads the output of the LATERAL query.
-- @explain_not_contains=unread_rows
SELECT q.k
FROM (SELECT k, (SELECT v FROM ${case_db}.unread_rows) AS s FROM ${case_db}.outer_rows) q
CROSS JOIN LATERAL (SELECT q.s AS x) l;

-- query 41
DROP VIEW ${case_db}.with_subquery;
