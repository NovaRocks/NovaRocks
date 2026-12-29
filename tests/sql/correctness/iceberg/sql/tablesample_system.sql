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
-- 1. TABLESAMPLE SYSTEM keeps or drops every data split as a whole, with its deletes applied.
-- 2. All references to a CTE read the splits that its definition kept.
-- 3. A percentage between 0 and 100 needs one base table. The endpoints do not.

-- query 1
-- Every file is one split and holds one tag.
-- @skip_result_check=true
CREATE TABLE ${case_db}.t_split (tag VARCHAR, id INTEGER) WITH (format_version = 3);
INSERT INTO ${case_db}.t_split VALUES ('a', 1), ('a', 2), ('a', 3);
INSERT INTO ${case_db}.t_split VALUES ('b', 4), ('b', 5), ('b', 6), ('b', 7), ('b', 8);
INSERT INTO ${case_db}.t_split VALUES ('c', 9), ('c', 10);
INSERT INTO ${case_db}.t_split VALUES ('d', 11), ('d', 12), ('d', 13), ('d', 14);
DELETE FROM ${case_db}.t_split WHERE id = 5;

-- query 2
SELECT count(*) AS n FROM ${case_db}.t_split TABLESAMPLE SYSTEM (100);

-- query 3
SELECT count(*) AS n FROM ${case_db}.t_split TABLESAMPLE SYSTEM (0);

-- query 4
-- A tag is complete or absent.
SELECT count(*) AS broken
FROM (SELECT tag, count(*) AS n FROM ${case_db}.t_split TABLESAMPLE SYSTEM (50) GROUP BY tag) s
JOIN (VALUES ('a', 3), ('b', 4), ('c', 2), ('d', 4)) f(tag, n) ON s.tag = f.tag
WHERE s.n <> f.n;

-- query 5
SELECT count(*) AS broken
FROM (SELECT tag, count(*) AS n FROM (${case_db}.t_split TABLESAMPLE SYSTEM (80)) TABLESAMPLE SYSTEM (70) GROUP BY tag) s
JOIN (VALUES ('a', 3), ('b', 4), ('c', 2), ('d', 4)) f(tag, n) ON s.tag = f.tag
WHERE s.n <> f.n;

-- query 6
-- Forty independent choices neither keep nor drop everything.
WITH whole AS (SELECT 130 AS n)
SELECT count(*) > 0 AS kept, count(*) < max(whole.n) AS dropped
FROM (
    SELECT id FROM ${case_db}.t_split TABLESAMPLE SYSTEM (50)
    UNION ALL SELECT id FROM ${case_db}.t_split TABLESAMPLE SYSTEM (50)
    UNION ALL SELECT id FROM ${case_db}.t_split TABLESAMPLE SYSTEM (50)
    UNION ALL SELECT id FROM ${case_db}.t_split TABLESAMPLE SYSTEM (50)
    UNION ALL SELECT id FROM ${case_db}.t_split TABLESAMPLE SYSTEM (50)
    UNION ALL SELECT id FROM ${case_db}.t_split TABLESAMPLE SYSTEM (50)
    UNION ALL SELECT id FROM ${case_db}.t_split TABLESAMPLE SYSTEM (50)
    UNION ALL SELECT id FROM ${case_db}.t_split TABLESAMPLE SYSTEM (50)
    UNION ALL SELECT id FROM ${case_db}.t_split TABLESAMPLE SYSTEM (50)
    UNION ALL SELECT id FROM ${case_db}.t_split TABLESAMPLE SYSTEM (50)
) s CROSS JOIN whole;

-- query 7
-- Both references read the splits that the definition kept.
-- @non_trino=Trino expands each CTE reference and samples twice.
WITH sampled AS (SELECT id FROM ${case_db}.t_split TABLESAMPLE SYSTEM (50))
SELECT count(*) AS unpaired
FROM (
    SELECT id FROM (SELECT id FROM sampled UNION ALL SELECT id FROM sampled) AS copies
    GROUP BY id HAVING count(*) <> 2
) AS ids;

-- query 8
-- A filter and a projection keep the sampled table.
SELECT count(*) AS broken
FROM (
    SELECT tag, count(*) AS n
    FROM (SELECT upper(tag) AS tag FROM ${case_db}.t_split WHERE id > 1) p TABLESAMPLE SYSTEM (50)
    GROUP BY tag
) s
JOIN (VALUES ('A', 2), ('B', 4), ('C', 2), ('D', 4)) f(tag, n) ON s.tag = f.tag
WHERE s.n <> f.n;

-- query 9
SELECT count(*) AS n FROM (${case_db}.t_split a JOIN ${case_db}.t_split b ON a.id = b.id) TABLESAMPLE SYSTEM (100);

-- query 10
SELECT count(*) AS n FROM (SELECT DISTINCT tag FROM ${case_db}.t_split) TABLESAMPLE SYSTEM (0);

-- query 11
-- @skip_result_check=true
-- @explain_contains=sample: SYSTEM (50, 25) percent
SELECT count(*) FROM (${case_db}.t_split TABLESAMPLE SYSTEM (50)) TABLESAMPLE SYSTEM (25);

-- query 12
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT count(*) FROM (${case_db}.t_split a JOIN ${case_db}.t_split b ON a.id = b.id) TABLESAMPLE SYSTEM (50);

-- query 13
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT count(*) FROM (SELECT DISTINCT tag FROM ${case_db}.t_split) TABLESAMPLE SYSTEM (50);

-- query 14
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
WITH s AS (SELECT id FROM ${case_db}.t_split) SELECT count(*) FROM s TABLESAMPLE SYSTEM (50);

-- query 15
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT count(*) FROM ${case_db}."t_split$files" TABLESAMPLE SYSTEM (50);

-- query 16
-- The outer percentage does not hide an invalid inner one.
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT count(*) FROM (${case_db}.t_split TABLESAMPLE SYSTEM (101)) TABLESAMPLE SYSTEM (0);
