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

-- Test Objective:
-- LEFT preserved-side TopN pushdown and rule on/off result equivalence for
-- LEFT and RIGHT OUTER JOINs, including unmatched preserved-side rows.

DROP TABLE IF EXISTS ${case_db}.topn_outer_result_left;
DROP TABLE IF EXISTS ${case_db}.topn_outer_result_right;
CREATE TABLE ${case_db}.topn_outer_result_left (id INT, score INT);
CREATE TABLE ${case_db}.topn_outer_result_right (id INT, payload INT);
INSERT INTO ${case_db}.topn_outer_result_left
    SELECT generate_series, 100000 - generate_series
    FROM TABLE(sequence(1, 100000)) AS generate_series(generate_series);
INSERT INTO ${case_db}.topn_outer_result_right
    SELECT generate_series, generate_series * 10
    FROM TABLE(sequence(1, 990)) AS generate_series(generate_series);
INSERT INTO ${case_db}.topn_outer_result_right VALUES
    ROW(99999, 1999990), ROW(99997, 1999970), ROW(100001, 2000000);
ANALYZE ${case_db}.topn_outer_result_left;
ANALYZE ${case_db}.topn_outer_result_right;

-- @skip_trino=NovaRocks physical plan and optimizer rules.
SET SESSION novarocks_disable_optimizer_rules = '';

-- PushTopNThroughJoin caps the preserved-side input before the LEFT JOIN, so
-- the join cardinality estimate is bounded by the pushed TopN limit.
-- @skip_trino=NovaRocks physical plan and optimizer rules.
EXPLAIN
SELECT l.id, l.score, r.payload
FROM ${case_db}.topn_outer_result_left l
LEFT JOIN ${case_db}.topn_outer_result_right r ON l.id = r.id
ORDER BY l.score ASC, l.id ASC
LIMIT 4;

SELECT l.id, l.score, r.payload
FROM ${case_db}.topn_outer_result_left l
LEFT JOIN ${case_db}.topn_outer_result_right r ON l.id = r.id
ORDER BY l.score ASC, l.id ASC
LIMIT 4;

-- @skip_trino=NovaRocks physical plan and optimizer rules.
SET SESSION novarocks_disable_optimizer_rules = 'PushTopNThroughJoin';

SELECT l.id, l.score, r.payload
FROM ${case_db}.topn_outer_result_left l
LEFT JOIN ${case_db}.topn_outer_result_right r ON l.id = r.id
ORDER BY l.score ASC, l.id ASC
LIMIT 4;

-- @skip_trino=NovaRocks physical plan and optimizer rules.
SET SESSION novarocks_disable_optimizer_rules = '';

-- RIGHT preserved-side pushdown remains disabled. Equivalent plans may use
-- either LEFT or RIGHT physical orientation. These checks protect the outer
-- join and TopN ordering/window, not the TopN's subtree placement.
-- @explain_contains=OUTER, eq:
-- @explain_not_contains=FULL OUTER
-- @explain_contains=TOP-N (limit=4, offset=0) [r.payload DESC NULLS LAST, r.id ASC NULLS LAST]
SELECT l.id, l.score, r.payload
FROM ${case_db}.topn_outer_result_left l
RIGHT JOIN ${case_db}.topn_outer_result_right r ON l.id = r.id
ORDER BY r.payload DESC, r.id ASC
LIMIT 4;

-- @skip_trino=NovaRocks physical plan and optimizer rules.
SET SESSION novarocks_disable_optimizer_rules = 'PushTopNThroughJoin';

SELECT l.id, l.score, r.payload
FROM ${case_db}.topn_outer_result_left l
RIGHT JOIN ${case_db}.topn_outer_result_right r ON l.id = r.id
ORDER BY r.payload DESC, r.id ASC
LIMIT 4;

-- @skip_trino=NovaRocks physical plan and optimizer rules.
SET SESSION novarocks_disable_optimizer_rules = '';

INSERT INTO ${case_db}.topn_outer_result_right VALUES ROW(99999, 1999990);

-- @order_sensitive=true
SELECT x.i, x.s, y.payload
FROM (
    SELECT id AS i, score AS s, id AS link FROM ${case_db}.topn_outer_result_left
) x
LEFT JOIN ${case_db}.topn_outer_result_right y ON x.link = y.id
ORDER BY x.s, x.i OFFSET 1 LIMIT 3;

-- @skip_trino=NovaRocks physical plan and optimizer rules.
SET SESSION novarocks_disable_optimizer_rules = 'PushTopNThroughJoin';

-- @order_sensitive=true
SELECT x.i, x.s, y.payload
FROM (
    SELECT id AS i, score AS s, id AS link FROM ${case_db}.topn_outer_result_left
) x
LEFT JOIN ${case_db}.topn_outer_result_right y ON x.link = y.id
ORDER BY x.s, x.i OFFSET 1 LIMIT 3;

-- @skip_trino=NovaRocks physical plan and optimizer rules.
SET SESSION novarocks_disable_optimizer_rules = '';
