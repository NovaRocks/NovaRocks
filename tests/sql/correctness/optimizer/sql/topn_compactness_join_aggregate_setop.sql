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
-- Lock in TopN pushdown behavior for UNION ALL while preserving fail-closed
-- guards for Aggregate and Join.
-- The SetOp positive case uses enough branch rows for the extractor to choose
-- the branch-pruning candidate, so the golden shows pushed branch TopN nodes.
DROP TABLE IF EXISTS ${case_db}.topn_compactness_left_src;
DROP TABLE IF EXISTS ${case_db}.topn_compactness_right_src;
-- Keep the historical no-column-statistics cost premise: this case tests TopN
-- compactness guards, not whether write-time NDV selects a single aggregate.
-- @skip_trino=statistics_collect_on_write is a NovaRocks table property.
CREATE TABLE ${case_db}.topn_compactness_left_src (id INT, score INT) WITH (statistics_collect_on_write = false);

-- @only_trino=true
SET SESSION ice_rest.collect_extended_statistics_on_write = false;
-- @only_trino=true
CREATE TABLE ${case_db}.topn_compactness_left_src (id INT, score INT);
-- @skip_trino=statistics_collect_on_write is a NovaRocks table property.
CREATE TABLE ${case_db}.topn_compactness_right_src (id INT, score INT) WITH (statistics_collect_on_write = false);

-- @only_trino=true
CREATE TABLE ${case_db}.topn_compactness_right_src (id INT, score INT);
INSERT INTO ${case_db}.topn_compactness_left_src
    SELECT generate_series, generate_series
    FROM TABLE(sequence(1, 100000)) AS generate_series(generate_series);
INSERT INTO ${case_db}.topn_compactness_right_src
    SELECT generate_series + 100000, 200000 - generate_series
    FROM TABLE(sequence(1, 100000)) AS generate_series(generate_series);

-- @skip_result_check=true
-- @result_contains=UNION ALL
-- @result_contains=LIMIT (limit=2, offset=0)
-- @result_contains=MERGING-EXCHANGE [score DESC NULLS LAST, id ASC NULLS LAST]
-- @result_contains=LOCAL TOP-N (limit=2, offset=0)
-- @result_contains=score DESC
-- @result_contains=id ASC
-- @result_contains=topn_compactness_left_src
-- @result_contains=topn_compactness_right_src
-- @skip_trino=NovaRocks physical plan and optimizer rules.
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT id, score
FROM (
    SELECT id, score
    FROM ${case_db}.topn_compactness_left_src
    UNION ALL
    SELECT id, score
    FROM ${case_db}.topn_compactness_right_src
) u
ORDER BY score DESC, id ASC
LIMIT 2;

-- @skip_result_check=true
-- @result_contains=UNION ALL
-- @result_contains=HASH AGGREGATE (GLOBAL
-- @result_contains=HASH AGGREGATE (LOCAL
-- @result_contains=LOCAL TOP-N (limit=1, offset=0)
-- @result_contains=sum(score) DESC
-- @result_not_contains=LOCAL TOP-N (limit=2, offset=0)
-- @skip_trino=NovaRocks physical plan and optimizer rules.
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT id, SUM(score) AS total_score
FROM (
    SELECT id, score
    FROM ${case_db}.topn_compactness_left_src
    UNION ALL
    SELECT id, score
    FROM ${case_db}.topn_compactness_right_src
) u
GROUP BY id
ORDER BY total_score DESC
LIMIT 1;

-- @skip_result_check=true
-- @result_contains=LIMIT (limit=1, offset=0)
-- @result_contains=MERGING-EXCHANGE
-- @result_contains=LOCAL TOP-N (limit=1, offset=0)
-- @result_contains=HASH JOIN (
-- @result_contains=INNER, eq:
-- @skip_trino=NovaRocks physical plan and optimizer rules.
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT l.id, l.score, r.score AS rhs_score
FROM ${case_db}.topn_compactness_left_src l
INNER JOIN ${case_db}.topn_compactness_right_src r ON l.id = r.id
ORDER BY l.score DESC
LIMIT 1;

-- The highest scores of the large plan above are 200000 - 1 and 200000 - 2.
-- @order_sensitive=true
SELECT id, score
FROM (
    SELECT id, score FROM ${case_db}.topn_compactness_left_src
    UNION ALL
    SELECT id, score FROM ${case_db}.topn_compactness_right_src
) u
ORDER BY score DESC, id ASC
LIMIT 2;

-- The branches store their keys in opposite orders. Sorting the right
-- branch by its first column would lose the runner-up, score 96.
-- @order_sensitive=true
WITH l(score, id) AS (VALUES (98, 7), (90, 3), (80, 1)),
     r(id, score) AS (VALUES (2, 96), (4, 95), (6, 70))
SELECT score, id
FROM (SELECT score, id FROM l UNION ALL SELECT score, id FROM r) u
ORDER BY score DESC NULLS LAST, id ASC OFFSET 0 LIMIT 2;

-- @skip_trino=NovaRocks physical plan and optimizer rules.
SET SESSION novarocks_disable_optimizer_rules = 'PushTopNThroughSetOp';

-- @order_sensitive=true
WITH l(score, id) AS (VALUES (98, 7), (90, 3), (80, 1)),
     r(id, score) AS (VALUES (2, 96), (4, 95), (6, 70))
SELECT score, id
FROM (SELECT score, id FROM l UNION ALL SELECT score, id FROM r) u
ORDER BY score DESC NULLS LAST, id ASC OFFSET 0 LIMIT 2;

-- @skip_trino=NovaRocks physical plan and optimizer rules.
SET SESSION novarocks_disable_optimizer_rules = '';

-- Only the left branch retains its NULL. The merged id order is
-- 7, 2, 5, 4, 6, 8. The outer offset splits the two rows tied at 96.
-- @order_sensitive=true
WITH l(score, id) AS (VALUES (98, 7), (90, 3), (96, 5), (NULL, 8)),
     r(id, score) AS (VALUES (2, 96), (4, 95), (6, 70), (9, NULL))
SELECT score, id
FROM (
    SELECT score, id FROM (
        SELECT score, id FROM l ORDER BY score DESC NULLS FIRST, id ASC LIMIT 3
    ) left_page
    UNION ALL
    SELECT score, id FROM (
        SELECT score, id FROM r ORDER BY score DESC NULLS LAST, id ASC LIMIT 3
    ) right_page
) pages
ORDER BY score DESC NULLS LAST, id ASC OFFSET 2 LIMIT 4;
