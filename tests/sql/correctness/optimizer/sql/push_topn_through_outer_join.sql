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
-- Lock in PushTopNThroughJoin plan-shape coverage. LEFT OUTER JOIN
-- preserved-side ORDER BY can push a TopN below the join. RIGHT OUTER JOIN
-- remains fail-closed until preserved-side aliases are executable across
-- exchanges; null-producing-side and disabled-rule cases must not push.
-- Golden derivation: PushTopNThroughJoin::preserved_child_index admits only
-- LEFT OUTER. In queries 11 and 16 the join uses r.id for matching but
-- prunes it from its output. Projecting above the final TopN handles only
-- five rows with the same three-column width at Gather. Both TopNs stay
-- above the join. Query 11 retains two hash exchanges and 1004 estimated
-- join rows. Only r.payload stays qualified after null extension. The join
-- builds its small preserved right side, whose keys filter the left probe.
-- Query 10 pushes a left TopN. Queries 13 and 15 keep both TopNs above
-- the join because the rule is disabled or the sort key can be null-extended.

DROP TABLE IF EXISTS ${case_db}.topn_outer_left;
DROP TABLE IF EXISTS ${case_db}.topn_outer_right;
CREATE TABLE ${case_db}.topn_outer_left (id INT, score INT);
CREATE TABLE ${case_db}.topn_outer_right (id INT, payload INT);
INSERT INTO ${case_db}.topn_outer_left
    SELECT generate_series, 100000 - generate_series
    FROM TABLE(sequence(1, 100000)) AS generate_series(generate_series);
INSERT INTO ${case_db}.topn_outer_right
    SELECT generate_series, generate_series * 10
    FROM TABLE(sequence(1, 1000)) AS generate_series(generate_series);
-- This case deliberately plans with persisted ANALYZE statistics. NDV is a
-- deterministic Theta estimate, so cardinality text need not equal exact NDV.
ANALYZE ${case_db}.topn_outer_left;
ANALYZE ${case_db}.topn_outer_right;

-- @skip_trino=NovaRocks physical plan and optimizer rules.
SET SESSION novarocks_disable_optimizer_rules = '';

-- @non_trino=The verbose plan includes NovaRocks fragment placement and driver domains.
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT l.id, l.score, r.payload
FROM ${case_db}.topn_outer_left l
LEFT JOIN ${case_db}.topn_outer_right r ON l.id = r.id
ORDER BY l.score ASC
LIMIT 5;

-- @non_trino=The verbose plan includes NovaRocks fragment placement and driver domains.
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT l.id, l.score, r.payload
FROM ${case_db}.topn_outer_left l
RIGHT JOIN ${case_db}.topn_outer_right r ON l.id = r.id
ORDER BY r.payload DESC
LIMIT 5;

-- @skip_trino=NovaRocks physical plan and optimizer rules.
SET SESSION novarocks_disable_optimizer_rules = 'PushTopNThroughJoin';

-- @non_trino=The verbose plan includes NovaRocks fragment placement and driver domains.
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT l.id, l.score, r.payload
FROM ${case_db}.topn_outer_left l
LEFT JOIN ${case_db}.topn_outer_right r ON l.id = r.id
ORDER BY l.score ASC
LIMIT 5;

-- @skip_trino=NovaRocks physical plan and optimizer rules.
SET SESSION novarocks_disable_optimizer_rules = '';

-- @non_trino=The verbose plan includes NovaRocks fragment placement and driver domains.
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT l.id, l.score, r.payload
FROM ${case_db}.topn_outer_left l
LEFT JOIN ${case_db}.topn_outer_right r ON l.id = r.id
ORDER BY r.payload DESC
LIMIT 5;

-- @non_trino=The verbose plan includes NovaRocks fragment placement and driver domains.
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT l.id, l.score, r.payload
FROM ${case_db}.topn_outer_left l
INNER JOIN ${case_db}.topn_outer_right r ON l.id = r.id
ORDER BY l.score ASC
LIMIT 5;

-- @skip_trino=NovaRocks physical plan and optimizer rules.
SET SESSION novarocks_disable_optimizer_rules = '';
