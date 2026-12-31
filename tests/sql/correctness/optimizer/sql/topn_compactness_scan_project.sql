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
-- Lock in TopN pushdown through Project alias remapping and the scan-pushdown
-- guard that keeps the final TopN visible.
DROP TABLE IF EXISTS ${case_db}.topn_compactness_project_src;
CREATE TABLE ${case_db}.topn_compactness_project_src (id INT, score INT);
INSERT INTO ${case_db}.topn_compactness_project_src
    SELECT generate_series, generate_series * 10
    FROM TABLE(sequence(1, 3)) AS generate_series(generate_series);

-- @non_trino=The verbose plan includes NovaRocks fragment placement and driver domains.
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT alias_id, alias_score
FROM (
    SELECT id AS alias_id, score AS alias_score
    FROM ${case_db}.topn_compactness_project_src
) p
ORDER BY alias_score DESC, alias_id ASC
LIMIT 2;

-- @skip_trino=NovaRocks physical plan and optimizer rules.
SET SESSION novarocks_disable_optimizer_rules = 'PushTopNIntoScan,PushTopNThroughProject';

-- @non_trino=The verbose plan includes NovaRocks fragment placement and driver domains.
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT alias_id, alias_score
FROM (
    SELECT id AS alias_id, score AS alias_score
    FROM ${case_db}.topn_compactness_project_src
) p
ORDER BY alias_score DESC, alias_id ASC
LIMIT 2;

-- @skip_trino=NovaRocks physical plan and optimizer rules.
SET SESSION novarocks_disable_optimizer_rules = '';

SET SESSION use_partial_topn = false;

-- @skip_trino=NovaRocks physical plan and optimizer rules.
-- @skip_result_check=true
-- @result_contains=TOP-N (limit=1, offset=1)
-- @result_not_contains=LOCAL TOP-N
-- @result_not_contains=MERGING-EXCHANGE
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT id, score FROM ${case_db}.topn_compactness_project_src
ORDER BY score DESC, id ASC OFFSET 1 LIMIT 1;

SELECT id, score FROM ${case_db}.topn_compactness_project_src
ORDER BY score DESC, id ASC OFFSET 1 LIMIT 1;

-- @skip_trino=NovaRocks physical plan and optimizer rules.
-- @skip_result_check=true
-- @result_contains=LOCAL TOP-N (limit=2, offset=0) [score DESC NULLS LAST, id ASC NULLS LAST]
-- @result_contains=MERGING-EXCHANGE [score DESC NULLS LAST, id ASC NULLS LAST]
-- @result_contains=LIMIT (limit=1, offset=1)
EXPLAIN WITH SESSION use_partial_topn = true, novarocks_explain_detail = 'VERBOSE'
SELECT id, score FROM ${case_db}.topn_compactness_project_src
ORDER BY score DESC, id ASC OFFSET 1 LIMIT 1;

WITH SESSION use_partial_topn = true
SELECT id, score FROM ${case_db}.topn_compactness_project_src
ORDER BY score DESC, id ASC OFFSET 1 LIMIT 1;

-- @skip_trino=NovaRocks physical plan and optimizer rules.
-- @skip_result_check=true
-- @result_contains=TOP-N (limit=1, offset=1)
-- @result_not_contains=LOCAL TOP-N
-- @result_not_contains=MERGING-EXCHANGE
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT id, score FROM ${case_db}.topn_compactness_project_src
ORDER BY score DESC, id ASC OFFSET 1 LIMIT 1;

SELECT id, score FROM ${case_db}.topn_compactness_project_src
ORDER BY score DESC, id ASC OFFSET 1 LIMIT 1;

RESET SESSION use_partial_topn;

-- @skip_trino=NovaRocks physical plan and optimizer rules.
-- @skip_result_check=true
-- @result_contains=LOCAL TOP-N (limit=2, offset=0) [score DESC NULLS LAST, id ASC NULLS LAST]
-- @result_contains=MERGING-EXCHANGE [score DESC NULLS LAST, id ASC NULLS LAST]
-- @result_contains=LIMIT (limit=1, offset=1)
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT id, score FROM ${case_db}.topn_compactness_project_src
ORDER BY score DESC, id ASC OFFSET 1 LIMIT 1;

SELECT id, score FROM ${case_db}.topn_compactness_project_src
ORDER BY score DESC, id ASC OFFSET 1 LIMIT 1;

-- @skip_trino=NovaRocks physical plan and optimizer rules.
SET SESSION novarocks_disable_optimizer_rules = 'SplitTopN';

-- @skip_trino=NovaRocks physical plan and optimizer rules.
-- @skip_result_check=true
-- @result_contains=TOP-N (limit=1, offset=1)
-- @result_not_contains=LOCAL TOP-N
-- @result_not_contains=MERGING-EXCHANGE
EXPLAIN WITH SESSION use_partial_topn = true, novarocks_explain_detail = 'VERBOSE'
SELECT id, score FROM ${case_db}.topn_compactness_project_src
ORDER BY score DESC, id ASC OFFSET 1 LIMIT 1;

-- @skip_trino=NovaRocks physical plan and optimizer rules.
SET SESSION novarocks_disable_optimizer_rules = 'SortLimitToTopN';

-- @skip_trino=NovaRocks physical plan and optimizer rules.
-- @skip_result_check=true
-- @result_contains=SORT
-- @result_contains=LIMIT
-- @result_not_contains=TOP-N
-- @result_contains=MERGING-EXCHANGE [score DESC NULLS LAST, id ASC NULLS LAST]
EXPLAIN WITH SESSION use_partial_topn = true, novarocks_explain_detail = 'VERBOSE'
SELECT id, score FROM ${case_db}.topn_compactness_project_src
ORDER BY score DESC, id ASC OFFSET 1 LIMIT 1;

-- @skip_trino=NovaRocks physical plan and optimizer rules.
-- @skip_result_check=true
-- @result_contains=SORT
-- @result_contains=LIMIT
-- @result_not_contains=TOP-N
-- @result_not_contains=MERGING-EXCHANGE
EXPLAIN WITH SESSION distributed_sort = false, novarocks_explain_detail = 'VERBOSE'
SELECT id, score FROM ${case_db}.topn_compactness_project_src
ORDER BY score DESC, id ASC OFFSET 1 LIMIT 1;

-- @skip_trino=NovaRocks physical plan and optimizer rules.
SET SESSION novarocks_disable_optimizer_rules = 'TopNToPhysical';

-- @skip_trino=NovaRocks physical plan and optimizer rules.
-- @skip_result_check=true
-- @result_contains=SORT
-- @result_contains=LIMIT
-- @result_not_contains=TOP-N
-- @result_contains=MERGING-EXCHANGE [score DESC NULLS LAST, id ASC NULLS LAST]
EXPLAIN WITH SESSION use_partial_topn = true, novarocks_explain_detail = 'VERBOSE'
SELECT id, score FROM ${case_db}.topn_compactness_project_src
ORDER BY score DESC, id ASC OFFSET 1 LIMIT 1;

-- @skip_trino=NovaRocks physical plan and optimizer rules.
-- @skip_result_check=true
-- @result_contains=SORT
-- @result_contains=LIMIT
-- @result_not_contains=TOP-N
-- @result_not_contains=MERGING-EXCHANGE
EXPLAIN WITH SESSION distributed_sort = false, novarocks_explain_detail = 'VERBOSE'
SELECT id, score FROM ${case_db}.topn_compactness_project_src
ORDER BY score DESC, id ASC OFFSET 1 LIMIT 1;

-- @skip_trino=NovaRocks physical plan and optimizer rules.
SET SESSION novarocks_disable_optimizer_rules = '';
