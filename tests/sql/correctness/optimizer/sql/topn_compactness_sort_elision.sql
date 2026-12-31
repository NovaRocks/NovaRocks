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
-- Lock in redundant Sort elision under TopN and the rule-disable escape hatch.
-- skip_redundant_sort drops the inner ORDER BY before this rule could see it, so
-- the first two plans keep it.

-- query 1
-- @explain_contains=TOP-N
-- @non_trino=The verbose plan includes NovaRocks fragment placement and driver domains.
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE', skip_redundant_sort = false SELECT id, score
FROM (
    SELECT id, score
    FROM (
        SELECT 1 AS id, 10 AS score
        UNION ALL SELECT 2 AS id, 20 AS score
        UNION ALL SELECT 3 AS id, 30 AS score
    ) t
    ORDER BY score DESC, id ASC
) sorted_t
ORDER BY score DESC, id ASC
LIMIT 2;

-- query 2
-- @skip_trino=NovaRocks physical plan and optimizer rules.
SET SESSION novarocks_disable_optimizer_rules = 'RemoveRedundantSortUnderTopN';

-- query 3
-- @explain_contains=SORT
-- @non_trino=The verbose plan includes NovaRocks fragment placement and driver domains.
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE', skip_redundant_sort = false SELECT id, score
FROM (
    SELECT id, score
    FROM (
        SELECT 1 AS id, 10 AS score
        UNION ALL SELECT 2 AS id, 20 AS score
        UNION ALL SELECT 3 AS id, 30 AS score
    ) t
    ORDER BY score DESC, id ASC
) sorted_t
ORDER BY score DESC, id ASC
LIMIT 2;

-- query 4
-- By default the inner order is gone although the rule stays disabled.
-- @explain_contains=TOP-N
-- @explain_not_contains=SORT BY
-- @non_trino=The verbose plan includes NovaRocks fragment placement and driver domains.
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE' SELECT id, score
FROM (
    SELECT id, score
    FROM (
        SELECT 1 AS id, 10 AS score
        UNION ALL SELECT 2 AS id, 20 AS score
        UNION ALL SELECT 3 AS id, 30 AS score
    ) t
    ORDER BY score DESC, id ASC
) sorted_t
ORDER BY score DESC, id ASC
LIMIT 2;

-- query 5
-- @skip_trino=NovaRocks physical plan and optimizer rules.
SET SESSION novarocks_disable_optimizer_rules = '';
