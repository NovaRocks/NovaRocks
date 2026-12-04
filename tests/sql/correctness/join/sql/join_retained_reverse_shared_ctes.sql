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

-- A is probed in the first LEFT JOIN and built in the second. B has the
-- opposite roles. Keep that orientation to exercise both sides of the cycle.
CREATE TABLE ${case_db}.retained_reverse_join_source (
    p BIGINT NOT NULL,
    side VARCHAR NOT NULL,
    k BIGINT NOT NULL,
    label VARCHAR NOT NULL
) WITH (partitioning = ARRAY['p'], format_version = 3);

INSERT INTO ${case_db}.retained_reverse_join_source
SELECT partitions.p, seed.side, seed.k, seed.label
FROM TABLE(sequence(1, 12)) AS partitions(p)
CROSS JOIN (VALUES
    ('a', BIGINT '1', 'a'),
    ('a', BIGINT '1', 'b'),
    ('a', BIGINT '2', 'c'),
    ('b', BIGINT '1', 'd'),
    ('b', BIGINT '2', 'e'),
    ('b', BIGINT '2', 'f'),
    ('b', BIGINT '3', 'g')
) AS seed(side, k, label);

SET SESSION novarocks_pipeline_dop = 4;
SET SESSION novarocks_cbo_broadcast_node_mem_budget_bytes = 0;
SET SESSION novarocks_disable_optimizer_rules = 'JoinCommutativity';

-- @skip_result_check=true
-- @result_contains=SINK multicast
-- @result_contains=kind=cte-multicast delivery=retained
-- @result_contains=kind=cte-multicast delivery=coupled
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
WITH shared_a AS (
    SELECT p, k, label FROM ${case_db}.retained_reverse_join_source WHERE side = 'a'
), shared_b AS (
    SELECT p, k, label FROM ${case_db}.retained_reverse_join_source WHERE side = 'b'
)
SELECT pairs.direction, pairs.probe_label, pairs.build_label, count(*) AS copies
FROM (
    SELECT CAST('a_to_b' AS VARCHAR) AS direction,
           a.label AS probe_label, b.label AS build_label
    FROM shared_a AS a
    LEFT JOIN shared_b AS b ON a.p = b.p AND a.k = b.k
    UNION ALL
    SELECT CAST('b_to_a' AS VARCHAR) AS direction,
           b.label AS probe_label, a.label AS build_label
    FROM shared_b AS b
    LEFT JOIN shared_a AS a ON b.p = a.p AND b.k = a.k
) AS pairs
GROUP BY pairs.direction, pairs.probe_label, pairs.build_label
ORDER BY pairs.direction, pairs.probe_label, pairs.build_label NULLS LAST;

-- @order_sensitive=true
WITH shared_a AS (
    SELECT p, k, label FROM ${case_db}.retained_reverse_join_source WHERE side = 'a'
), shared_b AS (
    SELECT p, k, label FROM ${case_db}.retained_reverse_join_source WHERE side = 'b'
)
SELECT pairs.direction, pairs.probe_label, pairs.build_label, count(*) AS copies
FROM (
    SELECT CAST('a_to_b' AS VARCHAR) AS direction,
           a.label AS probe_label, b.label AS build_label
    FROM shared_a AS a
    LEFT JOIN shared_b AS b ON a.p = b.p AND a.k = b.k
    UNION ALL
    SELECT CAST('b_to_a' AS VARCHAR) AS direction,
           b.label AS probe_label, a.label AS build_label
    FROM shared_b AS b
    LEFT JOIN shared_a AS a ON b.p = a.p AND b.k = a.k
) AS pairs
GROUP BY pairs.direction, pairs.probe_label, pairs.build_label
ORDER BY pairs.direction, pairs.probe_label, pairs.build_label NULLS LAST;
