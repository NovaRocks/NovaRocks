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

-- Twelve Iceberg partitions provide independent scan splits. Each partition
-- contains (1,a), (1,b), (2,c) and joins only to itself. The probe needs
-- its key, partition and label. The build also reads the separate wide
-- payload, whose substring position comes from the probe.
CREATE TABLE ${case_db}.retained_self_join_source (
    p BIGINT NOT NULL,
    k BIGINT NOT NULL,
    label VARCHAR NOT NULL,
    payload VARCHAR NOT NULL
) WITH (partitioning = ARRAY['p'], format_version = 3);

INSERT INTO ${case_db}.retained_self_join_source
SELECT partitions.p, seed.k, seed.label, rpad(seed.label, 4096, 'x')
FROM TABLE(sequence(1, 12)) AS partitions(p)
CROSS JOIN (VALUES
    (BIGINT '1', 'a'),
    (BIGINT '1', 'b'),
    (BIGINT '2', 'c')
) AS seed(k, label);

SET SESSION task_concurrency = 4;
SET SESSION join_distribution_type = 'PARTITIONED';
-- Keep the written build side. This case is about its separate wide payload.
SET SESSION novarocks_disable_optimizer_rules = 'JoinCommutativity,ChooseHashJoinBuildSide';

-- @skip_result_check=true
-- @result_contains=SINK multicast
-- @result_contains=kind=cte-multicast delivery=retained
-- @result_contains=kind=cte-multicast delivery=coupled
-- @result_contains=columns=3 root_ordinals=
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
WITH shared AS (
    SELECT p, k, label, payload FROM ${case_db}.retained_self_join_source
)
SELECT l.k AS k,
       l.label AS probe_label,
       r.label AS build_label,
       l.label AS repeated_probe_label,
       min(substr(r.payload, l.k, 1)) AS payload_sample,
       count(*) AS copies
FROM shared AS l
LEFT JOIN shared AS r ON l.p = r.p AND l.k = r.k
GROUP BY l.k, l.label, r.label
ORDER BY l.k, l.label, r.label;

-- @order_sensitive=true
WITH shared AS (
    SELECT p, k, label, payload FROM ${case_db}.retained_self_join_source
)
SELECT l.k AS k,
       l.label AS probe_label,
       r.label AS build_label,
       l.label AS repeated_probe_label,
       min(substr(r.payload, l.k, 1)) AS payload_sample,
       count(*) AS copies
FROM shared AS l
LEFT JOIN shared AS r ON l.p = r.p AND l.k = r.k
GROUP BY l.k, l.label, r.label
ORDER BY l.k, l.label, r.label;
