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

-- Every value (including NULL) has duplicates across the source partitions.
-- DISTINCT INTERSECT keeps 1, 4 and NULL. DISTINCT EXCEPT keeps 2 and 3.
CREATE TABLE ${case_db}.retained_set_source (
    p BIGINT NOT NULL,
    x BIGINT,
    in_subset BOOLEAN NOT NULL
) WITH (partitioning = ARRAY['p'], format_version = 3);

INSERT INTO ${case_db}.retained_set_source
SELECT partitions.p, seed.x, seed.in_subset
FROM TABLE(sequence(1, 12)) AS partitions(p)
CROSS JOIN (VALUES
    (BIGINT '1', true),
    (BIGINT '1', false),
    (BIGINT '2', false),
    (BIGINT '2', false),
    (BIGINT '3', false),
    (BIGINT '4', true),
    (BIGINT '4', true),
    (CAST(NULL AS BIGINT), true),
    (CAST(NULL AS BIGINT), false)
) AS seed(x, in_subset);

SET SESSION novarocks_pipeline_dop = 4;

-- @skip_result_check=true
-- @result_contains=SINK multicast
-- @result_contains=kind=cte-multicast delivery=retained
-- @result_contains=kind=cte-multicast delivery=coupled
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
WITH shared AS (
    SELECT x, in_subset FROM ${case_db}.retained_set_source
)
SELECT result.x
FROM (
    SELECT x FROM shared
    INTERSECT
    SELECT x FROM shared WHERE in_subset
) AS result
ORDER BY result.x NULLS LAST;

-- @order_sensitive=true
WITH shared AS (
    SELECT x, in_subset FROM ${case_db}.retained_set_source
)
SELECT result.x
FROM (
    SELECT x FROM shared
    INTERSECT
    SELECT x FROM shared WHERE in_subset
) AS result
ORDER BY result.x NULLS LAST;

-- @skip_result_check=true
-- @result_contains=SINK multicast
-- @result_contains=kind=cte-multicast delivery=retained
-- @result_contains=kind=cte-multicast delivery=coupled
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
WITH shared AS (
    SELECT x, in_subset FROM ${case_db}.retained_set_source
)
SELECT result.x
FROM (
    SELECT x FROM shared
    EXCEPT
    SELECT x FROM shared WHERE in_subset
) AS result
ORDER BY result.x NULLS LAST;

-- @order_sensitive=true
WITH shared AS (
    SELECT x, in_subset FROM ${case_db}.retained_set_source
)
SELECT result.x
FROM (
    SELECT x FROM shared
    EXCEPT
    SELECT x FROM shared WHERE in_subset
) AS result
ORDER BY result.x NULLS LAST;
