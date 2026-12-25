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

-- The counts cover every query since the coordinator started, so other cases
-- add to them. Only lower bounds are stable.
CREATE TABLE ${case_db}.a (k BIGINT);
CREATE TABLE ${case_db}.b (k BIGINT, m BIGINT);
CREATE TABLE ${case_db}.c (m BIGINT);
INSERT INTO ${case_db}.a VALUES (1), (2);
INSERT INTO ${case_db}.b VALUES (1, 1), (2, 2), (3, 3);
INSERT INTO ${case_db}.c VALUES (1), (2), (3);
SELECT count(*) FROM ${case_db}.a a JOIN ${case_db}.b b ON a.k = b.k JOIN ${case_db}.c c ON b.m = c.m;

SELECT column_name, data_type FROM system.information_schema.columns
WHERE table_schema = 'runtime' AND table_name = 'optimizer_rule_stats'
ORDER BY ordinal_position;

-- The average is in microseconds and the percentiles are in nanoseconds. Half
-- the smallest percentile leaves room for the rounding of the digest.
SELECT rule_name, invocations > 0 AS ran, matches > 0 AS changed, failures,
    cardinality(time_distribution_percentiles) AS percentiles,
    average_time * 1000 >= time_distribution_percentiles[DOUBLE '0.0'] / 2 AS same_time
FROM system.runtime.optimizer_rule_stats WHERE rule_name = 'ReorderJoins';

-- Steps that run once over the whole plan are reported per query only.
SELECT count(*) AS steps FROM system.runtime.optimizer_rule_stats
WHERE rule_name IN ('CostBasedSearch', 'CommonSubexpressionReuse', 'RuntimeFilterPushDown');
