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

-- The predicate cannot establish a smaller build. The full BIGINT input exceeds 100 MB.
CREATE SCHEMA IF NOT EXISTS ${case_db};
USE ${case_db};
SET SESSION cost_estimation_worker_count = 3;
SET SESSION novarocks_disable_optimizer_rules = 'JoinCommutativity';
-- @non_trino=The verbose plan includes NovaRocks fragment placement and driver domains.
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
WITH big_probe AS (
    SELECT generate_series AS k
    FROM TABLE(sequence(1, 1000000)) AS generate_series(generate_series)
),
no_stats AS (
    SELECT k
    FROM (
        SELECT generate_series + 0 AS k
        FROM TABLE(sequence(1, 100000000)) AS generate_series(generate_series)
    ) projected
    WHERE k > 0
)
SELECT COUNT() AS cnt
FROM big_probe p JOIN no_stats b ON p.k = b.k;
