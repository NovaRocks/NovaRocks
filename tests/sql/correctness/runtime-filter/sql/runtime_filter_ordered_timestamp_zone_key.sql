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

-- @order_sensitive=true
-- Test Objective:
-- 1. The ordered filter on the Iceberg metadata scan uses its declared
--    zoned timestamp key.
-- 2. Returning only the group count keeps the oracle independent of timestamps.
-- CTAS commits a single snapshot, so two commits cannot share a timestamp.
-- Both queries return one without exposing IDs or wall-clock timestamps.
DROP TABLE IF EXISTS ${case_db}.rf_ordered_timestamp_zone;
CREATE TABLE ${case_db}.rf_ordered_timestamp_zone (k) WITH (format_version = 3)
AS SELECT k FROM (VALUES (1), (2)) AS rows_to_scan(k);

SET SESSION novarocks_disable_optimizer_rules = 'PushDownTopNToPreAgg';
SET SESSION enable_dynamic_filtering = true;
-- @explain_contains=LOCAL TOP-N (limit=1, offset=0)
-- @explain_contains=HASH AGGREGATE (GLOBAL, group by: [rf_ordered_timestamp_zone$snapshots.committed_at])
-- @explain_contains=domain = OrderedBound
SELECT COUNT(*) AS snapshots_at_first_commit
FROM ${case_db}."rf_ordered_timestamp_zone$snapshots"
GROUP BY committed_at ORDER BY committed_at LIMIT 1;

SET SESSION enable_dynamic_filtering = false;
SELECT COUNT(*) AS snapshots_at_first_commit
FROM ${case_db}."rf_ordered_timestamp_zone$snapshots"
GROUP BY committed_at ORDER BY committed_at LIMIT 1;

SET SESSION enable_dynamic_filtering = true;
SET SESSION novarocks_disable_optimizer_rules = '';
DROP TABLE ${case_db}.rf_ordered_timestamp_zone;
