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
-- EXPLAIN ANALYZE says what held the first splits of each scan back. Only the
-- kind of each wait is checked, because its length differs between runs.

-- query 1
-- @skip_result_check=true
CREATE TABLE ice_rest.${case_db}.probe (id INTEGER, k INTEGER);

-- query 2
-- @skip_result_check=true
CREATE TABLE ice_rest.${case_db}.build (k INTEGER, flag VARCHAR);

-- query 3
-- @skip_result_check=true
INSERT INTO ice_rest.${case_db}.probe
SELECT CAST(n AS INTEGER), CAST(n % 600 AS INTEGER) FROM TABLE(sequence(1, 6000)) AS t (n);

-- query 4
-- @skip_result_check=true
INSERT INTO ice_rest.${case_db}.build
SELECT CAST(n AS INTEGER), IF(n IN (11, 29), 'Y', 'N') FROM TABLE(sequence(1, 600)) AS t (n);

-- query 5
-- @skip_result_check=true
ANALYZE ice_rest.${case_db}.probe;

-- query 6
-- @skip_result_check=true
ANALYZE ice_rest.${case_db}.build;

-- query 7
-- @skip_result_check=true
SET SESSION join_distribution_type = 'BROADCAST';

-- query 8
-- @skip_result_check=true
SET SESSION novarocks_global_runtime_filter_build_max_size = 10737418240;

-- query 9
-- @skip_result_check=true
SET SESSION novarocks_global_runtime_filter_probe_min_selectivity = 0.0;

-- query 10
-- @skip_result_check=true
SET SESSION ice_rest.dynamic_filtering_wait_timeout = '60s';

-- query 11
-- A plan that did not run has no waits.
-- @skip_result_check=true
-- @result_not_contains=splitWait
EXPLAIN SELECT count(*), sum(p.id) FROM ice_rest.${case_db}.probe p JOIN ice_rest.${case_db}.build b ON p.k = b.k WHERE b.flag = 'Y';

-- query 12
-- The build ends long before the limit. The probe also waits for its splits.
-- @skip_result_check=true
-- @result_contains=splitWait={builds=0.000ms (none), dynamicFilters=0.000ms (none)}
-- @result_contains=(finished), dynamicFilters=
-- @result_contains=: awaited, wait=
-- @result_contains=atFirstWait=exact, final=exact
EXPLAIN ANALYZE SELECT count(*), sum(p.id) FROM ice_rest.${case_db}.probe p JOIN ice_rest.${case_db}.build b ON p.k = b.k WHERE b.flag = 'Y';

-- query 13
SELECT count(*), sum(p.id) FROM ice_rest.${case_db}.probe p JOIN ice_rest.${case_db}.build b ON p.k = b.k WHERE b.flag = 'Y';

-- query 14
-- @skip_result_check=true
SET SESSION execution_policy = 'all-at-once';

-- query 15
-- Without phases only the filter holds the probe back.
-- @skip_result_check=true
-- @result_not_contains=(finished), dynamicFilters=
-- @result_contains=: awaited, wait=
-- @result_contains=atFirstWait=exact, final=exact
EXPLAIN ANALYZE SELECT count(*), sum(p.id) FROM ice_rest.${case_db}.probe p JOIN ice_rest.${case_db}.build b ON p.k = b.k WHERE b.flag = 'Y';

-- query 16
-- @skip_result_check=true
SET SESSION ice_rest.dynamic_filtering_wait_timeout = '0s';

-- query 17
-- No scan waits, and a filter still reports how it ended.
-- @skip_result_check=true
-- @result_not_contains=(finished)
-- @result_contains=: no wait, wait=0.000ms (none)
EXPLAIN ANALYZE SELECT count(*), sum(p.id) FROM ice_rest.${case_db}.probe p JOIN ice_rest.${case_db}.build b ON p.k = b.k WHERE b.flag = 'Y';

-- query 18
SELECT count(*), sum(p.id) FROM ice_rest.${case_db}.probe p JOIN ice_rest.${case_db}.build b ON p.k = b.k WHERE b.flag = 'Y';
