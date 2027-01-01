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

-- Time and UUID keys filter the scan by their logical value. Time bounds also
-- remove the data file of the other period. UUID keys only match exactly,
-- because writers do not agree on the order of UUID file bounds.

-- query 1
-- @skip_result_check=true
CREATE TABLE ice_rest.${case_db}.events (
  id INTEGER,
  wall TIMESTAMP(6),
  instant TIMESTAMP(6) WITH TIME ZONE,
  clock TIME(6),
  key UUID
);

-- query 2
-- @skip_result_check=true
CREATE TABLE ice_rest.${case_db}.picks (
  wall TIMESTAMP(6),
  instant TIMESTAMP(6) WITH TIME ZONE,
  clock TIME(6),
  key UUID
);

-- query 3
-- One INSERT writes one period, and no file mixes both.
-- @skip_result_check=true
INSERT INTO ice_rest.${case_db}.events
SELECT id, CAST(wall AS TIMESTAMP(6)), CAST(wall || ' UTC' AS TIMESTAMP(6) WITH TIME ZONE),
       CAST(clock AS TIME(6)), CAST(key AS UUID)
FROM (VALUES
  (1, '1969-12-31 23:59:59.999999', '00:00:00.000001', '7fffffff-ffff-ffff-ffff-ffffffffffff'),
  (2, '1969-12-31 23:59:59.999999', '00:00:00.000001', '80000000-0000-0000-0000-000000000000'),
  (3, '1960-01-01 00:00:00.000000', '00:00:01.000000', '00000000-0000-0000-0000-000000000001')
) AS t (id, wall, clock, key);

-- query 4
-- @skip_result_check=true
INSERT INTO ice_rest.${case_db}.events
SELECT id, CAST(wall AS TIMESTAMP(6)), CAST(wall || ' UTC' AS TIMESTAMP(6) WITH TIME ZONE),
       CAST(clock AS TIME(6)), CAST(key AS UUID)
FROM (VALUES
  (4, '2024-02-29 12:34:56.123456', '23:59:59.999999', 'ffffffff-ffff-ffff-ffff-ffffffffffff'),
  (5, '2024-02-29 12:34:56.123457', '23:59:59.999998', '7fffffff-ffff-ffff-ffff-ffffffffffff'),
  (6, NULL, NULL, NULL)
) AS t (id, wall, clock, key);

-- query 5
-- The instant is written in another zone than the probe rows.
-- @skip_result_check=true
INSERT INTO ice_rest.${case_db}.picks VALUES
  (TIMESTAMP '2024-02-29 12:34:56.123456', TIMESTAMP '2024-02-29 20:34:56.123456 +08:00',
   TIME '23:59:59.999999', UUID '7fffffff-ffff-ffff-ffff-ffffffffffff'),
  (NULL, NULL, NULL, NULL);

-- query 6
-- @skip_result_check=true
ANALYZE ice_rest.${case_db}.events;

-- query 7
-- @skip_result_check=true
ANALYZE ice_rest.${case_db}.picks;

-- query 8
-- @skip_result_check=true
SET SESSION novarocks_global_runtime_filter_build_max_size = 10737418240;

-- query 9
-- @skip_result_check=true
SET SESSION novarocks_global_runtime_filter_probe_min_selectivity = 0.0;

-- query 10
-- @skip_result_check=true
SET SESSION ice_rest.dynamic_filtering_wait_timeout = '20s';

-- query 11
SELECT e.id FROM ice_rest.${case_db}.events e JOIN ice_rest.${case_db}.picks p ON e.wall = p.wall ORDER BY e.id;

-- query 12
-- @skip_result_check=true
-- @result_contains=ConnectorWholeFilesPruned=1
EXPLAIN ANALYZE
SELECT e.id FROM ice_rest.${case_db}.events e JOIN ice_rest.${case_db}.picks p ON e.wall = p.wall ORDER BY e.id;

-- query 13
SELECT e.id FROM ice_rest.${case_db}.events e JOIN ice_rest.${case_db}.picks p ON e.instant = p.instant ORDER BY e.id;

-- query 14
-- @skip_result_check=true
-- @result_contains=ConnectorWholeFilesPruned=1
EXPLAIN ANALYZE
SELECT e.id FROM ice_rest.${case_db}.events e JOIN ice_rest.${case_db}.picks p ON e.instant = p.instant ORDER BY e.id;

-- query 15
SELECT e.id FROM ice_rest.${case_db}.events e JOIN ice_rest.${case_db}.picks p ON e.clock = p.clock ORDER BY e.id;

-- query 16
-- @skip_result_check=true
-- @result_contains=ConnectorWholeFilesPruned=1
EXPLAIN ANALYZE
SELECT e.id FROM ice_rest.${case_db}.events e JOIN ice_rest.${case_db}.picks p ON e.clock = p.clock ORDER BY e.id;

-- query 17
-- Both files hold the key, on either side of the sign change of its bytes.
SELECT e.id FROM ice_rest.${case_db}.events e JOIN ice_rest.${case_db}.picks p ON e.key = p.key ORDER BY e.id;

-- query 18
-- NULL matches NULL here, so a file of only other times still has to be read
-- when it may hold a NULL.
SELECT e.id
FROM ice_rest.${case_db}.events e JOIN ice_rest.${case_db}.picks p ON e.wall IS NOT DISTINCT FROM p.wall
ORDER BY e.id;

-- query 19
-- A preserved probe row survives without a partner.
SELECT e.id, p.wall IS NOT NULL
FROM ice_rest.${case_db}.events e LEFT JOIN ice_rest.${case_db}.picks p ON e.wall = p.wall AND e.id <> 4
ORDER BY e.id;
