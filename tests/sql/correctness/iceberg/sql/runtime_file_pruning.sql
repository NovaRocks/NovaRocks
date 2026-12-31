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

-- @sequential=true
-- @order_sensitive=true
-- RFD-6 activates native runtime-filter deployment. Validate that the Iceberg
-- join preserves results and reports active filter application instead of the
-- retired RFD-5B dormancy seam.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.runtime_prune_db_${uuid0};

-- query 2
-- @skip_result_check=true
CREATE TABLE ice_rest.runtime_prune_db_${uuid0}.build_${uuid0} (
  k1 INT
);

-- query 3
-- @skip_result_check=true
CREATE TABLE ice_rest.runtime_prune_db_${uuid0}.probe_${uuid0} (
  k1 INT,
  payload VARCHAR
);

-- query 4
-- @skip_result_check=true
INSERT INTO ice_rest.runtime_prune_db_${uuid0}.build_${uuid0} VALUES
  ROW(100),
  ROW(101);

-- query 5
-- Keep this cold range in its own Iceberg data file so runtime file pruning has
-- a whole-file miss to remove.
-- @skip_result_check=true
INSERT INTO ice_rest.runtime_prune_db_${uuid0}.probe_${uuid0} VALUES
  ROW(1, 'cold-1'),
  ROW(2, 'cold-2');

-- query 6
-- @skip_result_check=true
INSERT INTO ice_rest.runtime_prune_db_${uuid0}.probe_${uuid0} VALUES
  ROW(100, 'hot-100'),
  ROW(101, 'hot-101');

-- query 7
-- @skip_result_check=true
ANALYZE ice_rest.runtime_prune_db_${uuid0}.build_${uuid0};

-- query 8
-- @skip_result_check=true
ANALYZE ice_rest.runtime_prune_db_${uuid0}.probe_${uuid0};

-- query 9
-- @skip_result_check=true
SET SESSION novarocks_global_runtime_filter_build_max_size = 10737418240;

-- query 10
-- @skip_result_check=true
SET SESSION novarocks_global_runtime_filter_probe_min_selectivity = 0.0;

-- query 11
-- @skip_result_check=true
SET SESSION ice_rest.dynamic_filtering_wait_timeout = '20s';

-- query 12
SELECT p.k1, p.payload
FROM ice_rest.runtime_prune_db_${uuid0}.probe_${uuid0} p
JOIN ice_rest.runtime_prune_db_${uuid0}.build_${uuid0} b
  ON p.k1 = b.k1
ORDER BY p.k1;

-- query 13
-- @skip_result_check=true
-- @result_contains=Profile: tasks=
-- @result_not_contains=RuntimeFilterDormancy:
-- @result_contains=ConnectorWholeFilesPruned=1
-- @result_contains=ConnectorPageSourcesOpened=2
-- @result_contains=HASH JOIN
EXPLAIN ANALYZE
SELECT p.k1, p.payload
FROM ice_rest.runtime_prune_db_${uuid0}.probe_${uuid0} p
JOIN ice_rest.runtime_prune_db_${uuid0}.build_${uuid0} b
  ON p.k1 = b.k1
ORDER BY p.k1;

-- query 14
-- One INSERT covers every bucket, so the manifest has nothing to prune. The key
-- range of each file also spans both build keys. Only the bucket of a file
-- tells that it cannot match.
-- @skip_result_check=true
CREATE TABLE ice_rest.runtime_prune_db_${uuid0}.buckets (k1 INT, payload VARCHAR) WITH (partitioning = ARRAY['bucket(k1, 8)']);

-- query 15
-- @skip_result_check=true
INSERT INTO ice_rest.runtime_prune_db_${uuid0}.buckets
SELECT n, concat('row-', CAST(n AS VARCHAR)) FROM TABLE(sequence(1, 64)) AS t (n);

-- query 16
-- @skip_result_check=true
CREATE TABLE ice_rest.runtime_prune_db_${uuid0}.bucket_keys (k1 INT);

-- query 17
-- @skip_result_check=true
INSERT INTO ice_rest.runtime_prune_db_${uuid0}.bucket_keys VALUES 30, 37;

-- query 18
-- @skip_result_check=true
ANALYZE ice_rest.runtime_prune_db_${uuid0}.buckets;

-- query 19
-- @skip_result_check=true
ANALYZE ice_rest.runtime_prune_db_${uuid0}.bucket_keys;

-- query 20
-- The transform gives the expected number of files on its own.
SELECT count(DISTINCT "$path") AS files,
       count(DISTINCT IF(ice_rest.system.bucket(k1, 8) IN (ice_rest.system.bucket(30, 8), ice_rest.system.bucket(37, 8)), "$path")) AS matching
FROM ice_rest.runtime_prune_db_${uuid0}.buckets;

-- query 21
SELECT p.k1, p.payload
FROM ice_rest.runtime_prune_db_${uuid0}.buckets p JOIN ice_rest.runtime_prune_db_${uuid0}.bucket_keys b ON p.k1 = b.k1
ORDER BY p.k1;

-- query 22
-- The build side opens the third file.
-- @skip_result_check=true
-- @result_contains=ConnectorWholeFilesPruned=6
-- @result_contains=ConnectorPageSourcesOpened=3
EXPLAIN ANALYZE
SELECT p.k1, p.payload
FROM ice_rest.runtime_prune_db_${uuid0}.buckets p JOIN ice_rest.runtime_prune_db_${uuid0}.bucket_keys b ON p.k1 = b.k1
ORDER BY p.k1;

-- query 23
WITH SESSION enable_dynamic_filtering = false
SELECT p.k1, p.payload
FROM ice_rest.runtime_prune_db_${uuid0}.buckets p JOIN ice_rest.runtime_prune_db_${uuid0}.bucket_keys b ON p.k1 = b.k1
ORDER BY p.k1;

-- query 24
-- @skip_result_check=true
DROP TABLE ice_rest.runtime_prune_db_${uuid0}.buckets;

-- query 25
-- @skip_result_check=true
DROP TABLE ice_rest.runtime_prune_db_${uuid0}.bucket_keys;

-- query 26
-- @skip_result_check=true
DROP TABLE ice_rest.runtime_prune_db_${uuid0}.probe_${uuid0} ;

-- query 27
-- @skip_result_check=true
DROP TABLE ice_rest.runtime_prune_db_${uuid0}.build_${uuid0} ;

-- query 28
-- @skip_result_check=true
DROP SCHEMA ice_rest.runtime_prune_db_${uuid0};
