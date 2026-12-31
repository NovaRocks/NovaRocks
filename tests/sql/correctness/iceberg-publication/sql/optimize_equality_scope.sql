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
-- The same key exists in two specs. Pause an old-spec replacement and
-- introduce an equality delete on the destination, then on the source.
-- In both directions only the row outside that delete must survive.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};

-- query 2
-- @skip_result_check=true
CREATE TABLE ice_rest.ns_${uuid0}.orders_destination (id BIGINT, amount BIGINT, ds INTEGER)
WITH (format_version = 2, partitioning = ARRAY['bucket(id, 4)'], max_commit_retry = 3,
      extra_properties = MAP(ARRAY['commit.retry.min-wait-ms', 'commit.retry.max-wait-ms'], ARRAY['0', '0']));
INSERT INTO ice_rest.ns_${uuid0}.orders_destination VALUES (7, 120, 1);
ALTER TABLE ice_rest.ns_${uuid0}.orders_destination SET PROPERTIES partitioning = ARRAY['ds'];
INSERT INTO ice_rest.ns_${uuid0}.orders_destination VALUES (7, 150, 1);

-- query 3
-- @result_contains=RWM12_TRAFFIC_BASELINE_OK
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/iceberg-publication/verify_interleaving.py" baseline '${iceberg_rest_uri}' optimize_equality_scope_destination '${uuid0}'

-- query 4
-- @publication_catalog_fault=table-commit,before-requirement-check-hold-for-concurrent-shell
-- @publication_catalog_concurrent_shell=python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/iceberg-publication/verify_interleaving.py" maintenance-companion optimize_equality_scope_destination '${uuid0}' 'ns_${uuid0}.orders_destination' equality_destination
-- @expect_trino_error=ICEBERG_COMMIT_ERROR,EXTERNAL
-- @expect_error=Cannot commit, rewrite may change the scope of new equality delete:
ALTER TABLE ice_rest.ns_${uuid0}.orders_destination EXECUTE optimize WHERE "$partition" <> 'ds=1';

-- query 5
SELECT id, amount FROM ice_rest.ns_${uuid0}.orders_destination ORDER BY id;

-- query 6
-- @result_contains=RWM17B_SPARK_READBACK_OK
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/iceberg-publication/verify_interleaving.py" maintenance-finish '${iceberg_rest_uri}' optimize_equality_scope_destination '${uuid0}' 'ns_${uuid0}.orders_destination' 1 1 'id,amount' '[[7, 120]]' 'delete'

-- query 7
-- @skip_result_check=true
ALTER TABLE ice_rest.ns_${uuid0}.orders_destination EXECUTE optimize WHERE "$partition" <> 'ds=1';

-- query 8
-- @skip_result_check=true
CREATE TABLE ice_rest.ns_${uuid0}.orders_source (id BIGINT, amount BIGINT, ds INTEGER)
WITH (format_version = 2, partitioning = ARRAY['bucket(id, 4)'], max_commit_retry = 3,
      extra_properties = MAP(ARRAY['commit.retry.min-wait-ms', 'commit.retry.max-wait-ms'], ARRAY['0', '0']));
INSERT INTO ice_rest.ns_${uuid0}.orders_source VALUES (7, 120, 1);
ALTER TABLE ice_rest.ns_${uuid0}.orders_source SET PROPERTIES partitioning = ARRAY['ds'];
INSERT INTO ice_rest.ns_${uuid0}.orders_source VALUES (7, 150, 1);

-- query 9
-- @result_contains=RWM12_TRAFFIC_BASELINE_OK
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/iceberg-publication/verify_interleaving.py" baseline '${iceberg_rest_uri}' optimize_equality_scope_source '${uuid0}'

-- query 10
-- @publication_catalog_fault=table-commit,before-requirement-check-hold-for-concurrent-shell
-- @publication_catalog_concurrent_shell=python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/iceberg-publication/verify_interleaving.py" maintenance-companion optimize_equality_scope_source '${uuid0}' 'ns_${uuid0}.orders_source' equality_source
-- @expect_trino_error=ICEBERG_COMMIT_ERROR,EXTERNAL
-- @expect_error=Cannot commit, rewrite may change the scope of new equality delete:
ALTER TABLE ice_rest.ns_${uuid0}.orders_source EXECUTE optimize WHERE "$partition" <> 'ds=1';

-- query 11
SELECT id, amount FROM ice_rest.ns_${uuid0}.orders_source ORDER BY id;

-- query 12
-- @result_contains=RWM17B_SPARK_READBACK_OK
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/iceberg-publication/verify_interleaving.py" maintenance-finish '${iceberg_rest_uri}' optimize_equality_scope_source '${uuid0}' 'ns_${uuid0}.orders_source' 1 1 'id,amount' '[[7, 150]]' 'delete'

-- query 13
-- @skip_result_check=true
ALTER TABLE ice_rest.ns_${uuid0}.orders_source EXECUTE optimize WHERE "$partition" <> 'ds=1';

-- query 14
-- After retry the surviving source row has moved to the current spec.
-- A delete at the same sequence must not hide it.
SELECT amount, "$partition" AS part FROM ice_rest.ns_${uuid0}.orders_destination
UNION ALL
SELECT amount, "$partition" AS part FROM ice_rest.ns_${uuid0}.orders_source
ORDER BY amount;

-- query 15
-- @cleanup=true
-- @skip_result_check=true
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0} CASCADE;
