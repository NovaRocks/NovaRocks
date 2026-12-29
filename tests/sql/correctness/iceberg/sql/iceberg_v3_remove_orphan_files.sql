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
-- Exercise real orphan cleanup on an isolated REST table in the selected object store with GC
-- disabled, including the retained historical snapshot and a subsequent write.
-- The dedicated Iceberg IVM case checks the materialized-view table guard.

-- query 1
-- @skip_result_check=true
-- The runner creates this namespace in the bound REST catalog.
USE ice_rest.${case_db};

-- query 2
-- @skip_trino=statistics_collect_on_write is a NovaRocks table property.
-- @skip_result_check=true
CREATE TABLE ice_rest.${case_db}.orphan_gc_disabled (id INT, v VARCHAR)
WITH (
    format_version = 3,
    location = '${iceberg_rest_warehouse}/${case_db}/orphan_gc_disabled',
    gc_enabled = false,
    statistics_collect_on_write = true
);

-- query 3
-- @only_trino=true
-- @skip_result_check=true
CREATE TABLE ice_rest.${case_db}.orphan_gc_disabled (id INT, v VARCHAR)
WITH (
    format_version = 3,
    location = '${iceberg_rest_warehouse}/${case_db}/orphan_gc_disabled',
    gc_enabled = false
);

-- query 4
-- @skip_result_check=true
INSERT INTO ice_rest.${case_db}.orphan_gc_disabled VALUES ROW(1, 'history');

-- query 5
-- @skip_trino=Trino cannot create Iceberg tags.
-- @skip_result_check=true
ALTER TABLE ice_rest.${case_db}.orphan_gc_disabled
EXECUTE create_tag(name => 'before_cleanup', replace => false, if_not_exists => false);

-- query 6
-- @skip_result_check=true
INSERT INTO ice_rest.${case_db}.orphan_gc_disabled VALUES ROW(2, 'current');

-- query 7
-- @expect_error=Retention specified (1.00d) is shorter than the minimum retention configured in the system (7.00d). Minimum retention can be changed with iceberg.remove-orphan-files.min-retention configuration property or iceberg.remove_orphan_files_min_retention session property
ALTER TABLE ice_rest.${case_db}.orphan_gc_disabled EXECUTE remove_orphan_files(retention_threshold => '1d');

-- query 8
-- @iceberg_orphan_fixture=ice_rest.${case_db}.orphan_gc_disabled
-- @iceberg_orphan_fixture_absent=true
-- Protect two data files, two manifests, two manifest lists, four metadata
-- JSON files, and two Puffin statistics files. Scan those plus one orphan.
-- The fixture is installed before the step. The session statement completes
-- before EXECUTE freezes its cutoff. The strict equal-time boundary is
-- verified with independent file times in the Connector tests.
SET SESSION ice_rest.remove_orphan_files_min_retention = '0s';
ALTER TABLE ice_rest.${case_db}.orphan_gc_disabled EXECUTE remove_orphan_files(retention_threshold => '0s');

-- query 9
SELECT id, v FROM ice_rest.${case_db}.orphan_gc_disabled ORDER BY id;

-- query 10
-- @skip_trino=The branch or tag exists only in NovaRocks.
SELECT id, v FROM ice_rest.${case_db}.orphan_gc_disabled FOR VERSION AS OF 'before_cleanup' ORDER BY id;

-- query 11
-- @skip_result_check=true
CREATE TABLE ice_rest.${case_db}.empty_v2 (id INT) WITH (format_version = 2);

-- query 12
ALTER TABLE ice_rest.${case_db}.empty_v2 EXECUTE remove_orphan_files(retention_threshold => '0s');

-- query 13
-- @skip_result_check=true
RESET SESSION ice_rest.remove_orphan_files_min_retention;

-- query 14
-- @expect_error=table procedure 'REMOVE_ORPHAN_FILES' property 'older_than' does not exist
ALTER TABLE ice_rest.${case_db}.orphan_gc_disabled EXECUTE remove_orphan_files(older_than => 1700000000000);

-- query 15
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
ALTER TABLE ice_rest.${case_db}.orphan_gc_disabled@dev EXECUTE remove_orphan_files(retention_threshold => '7d');

-- query 16
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
ALTER TABLE ice_rest.${case_db}.orphan_gc_disabled REMOVE ORPHAN FILES OLDER THAN '2020-01-01 00:00:00' WHERE size_in_bytes < 100;

-- query 17
-- @skip_result_check=true
INSERT INTO ice_rest.${case_db}.orphan_gc_disabled VALUES ROW(3, 'after');

-- query 18
SELECT id, v FROM ice_rest.${case_db}.orphan_gc_disabled ORDER BY id;

-- query 19
-- @cleanup=true
-- @skip_result_check=true
DROP SCHEMA IF EXISTS ice_rest.${case_db} CASCADE;
