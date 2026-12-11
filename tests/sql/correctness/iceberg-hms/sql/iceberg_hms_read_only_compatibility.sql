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
-- Spark owns all writes and cleanup. Refused SQL must leave the complete
-- namespace inventory and current HMS metadata pointers unchanged.

-- query 1
-- @result_contains=HMS_PREPARE_OK
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg-hms/fixture.py" verify-prepared iru7_${uuid0} --receipt ${hms_prepared_input_receipt}

-- query 2
-- @skip_result_check=true
-- @result_contains=ice_hms
SHOW CATALOGS LIKE 'ice_hms';

-- query 3
SELECT id, p FROM ice_hms.iru7_${uuid0}.v1 ORDER BY id;

-- query 4
SELECT id, p FROM ice_hms.iru7_${uuid0}.v2 ORDER BY id;

-- query 5
SELECT id, p FROM ice_hms.iru7_${uuid0}.v3 ORDER BY id;

-- query 6
SELECT COUNT(*) AS snapshots FROM ice_hms.iru7_${uuid0}."v2$snapshots";

-- query 7
SELECT content, COUNT(*) AS files FROM ice_hms.iru7_${uuid0}."v2$files" GROUP BY content ORDER BY content;

-- query 8
SELECT content, COUNT(*) AS files FROM ice_hms.iru7_${uuid0}."v3$files" GROUP BY content ORDER BY content;

-- query 9
SELECT id, p FROM ice_hms.iru7_${uuid0}.v2 FOR VERSION AS OF 'kept_branch' ORDER BY id;

-- query 10
SELECT id, p FROM ice_hms.iru7_${uuid0}.v2 FOR VERSION AS OF 'kept_tag' ORDER BY id;

-- query 11
-- @skip_result_check=true
-- @result_rows_where=snapshot_id=${hms_first_snapshot_id}
-- @result_rows_count=1
SELECT snapshot_id FROM ice_hms.iru7_${uuid0}."v2$snapshots" ORDER BY committed_at LIMIT 1;

-- query 12
SELECT id, p FROM ice_hms.iru7_${uuid0}.v2 FOR VERSION AS OF ${hms_first_snapshot_id} ORDER BY id;

-- query 13
-- @result_contains=INVENTORY_CAPTURED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg-hms/fixture.py" before iru7_${uuid0}

-- query 14
-- Create namespace
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
CREATE SCHEMA ice_hms.iru7_${uuid0}_new;

-- query 15
-- Drop namespace
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
DROP SCHEMA ice_hms.iru7_${uuid0} CASCADE;

-- query 16
-- Create table
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
CREATE TABLE ice_hms.iru7_${uuid0}.new_table (id BIGINT, p INT);

-- query 17
-- Create table like
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
CREATE TABLE ice_hms.iru7_${uuid0}.new_like (LIKE ice_hms.iru7_${uuid0}.v3);

-- query 18
-- Create table as select
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
CREATE TABLE ice_hms.iru7_${uuid0}.new_ctas AS SELECT id, p FROM ice_hms.iru7_${uuid0}.v3;

-- query 19
-- Drop table
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
DROP TABLE ice_hms.iru7_${uuid0}.v3 ;

-- query 20
-- Add schema field
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
ALTER TABLE ice_hms.iru7_${uuid0}.v3 ADD COLUMN added VARCHAR;

-- query 21
-- Rename schema field
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
ALTER TABLE ice_hms.iru7_${uuid0}.v3 RENAME COLUMN note TO renamed;

-- query 22
-- Modify schema field
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
ALTER TABLE ice_hms.iru7_${uuid0}.v3 ALTER COLUMN note SET DATA TYPE VARCHAR(128);

-- query 23
-- Drop schema field
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
ALTER TABLE ice_hms.iru7_${uuid0}.v3 DROP COLUMN note;

-- query 24
-- Set properties
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
ALTER TABLE ice_hms.iru7_${uuid0}.v3 SET PROPERTIES extra_properties = MAP(ARRAY['comment'], ARRAY['refused']);

-- query 25
-- Unset properties
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
ALTER TABLE ice_hms.iru7_${uuid0}.v3 EXECUTE unset_extra_properties(keys => ARRAY['write.delete.mode'], if_exists => false);

-- query 26
-- Add partition field
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
ALTER TABLE ice_hms.iru7_${uuid0}.v3 SET PROPERTIES partitioning = ARRAY['p', 'bucket(id, 4)'];

-- query 27
-- Drop partition field
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
ALTER TABLE ice_hms.iru7_${uuid0}.v3 SET PROPERTIES partitioning = ARRAY[];

-- query 28
-- Create branch
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
CREATE BRANCH rejected_branch IN TABLE ice_hms.iru7_${uuid0}.v3;

-- query 29
-- Drop branch
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
DROP BRANCH kept_branch IN TABLE ice_hms.iru7_${uuid0}.v2;

-- query 30
-- Create tag
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
ALTER TABLE ice_hms.iru7_${uuid0}.v3 EXECUTE create_tag(name => 'rejected_tag', replace => false, if_not_exists => false);

-- query 31
-- Drop tag
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
ALTER TABLE ice_hms.iru7_${uuid0}.v2 EXECUTE drop_tag(name => 'kept_tag', if_exists => false);

-- query 32
-- Append
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
INSERT INTO ice_hms.iru7_${uuid0}.v3 VALUES (4, 2, 'four');

-- query 33
-- Append from a query
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
INSERT INTO ice_hms.iru7_${uuid0}.v3 SELECT * FROM ice_hms.iru7_${uuid0}.v1;

-- query 34
-- Position or vector row delta
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
DELETE FROM ice_hms.iru7_${uuid0}.v3 WHERE id = 2;

-- query 35
-- Equality row delta
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
ALTER TABLE ice_hms.iru7_${uuid0}.v2 EXECUTE add_equality_delete(columns => ARRAY['id'], rows => ARRAY[ROW(2)]);

-- query 36
-- DELETE against a v2 table
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
DELETE FROM ice_hms.iru7_${uuid0}.v2 WHERE id = 2;

-- query 37
-- Row mutation
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
UPDATE ice_hms.iru7_${uuid0}.v3 SET note = 'refused' WHERE id = 2;

-- query 38
-- Merge row mutation
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
MERGE INTO ice_hms.iru7_${uuid0}.v3 AS t USING ice_hms.iru7_${uuid0}.v1 AS s ON t.id = s.id WHEN MATCHED THEN UPDATE SET note = s.note WHEN NOT MATCHED THEN INSERT (id,p,note) VALUES (s.id,s.p,s.note);

-- query 39
-- Truncate
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
TRUNCATE TABLE ice_hms.iru7_${uuid0}.v3;

-- query 40
-- Register files
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
ALTER TABLE ice_hms.iru7_${uuid0}.v2 EXECUTE add_files(location => '${iceberg_hms_warehouse}/iru7/iru7_${uuid0}/v1/data');

-- query 41
-- Expire snapshots
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
ALTER TABLE ice_hms.iru7_${uuid0}.v3 EXECUTE expire_snapshots(retention_threshold => '7d', retain_last => 1, clean_expired_metadata => true);

-- query 42
-- Optimize manifests
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
ALTER TABLE ice_hms.iru7_${uuid0}.v3 EXECUTE optimize_manifests;

-- query 43
-- Remove orphan files
-- Governed preparation preserves the original HMS refusal through its safe typed projection.
-- @expect_sql_code=query.execution.unsupported
-- @expect_sql_phase=Execution
-- @expect_error=[query.execution.unsupported] table-maintenance original operation failed
ALTER TABLE ice_hms.iru7_${uuid0}.v3 EXECUTE remove_orphan_files(retention_threshold => '7d');

-- query 44
-- @expect_trino_error=PROCEDURE_NOT_FOUND,USER_ERROR
-- @expect_error=Procedure not registered: system.rewrite_data_files
CALL ice_hms.system.rewrite_data_files("table" => 'iru7_${uuid0}.v3', options => MAP(ARRAY['rewrite-all'], ARRAY['true']));

-- query 45
-- @expect_trino_error=PROCEDURE_NOT_FOUND,USER_ERROR
-- @expect_error=Procedure not registered: system.rewrite_position_delete_files
CALL ice_hms.system.rewrite_position_delete_files("table" => 'iru7_${uuid0}.v2', options => MAP(ARRAY['rewrite-all'], ARRAY['true']));

-- query 46
-- Optimize admission
-- @expect_sql_code=query.execution.unsupported
-- @expect_sql_phase=Execution
-- @expect_error=[query.execution.unsupported] table-maintenance original operation failed
ALTER TABLE ice_hms.iru7_${uuid0}.v3 EXECUTE optimize;

-- query 47
-- Analyze admission
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
ANALYZE ice_hms.iru7_${uuid0}.v3 WITH (columns = ARRAY['id']);

-- query 48
-- Create view
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
CREATE VIEW ice_hms.iru7_${uuid0}.new_view AS SELECT id FROM ice_hms.iru7_${uuid0}.v3;

-- query 49
-- Replace view
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
CREATE OR REPLACE VIEW ice_hms.iru7_${uuid0}.new_view AS SELECT id FROM ice_hms.iru7_${uuid0}.v3;

-- query 50
-- Drop view
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
DROP VIEW IF EXISTS ice_hms.iru7_${uuid0}.new_view;

-- query 51
-- @skip_result_check=true
USE ice_hms.iru7_${uuid0};

-- query 52
-- Application-document creation
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
CREATE MATERIALIZED VIEW agg_mv AS SELECT p, SUM(id) AS s FROM ice_hms.iru7_${uuid0}.v3 GROUP BY p;

-- query 53
-- Capability admission precedes the existence and occupancy probes.
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
DROP SCHEMA ice_hms.iru7_${uuid0} RESTRICT;

-- query 54
-- The initial inventory proved the sibling absent, and query 14 was refused.
-- @expect_error=Hive Metastore catalog is a read-only compatibility entry
DROP SCHEMA IF EXISTS ice_hms.iru7_${uuid0}_new RESTRICT;

-- query 55
-- @result_contains=INVENTORY_UNCHANGED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg-hms/fixture.py" after iru7_${uuid0}

-- query 56
SELECT id, p FROM ice_hms.iru7_${uuid0}.v3 ORDER BY id;

-- query 57
SELECT name FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_hms' AND schema_name = 'iru7_${uuid0}' AND name = 'agg_mv';

-- query 58
-- Spark's prepare action creates exactly v1, v2 and v3, with no views.
SELECT table_name AS table_name, table_type AS table_type
FROM ice_hms.information_schema.tables
WHERE table_catalog = 'ice_hms' AND table_schema = 'iru7_${uuid0}'
ORDER BY table_name;

-- query 59
-- HMS has no view enumeration capability, so it supplies no VIEW rows.
SELECT table_name
FROM ice_hms.information_schema.tables
WHERE table_schema = 'iru7_${uuid0}' AND table_type = 'VIEW'
ORDER BY table_name;

-- query 60
-- @cleanup=true
-- @result_contains=HMS_CLEANUP_OK
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg-hms/fixture.py" cleanup iru7_${uuid0}
