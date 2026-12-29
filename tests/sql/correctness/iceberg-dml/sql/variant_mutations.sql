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
-- @expect_error_tier=drift
-- Rewrites preserve the entire typed value, including an omitted assignment.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA IF NOT EXISTS ice_rest.${case_db};
DROP TABLE IF EXISTS ${case_db}.s_v3_variant_mut ;
CREATE TABLE ${case_db}.s_v3_variant_mut (id BIGINT, new_id BIGINT) WITH (format_version = 3);
INSERT INTO ${case_db}.s_v3_variant_mut VALUES ROW(3,30);

-- query 2
-- @result_contains=ICEBERG_TABLE_CHANGED
-- Start from an externally created table.
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' '${case_db}' 't_v3_variant_mut' create id long v variant --property format-version=3 --property write.row-lineage=true

-- query 3
-- @skip_result_check=true
INSERT INTO ice_rest.${case_db}.t_v3_variant_mut VALUES
    (1, CAST(DECIMAL '1.23' AS VARIANT)), (3, CAST(DECIMAL '3.45' AS VARIANT));
UPDATE ice_rest.${case_db}.t_v3_variant_mut SET id = 10 WHERE id = 1;

-- query 4
-- @skip_result_check=true
MERGE INTO ice_rest.${case_db}.t_v3_variant_mut t USING ${case_db}.s_v3_variant_mut s
ON t.id = s.id WHEN MATCHED THEN UPDATE SET id = s.new_id;

-- query 5
-- @skip_result_check=true
MERGE INTO ice_rest.${case_db}.t_v3_variant_mut t USING ${case_db}.s_v3_variant_mut s
ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id,v) VALUES (s.id,NULL);

-- query 6
-- @skip_result_check=true
INSERT INTO ice_rest.${case_db}.t_v3_variant_mut VALUES ROW(20,CAST(JSON '{"a":20}' AS VARIANT));

-- query 7
SELECT id, TRY_CAST(v AS DECIMAL(4,2)) AS price, v IS NULL AS absent
FROM ice_rest.${case_db}.t_v3_variant_mut WHERE id <> 20 ORDER BY id;

-- query 8
-- @skip_result_check=true
DELETE FROM ice_rest.${case_db}.t_v3_variant_mut WHERE id = 2;
TRUNCATE TABLE ice_rest.${case_db}.t_v3_variant_mut;

-- query 9
SELECT COUNT(*) AS remaining_rows FROM ice_rest.${case_db}.t_v3_variant_mut;

-- query 10
-- @expect_error=does not support writing Iceberg Variant values
ALTER TABLE ice_rest.${case_db}.t_v3_variant_mut EXECUTE add_equality_delete(columns => ARRAY['v'], rows => ARRAY[ROW(NULL)]);

-- query 11
-- @expect_error=variant columns cannot appear in the partition spec
CREATE TABLE ${case_db}.t_v3_variant_partition_bad (id BIGINT,v VARIANT) WITH (partitioning = ARRAY['v'], format_version = 3);

-- query 12
-- @expect_error=variant columns cannot appear in the partition spec
ALTER TABLE ice_rest.${case_db}.t_v3_variant_mut SET PROPERTIES partitioning = ARRAY['v'];

-- query 13
-- @result_contains=ICEBERG_TABLE_CHANGED
-- Start from an externally created table.
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' '${case_db}' 't_v3_variant_part_mut' create id long region string v variant --partition 'identity(region)' --property format-version=3

-- query 14
-- @skip_result_check=true
INSERT INTO ice_rest.${case_db}.t_v3_variant_part_mut
VALUES ROW(4,'us',CAST(JSON '{"a":4}' AS VARIANT));

-- query 15
-- @skip_result_check=true
DROP TABLE ice_rest.${case_db}.t_v3_variant_mut ;
DROP TABLE ${case_db}.s_v3_variant_mut ;
DROP TABLE ice_rest.${case_db}.t_v3_variant_part_mut ;
DROP SCHEMA ice_rest.${case_db};
