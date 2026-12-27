-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements. See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership. The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License. You may obtain a copy of the License at
--
-- http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied. See the License for the
-- specific language governing permissions and limitations
-- under the License.

-- @order_sensitive=true
-- @sequential=true

-- query 1
-- @skip_result_check=true
CREATE SCHEMA IF NOT EXISTS ice_rest_add_files.${case_db};
CREATE TABLE ice_rest_add_files.${case_db}.variant_rejected_${uuid0} (id INTEGER NOT NULL) WITH (format_version = 3);
INSERT INTO ice_rest_add_files.${case_db}.variant_rejected_${uuid0} VALUES 1, 2, 3;

-- query 2
-- NovaRocks does not create Variant columns.
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' '${case_db}' 'variant_rejected_${uuid0}' add-column v variant

-- query 3
-- @expect_error_tier=drift
-- @expect_error=Iceberg Variant writes are not supported
INSERT INTO ice_rest_add_files.${case_db}.variant_rejected_${uuid0} VALUES ROW(9,CAST(JSON '1' AS VARIANT));

-- query 4
-- @expect_error_tier=drift
-- @expect_error=Iceberg Variant writes are not supported
UPDATE ice_rest_add_files.${case_db}.variant_rejected_${uuid0} SET id=99 WHERE id=1;

-- query 5
-- @expect_error_tier=drift
-- @expect_error=Iceberg Variant writes are not supported
MERGE INTO ice_rest_add_files.${case_db}.variant_rejected_${uuid0} t USING (SELECT 1 AS id) s ON t.id=s.id WHEN NOT MATCHED THEN INSERT (id,v) VALUES (s.id,NULL);

-- query 6
-- OPTIMIZE reports the connector schema refusal within the statement.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.variant_rejected_${uuid0} EXECUTE optimize;

-- query 7
-- ADD FILES checks the target format version before inspecting the source or the schema.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.variant_rejected_${uuid0} EXECUTE add_files(location => 's3://warehouse/iru9-does-not-exist-${uuid0}', format => 'PARQUET');

-- query 8
-- The ordinary id column has no Variant semantics. REST staging admission
-- must still reject this property before probing or staging the target.
-- @expect_error_tier=drift
-- @expect_error=write.parquet.variant-shredding.
CREATE TABLE ice_rest_add_files.${case_db}.shredding_ctas_rejected_${uuid0} WITH (extra_properties = MAP(ARRAY['write.parquet.variant-shredding.payload'], ARRAY['a:int'])) AS SELECT 1 AS id;

-- query 9
-- REST staged creation must refuse the actual logical Variant result type
-- of the external table before staging a new target.
-- @expect_error_tier=drift
-- @expect_error=Iceberg Variant writes are not supported
CREATE TABLE ice_rest_add_files.${case_db}.variant_ctas_rejected_${uuid0} WITH (format_version = 3) AS SELECT id,v FROM ice_rest_add_files.${case_db}.variant_rejected_${uuid0};

-- query 10
-- No refused statement published a snapshot, changed the schema or left a table.
-- @result_contains=VARIANT_TABLE_UNCHANGED
shell: python3 - '${iceberg_rest_uri}/v1/namespaces/${case_db}/tables' 'variant_rejected_${uuid0}' <<'PYTHON'
import json
import sys
from urllib.request import urlopen

with urlopen(sys.argv[1], timeout=15) as response:
    names = {table["name"] for table in json.load(response)["identifiers"]}
assert names == {sys.argv[2]}, names
with urlopen("/".join(sys.argv[1:]), timeout=15) as response:
    metadata = json.load(response)["metadata"]
current, = [schema for schema in metadata["schemas"] if schema["schema-id"] == metadata["current-schema-id"]]
assert [(field["name"], field["type"]) for field in current["fields"]] == [("id", "int"), ("v", "variant")]
assert len(metadata["snapshots"]) == 1
print("VARIANT_TABLE_UNCHANGED")
PYTHON

-- query 11
-- LIKE keeps the external logical declaration and refuses its new target.
-- @expect_error_tier=drift
-- @expect_error=Iceberg Variant writes are not supported yet: table ice_rest_add_files.${case_db}.variant_like_rejected_${uuid0}, column v
CREATE TABLE ice_rest_add_files.${case_db}.variant_like_rejected_${uuid0} (LIKE ice_rest_add_files.${case_db}.variant_rejected_${uuid0});

-- query 12
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.variant_rejected_${uuid0} ADD COLUMN extra_variant VARIANT;

-- query 13
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.variant_rejected_${uuid0} ADD COLUMN extra_struct ROW(v VARIANT);

-- query 14
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE ice_rest_add_files.${case_db}.variant_rejected_${uuid0} ALTER COLUMN id SET DATA TYPE VARIANT;

-- query 15
-- Default-format CTAS refuses the same logical Variant as explicit-v3 query9.
-- @expect_error_tier=drift
-- @expect_error=Iceberg Variant writes are not supported yet: table ${case_db}.variant_default_ctas_rejected_${uuid0}, column v
CREATE TABLE ice_rest_add_files.${case_db}.variant_default_ctas_rejected_${uuid0} AS SELECT id,v FROM ice_rest_add_files.${case_db}.variant_rejected_${uuid0};

-- query 16
-- Existing external Variant permits ordinary metadata changes.
-- @skip_result_check=true
ALTER TABLE ice_rest_add_files.${case_db}.variant_rejected_${uuid0} ADD COLUMN note_text VARCHAR;
ALTER TABLE ice_rest_add_files.${case_db}.variant_rejected_${uuid0} RENAME COLUMN note_text TO note_renamed;
COMMENT ON COLUMN ice_rest_add_files.${case_db}.variant_rejected_${uuid0}.note_renamed IS 'ordinary metadata remains supported';
COMMENT ON COLUMN ice_rest_add_files.${case_db}.variant_rejected_${uuid0}.v IS 'external Variant remains readable';

-- query 17
-- A same-type declaration is a no-op under the Connector schema contract.
-- @skip_result_check=true
ALTER TABLE ice_rest_add_files.${case_db}.variant_rejected_${uuid0} ALTER COLUMN v SET DATA TYPE VARIANT;

-- query 18
SELECT id,v IS NULL AS v_is_null,note_renamed FROM ice_rest_add_files.${case_db}.variant_rejected_${uuid0} ORDER BY id;

-- query 19
-- @skip_result_check=true
ALTER TABLE ice_rest_add_files.${case_db}.variant_rejected_${uuid0} DROP COLUMN note_renamed;
ALTER TABLE ice_rest_add_files.${case_db}.variant_rejected_${uuid0} SET PROPERTIES extra_properties = MAP(ARRAY['iru9.metadata-control'], ARRAY['allowed']);
ALTER TABLE ice_rest_add_files.${case_db}.variant_rejected_${uuid0} EXECUTE unset_extra_properties(keys => ARRAY['iru9.metadata-control'], if_exists => false);

-- query 20
-- No refused statement published a snapshot, changed the schema or left a table.
-- @result_contains=VARIANT_TABLE_UNCHANGED
shell: python3 - '${iceberg_rest_uri}/v1/namespaces/${case_db}/tables' 'variant_rejected_${uuid0}' <<'PYTHON'
import json
import sys
from urllib.request import urlopen

with urlopen(sys.argv[1], timeout=15) as response:
    names = {table["name"] for table in json.load(response)["identifiers"]}
assert names == {sys.argv[2]}, names
with urlopen("/".join(sys.argv[1:]), timeout=15) as response:
    metadata = json.load(response)["metadata"]
current, = [schema for schema in metadata["schemas"] if schema["schema-id"] == metadata["current-schema-id"]]
assert [(field["name"], field["type"]) for field in current["fields"]] == [("id", "int"), ("v", "variant")]
assert len(metadata["snapshots"]) == 1
print("VARIANT_TABLE_UNCHANGED")
PYTHON

-- query 21
-- @skip_result_check=true
DROP TABLE ice_rest_add_files.${case_db}.variant_rejected_${uuid0} ;
