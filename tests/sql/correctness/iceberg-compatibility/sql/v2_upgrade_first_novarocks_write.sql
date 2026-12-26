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
-- @sequential=true
-- Historical V2 manifests have no row-ID range. The first NovaRocks V3
-- publication with output must assign every carried manifest before allocating new rows.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA IF NOT EXISTS ice_rest_add_files.${case_db};
CREATE TABLE ice_rest_add_files.${case_db}.up_unpartitioned_${uuid0} (id BIGINT, category VARCHAR) WITH (format_version = 2);
CREATE TABLE ice_rest_add_files.${case_db}.up_partitioned_${uuid0} (id BIGINT, category VARCHAR) WITH (format_version = 2, partitioning = ARRAY['category']);
INSERT INTO ice_rest_add_files.${case_db}.up_unpartitioned_${uuid0} VALUES ROW(1,'a'),ROW(2,'b');
INSERT INTO ice_rest_add_files.${case_db}.up_unpartitioned_${uuid0} VALUES ROW(3,'a'),ROW(4,'b');
INSERT INTO ice_rest_add_files.${case_db}.up_partitioned_${uuid0} VALUES ROW(1,'a'),ROW(2,'b');
INSERT INTO ice_rest_add_files.${case_db}.up_partitioned_${uuid0} VALUES ROW(3,'a'),ROW(4,'b');

-- query 2
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' '${case_db}' 'up_unpartitioned_${uuid0}' upgrade 3
python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' '${case_db}' 'up_unpartitioned_${uuid0}' set-properties write.row-lineage=true
python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' '${case_db}' 'up_partitioned_${uuid0}' upgrade 3
python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' '${case_db}' 'up_partitioned_${uuid0}' set-properties write.row-lineage=true

-- query 3
-- @skip_result_check=true
INSERT INTO ice_rest_add_files.${case_db}.up_unpartitioned_${uuid0} SELECT 99,'empty' WHERE FALSE;
INSERT INTO ice_rest_add_files.${case_db}.up_partitioned_${uuid0} VALUES ROW(5,'c');

-- query 4
SELECT 'empty-insert' AS first_write, COUNT(*) AS total_rows, COUNT(_row_id) AS assigned_rows, COUNT(DISTINCT _row_id) AS unique_rows
FROM ice_rest_add_files.${case_db}.up_unpartitioned_${uuid0}
UNION ALL
SELECT 'insert' AS first_write, COUNT(*) AS total_rows, COUNT(_row_id) AS assigned_rows, COUNT(DISTINCT _row_id) AS unique_rows
FROM ice_rest_add_files.${case_db}.up_partitioned_${uuid0}
ORDER BY first_write;

-- query 5
-- @skip_result_check=true
INSERT INTO ice_rest_add_files.${case_db}.up_unpartitioned_${uuid0} VALUES ROW(5,'c');

-- query 6
-- @result_contains=HISTORICAL_ALLOCATION_OK
shell: python3 - '${iceberg_rest_uri}/v1/namespaces/${case_db}/tables' '${uuid0}' <<'PYTHON'
import json
import sys
from urllib.request import urlopen

for name in ("unpartitioned", "partitioned"):
    with urlopen(f"{sys.argv[1]}/up_{name}_{sys.argv[2]}", timeout=15) as response:
        metadata = json.load(response)["metadata"]
    assert metadata["format-version"] == 3 and metadata["next-row-id"] == 5, name
    # The first v3 commit with output allocates the historical rows and its own row.
    numbered = [item for item in metadata["snapshots"] if "first-row-id" in item]
    first, = numbered
    assert first["snapshot-id"] == metadata["current-snapshot-id"], name
    assert (first["first-row-id"], first["added-rows"]) == (0, 5), first
print("HISTORICAL_ALLOCATION_OK")
PYTHON

-- query 7
-- The files cover the whole allocated range without overlap.
SELECT 'unpartitioned' AS source, array_agg(_row_id ORDER BY _row_id) AS row_ids FROM ice_rest_add_files.${case_db}.up_unpartitioned_${uuid0}
UNION ALL
SELECT 'partitioned' AS source, array_agg(_row_id ORDER BY _row_id) AS row_ids FROM ice_rest_add_files.${case_db}.up_partitioned_${uuid0}
ORDER BY source;

-- query 8
-- @skip_result_check=true
DROP TABLE ice_rest_add_files.${case_db}.up_unpartitioned_${uuid0} ;
DROP TABLE ice_rest_add_files.${case_db}.up_partitioned_${uuid0} ;
