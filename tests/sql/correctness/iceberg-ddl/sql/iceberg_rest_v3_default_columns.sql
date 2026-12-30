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
-- Validate format-v3 default-value commit through REST: ADD COLUMN with DEFAULT
-- on a v3 table backfills initial-default for existing rows and materializes
-- write-default for new INSERTs that omit the column.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.iceberg_rest_def_db_${uuid0};

-- query 2
-- @skip_result_check=true
CREATE TABLE ice_rest.iceberg_rest_def_db_${uuid0}.t_def_${uuid0} (a INT) WITH (format_version = 3);

-- query 3
-- @skip_result_check=true
INSERT INTO ice_rest.iceberg_rest_def_db_${uuid0}.t_def_${uuid0} VALUES ROW(1), ROW(2);

-- query 4
-- @skip_result_check=true
ALTER TABLE ice_rest.iceberg_rest_def_db_${uuid0}.t_def_${uuid0}
  ADD COLUMN b INT DEFAULT 9;

-- query 5
-- Pre-existing rows must read b=9 via initial-default backfill.
SELECT a, b
  FROM ice_rest.iceberg_rest_def_db_${uuid0}.t_def_${uuid0}
  ORDER BY a;

-- query 6
-- @skip_result_check=true
-- INSERT omitting b must materialize write-default 9.
INSERT INTO ice_rest.iceberg_rest_def_db_${uuid0}.t_def_${uuid0} (a) VALUES ROW(3);

-- query 7
-- All 3 rows must read b=9.
SELECT a, b
  FROM ice_rest.iceberg_rest_def_db_${uuid0}.t_def_${uuid0}
  ORDER BY a;

-- query 8
-- @skip_result_check=true
DROP TABLE ice_rest.iceberg_rest_def_db_${uuid0}.t_def_${uuid0};

-- query 9
-- @skip_result_check=true
-- Negative path: ADD COLUMN with DEFAULT on v2 table must fail with format-version error.
CREATE TABLE ice_rest.iceberg_rest_def_db_${uuid0}.t_def_v2_${uuid0} (a INT);

-- query 10
-- @expect_error=format-version 3
ALTER TABLE ice_rest.iceberg_rest_def_db_${uuid0}.t_def_v2_${uuid0}
  ADD COLUMN b INT DEFAULT 5;

-- query 11
-- @skip_result_check=true
DROP TABLE ice_rest.iceberg_rest_def_db_${uuid0}.t_def_v2_${uuid0};

-- UUID defaults survive missing fields, explicit nulls and row-level rewrites.

-- query 12
-- @skip_result_check=true
CREATE TABLE ice_rest.iceberg_rest_def_db_${uuid0}.orders (id BIGINT, amount INTEGER) WITH (format_version = 3);

-- query 13
-- @skip_result_check=true
INSERT INTO ice_rest.iceberg_rest_def_db_${uuid0}.orders VALUES (7, 100);

-- query 14
-- @skip_result_check=true
ALTER TABLE ice_rest.iceberg_rest_def_db_${uuid0}.orders ADD COLUMN k UUID DEFAULT UUID '406caec7-68b9-4778-81b2-a12ece70c8b1';

-- query 15
-- @result_contains=ICEBERG_TABLE_CHANGED
-- An external writer changes only the default for newly omitted values.
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' 'iceberg_rest_def_db_${uuid0}' 'orders' set-write-default k '"20050910-1330-11e9-ffff-2a86e4085a59"'

-- query 16
-- @skip_result_check=true
INSERT INTO ice_rest.iceberg_rest_def_db_${uuid0}.orders (id,amount,k) VALUES (8, 101, NULL);

-- query 17
-- @skip_result_check=true
INSERT INTO ice_rest.iceberg_rest_def_db_${uuid0}.orders (id,amount) VALUES (9, 102);

-- query 18
SELECT id,k FROM ice_rest.iceberg_rest_def_db_${uuid0}.orders ORDER BY id;

-- query 19
-- @skip_result_check=true
UPDATE ice_rest.iceberg_rest_def_db_${uuid0}.orders SET amount = 120 WHERE id = 7;

-- query 20
-- @skip_result_check=true
MERGE INTO ice_rest.iceberg_rest_def_db_${uuid0}.orders t
USING (VALUES (9), (10)) s(id) ON t.id = s.id
WHEN MATCHED THEN UPDATE SET amount = 122
WHEN NOT MATCHED THEN INSERT (id,amount) VALUES (s.id,103);

-- query 21
SELECT id,amount,k FROM ice_rest.iceberg_rest_def_db_${uuid0}.orders ORDER BY id;

-- query 22
-- @skip_result_check=true
ALTER TABLE ice_rest.iceberg_rest_def_db_${uuid0}.orders EXECUTE optimize(file_size_threshold => '1MB');

-- query 23
SELECT id,amount,k FROM ice_rest.iceberg_rest_def_db_${uuid0}.orders ORDER BY id;

-- query 24
SELECT count(*) AS delete_files FROM ice_rest.iceberg_rest_def_db_${uuid0}."orders$files" WHERE content = 1;

-- query 25
-- @skip_result_check=true
CREATE TABLE ice_rest.iceberg_rest_def_db_${uuid0}.copies WITH (format_version = 2) AS
SELECT id, CAST(ROW(k) AS ROW(k UUID)) AS details, ARRAY[k] AS items, MAP(ARRAY['k'], ARRAY[k]) AS lookup FROM ice_rest.iceberg_rest_def_db_${uuid0}.orders;

-- query 26
-- @skip_result_check=true
UPDATE ice_rest.iceberg_rest_def_db_${uuid0}.copies SET id = 11 WHERE id = 7;

-- query 27
SELECT id, details.k AS k, items[1] AS item, lookup['k'] AS entry FROM ice_rest.iceberg_rest_def_db_${uuid0}.copies ORDER BY id;

-- query 28
-- @skip_result_check=true
DROP TABLE ice_rest.iceberg_rest_def_db_${uuid0}.copies;

-- query 29
-- @skip_result_check=true
DROP TABLE ice_rest.iceberg_rest_def_db_${uuid0}.orders;

-- query 30
-- @skip_result_check=true
DROP SCHEMA ice_rest.iceberg_rest_def_db_${uuid0};
