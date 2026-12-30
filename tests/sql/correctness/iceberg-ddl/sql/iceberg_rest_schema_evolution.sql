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
-- Validate REST updateSchema commit: ADD COLUMN, RENAME COLUMN, type widen
-- INT→BIGINT, DROP COLUMN. After each ALTER, SELECT verifies the new schema
-- and existing data are read back correctly.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.iceberg_rest_se_db_${uuid0};

-- query 2
-- @skip_result_check=true
CREATE TABLE ice_rest.iceberg_rest_se_db_${uuid0}.t_se_${uuid0} (id INT, v INT);

-- query 3
-- @skip_result_check=true
INSERT INTO ice_rest.iceberg_rest_se_db_${uuid0}.t_se_${uuid0} VALUES ROW(1, 10), ROW(2, 20);

-- query 4
-- @skip_result_check=true
ALTER TABLE ice_rest.iceberg_rest_se_db_${uuid0}.t_se_${uuid0} ADD COLUMN c VARCHAR;

-- query 5
-- @skip_result_check=true
INSERT INTO ice_rest.iceberg_rest_se_db_${uuid0}.t_se_${uuid0} VALUES ROW(3, 30, 'three');

-- query 6
-- Old rows must read c as NULL; new row must read c='three'.
SELECT id, v, c
  FROM ice_rest.iceberg_rest_se_db_${uuid0}.t_se_${uuid0}
  ORDER BY id;

-- query 7
-- @skip_result_check=true
ALTER TABLE ice_rest.iceberg_rest_se_db_${uuid0}.t_se_${uuid0} RENAME COLUMN v TO val;

-- query 8
-- After rename, val must read the original v values.
SELECT id, val, c
  FROM ice_rest.iceberg_rest_se_db_${uuid0}.t_se_${uuid0}
  ORDER BY id;

-- query 9
-- @skip_result_check=true
ALTER TABLE ice_rest.iceberg_rest_se_db_${uuid0}.t_se_${uuid0} ALTER COLUMN id SET DATA TYPE BIGINT;

-- query 10
-- After widen INT→BIGINT, existing values must be readable.
SELECT id, val, c
  FROM ice_rest.iceberg_rest_se_db_${uuid0}.t_se_${uuid0}
  ORDER BY id;

-- query 11
-- @skip_result_check=true
ALTER TABLE ice_rest.iceberg_rest_se_db_${uuid0}.t_se_${uuid0} DROP COLUMN c;

-- query 12
-- After DROP COLUMN c, only id and val remain.
SELECT id, val
  FROM ice_rest.iceberg_rest_se_db_${uuid0}.t_se_${uuid0}
  ORDER BY id;

-- query 13
-- @skip_result_check=true
DROP TABLE ice_rest.iceberg_rest_se_db_${uuid0}.t_se_${uuid0};

-- A missing field, an explicit NULL and an omitted write survive promotion.

-- query 14
-- @skip_result_check=true
CREATE TABLE ice_rest.iceberg_rest_se_db_${uuid0}.ratings (id BIGINT) WITH (format_version = 3);

-- query 15
-- @skip_result_check=true
INSERT INTO ice_rest.iceberg_rest_se_db_${uuid0}.ratings VALUES (7);

-- query 16
-- @skip_result_check=true
ALTER TABLE ice_rest.iceberg_rest_se_db_${uuid0}.ratings ADD COLUMN score INTEGER DEFAULT 7;

-- query 17
-- @result_contains=ICEBERG_TABLE_CHANGED
-- An external writer changes only the default for newly omitted values.
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' 'iceberg_rest_se_db_${uuid0}' 'ratings' set-write-default score '9'

-- query 18
-- @skip_result_check=true
INSERT INTO ice_rest.iceberg_rest_se_db_${uuid0}.ratings (id, score) VALUES (8, NULL);

-- query 19
-- @skip_result_check=true
ALTER TABLE ice_rest.iceberg_rest_se_db_${uuid0}.ratings RENAME COLUMN score TO rating;

-- query 20
-- @skip_result_check=true
ALTER TABLE ice_rest.iceberg_rest_se_db_${uuid0}.ratings ALTER COLUMN rating SET DATA TYPE BIGINT;

-- query 21
-- @skip_result_check=true
INSERT INTO ice_rest.iceberg_rest_se_db_${uuid0}.ratings (id) VALUES (9);

-- query 22
SELECT id, rating, typeof(rating) AS rating_type FROM ice_rest.iceberg_rest_se_db_${uuid0}.ratings ORDER BY id;

-- query 23
-- @result_contains=RENAMED_OK
SELECT IF(count(r."$path")=3 AND count(r."$file_modified_time")=3 AND sum(r.rating)=16,
 'RENAMED_OK','wrong metadata') FROM ice_rest.iceberg_rest_se_db_${uuid0}.ratings AS r;

-- query 24
-- @skip_result_check=true
DROP TABLE ice_rest.iceberg_rest_se_db_${uuid0}.ratings;

-- query 25
-- @skip_result_check=true
DROP SCHEMA ice_rest.iceberg_rest_se_db_${uuid0};
