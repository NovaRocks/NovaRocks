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
-- @expect_error_tier=drift

-- query 1
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' '${case_db}' 'timestamptz_target_${uuid0}' create id 'int!' ts timestamptz d 'decimal(9, 2)' s string raw binary --property format-version=3

-- query 2
-- @skip_result_check=true
INSERT INTO ice_rest_add_files.${case_db}.timestamptz_target_${uuid0} VALUES
 ROW(1,TIMESTAMP '2024-01-02 03:04:05.123456 UTC',12.34,'東京',X'FF00'),
 ROW(2,NULL,NULL,NULL,NULL);

-- query 3
SELECT id,ts AS instant,d,s,to_hex(raw) AS raw_hex
FROM ice_rest_add_files.${case_db}.timestamptz_target_${uuid0} ORDER BY id;

-- ADD EQUALITY DELETE currently accepts scalar literals only; hexadecimal
-- binary literals are rejected by the existing statement lowering. Keep the
-- non-NULL FF00 binary data writer/read assertion above, and exercise equality
-- adaptation with expressible timestamptz, decimal and string keys.
-- The equality procedure's zone-less timestamp text is cast in the session
-- zone. Use the same zone as the instant inserted above.

-- query 4
-- @skip_result_check=true
SET TIME ZONE 'UTC';
ALTER TABLE ice_rest_add_files.${case_db}.timestamptz_target_${uuid0} EXECUTE add_equality_delete(columns => ARRAY['ts', 'd', 's'], rows => ARRAY[ROW('2024-01-02 03:04:05.123456',12.34,'東京')]);
SET TIME ZONE LOCAL;

-- query 5
SELECT id FROM ice_rest_add_files.${case_db}.timestamptz_target_${uuid0} ORDER BY id;

-- query 6
-- @skip_result_check=true
DROP TABLE ice_rest_add_files.${case_db}.timestamptz_target_${uuid0} ;
