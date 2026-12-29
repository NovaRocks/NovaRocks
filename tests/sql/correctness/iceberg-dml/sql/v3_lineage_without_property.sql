-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements. See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership. The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License. You may obtain a copy of the License at
--
--   http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied. See the License for the
-- specific language governing permissions and limitations
-- under the License.

-- @order_sensitive=true
-- V3 admits lineage independently of table properties. Independent expected rows
-- follow the literal UPDATE/MERGE inputs; each of the three live rows has a
-- distinct assigned ID and an actual sequence. V2 uses position deletes.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.lineage_absent_${uuid0} (id BIGINT, v VARCHAR) WITH (format_version = 3, extra_properties = MAP(ARRAY['novarocks.update.mode'], ARRAY['merge-on-read']));
CREATE TABLE ${case_db}.lineage_false_${uuid0} (id BIGINT, v VARCHAR) WITH (format_version = 3, extra_properties = MAP(ARRAY['write.row-lineage', 'novarocks.update.mode'], ARRAY['false', 'merge-on-read']));
INSERT INTO ${case_db}.lineage_absent_${uuid0} VALUES ROW(1,'a'),ROW(2,'b');
INSERT INTO ${case_db}.lineage_false_${uuid0} VALUES ROW(1,'a'),ROW(2,'b');
CREATE TABLE ${case_db}.lineage_source_${uuid0} (id BIGINT, v VARCHAR) WITH (format_version = 3);
INSERT INTO ${case_db}.lineage_source_${uuid0} VALUES ROW(2,'bb'),ROW(3,'c');

-- query 2
-- @skip_trino=The statement reads a NovaRocks metadata column.
SELECT 'absent' AS property_value, COUNT(*) AS total_rows, COUNT(_row_id) AS assigned_ids,
       COUNT(_last_updated_sequence_number) AS assigned_sequences
FROM ${case_db}.lineage_absent_${uuid0}
UNION ALL
SELECT 'false', COUNT(*), COUNT(_row_id), COUNT(_last_updated_sequence_number)
FROM ${case_db}.lineage_false_${uuid0}
ORDER BY property_value;

-- query 3
-- @skip_result_check=true
UPDATE ${case_db}.lineage_absent_${uuid0} SET v='aa' WHERE id=1;
UPDATE ${case_db}.lineage_false_${uuid0} SET v='aa' WHERE id=1;
MERGE INTO ${case_db}.lineage_absent_${uuid0} t
USING ${case_db}.lineage_source_${uuid0} s ON t.id=s.id
WHEN MATCHED THEN UPDATE SET v=s.v
WHEN NOT MATCHED THEN INSERT (id,v) VALUES (s.id,s.v);
MERGE INTO ${case_db}.lineage_false_${uuid0} t
USING ${case_db}.lineage_source_${uuid0} s ON t.id=s.id
WHEN MATCHED THEN UPDATE SET v=s.v
WHEN NOT MATCHED THEN INSERT (id,v) VALUES (s.id,s.v);

-- query 4
SELECT 'absent' AS property_value, id, v FROM ${case_db}.lineage_absent_${uuid0}
UNION ALL
SELECT 'false', id, v FROM ${case_db}.lineage_false_${uuid0}
ORDER BY property_value,id;

-- query 5
-- @skip_trino=The statement reads a NovaRocks metadata column.
SELECT 'absent' AS property_value, COUNT(*) AS total_rows, COUNT(_row_id) AS assigned_ids,
       COUNT(DISTINCT _row_id) AS unique_ids, COUNT(_last_updated_sequence_number) AS assigned_sequences
FROM ${case_db}.lineage_absent_${uuid0}
UNION ALL
SELECT 'false', COUNT(*), COUNT(_row_id), COUNT(DISTINCT _row_id), COUNT(_last_updated_sequence_number)
FROM ${case_db}.lineage_false_${uuid0}
ORDER BY property_value;

-- query 6
-- @skip_result_check=true
CREATE TABLE ${case_db}.lineage_v2_${uuid0} (id BIGINT, v VARCHAR) WITH (format_version = 2);
INSERT INTO ${case_db}.lineage_v2_${uuid0} VALUES ROW(1,'a'),ROW(2,'b');

-- query 7
-- @skip_result_check=true
-- @expect_update_count=1
UPDATE ${case_db}.lineage_v2_${uuid0} SET v='changed' WHERE id=1;

-- query 8
-- @skip_result_check=true
-- @expect_update_count=1
MERGE INTO ${case_db}.lineage_v2_${uuid0} t
USING ${case_db}.lineage_source_${uuid0} s ON t.id=s.id
WHEN MATCHED THEN UPDATE SET v=s.v;

-- query 9
-- @skip_result_check=true
-- @expect_update_count=1
MERGE INTO ${case_db}.lineage_v2_${uuid0} t
USING ${case_db}.lineage_source_${uuid0} s ON t.id=s.id
WHEN NOT MATCHED THEN INSERT (id,v) VALUES (s.id,s.v);

-- query 10
SELECT id,v FROM ${case_db}.lineage_v2_${uuid0} ORDER BY id;

-- query 11
-- @skip_result_check=true
-- @expect_update_count=0
UPDATE ${case_db}.lineage_v2_${uuid0} SET v='unused' WHERE id=99;

-- query 12
-- @skip_result_check=true
CREATE TABLE ${case_db}.collision_v2_${uuid0} (id BIGINT, amount INT, __nr_new_amount INT, flag INT) WITH (format_version = 2);
INSERT INTO ${case_db}.collision_v2_${uuid0} VALUES (7,100,900,0),(8,100,900,0),(9,100,900,0),(10,100,900,0);

-- query 13
-- @skip_result_check=true
-- @expect_update_count=1
UPDATE ${case_db}.collision_v2_${uuid0} SET flag=1 WHERE id=7;

-- query 14
-- @skip_result_check=true
-- @expect_update_count=1
UPDATE ${case_db}.collision_v2_${uuid0} SET __nr_new_amount=901 WHERE id=8;

-- query 15
-- @skip_result_check=true
-- @expect_update_count=1
MERGE INTO ${case_db}.collision_v2_${uuid0} t USING (SELECT 9 AS id) s ON t.id=s.id
WHEN MATCHED THEN UPDATE SET flag=1;

-- query 16
-- @skip_result_check=true
-- @expect_update_count=1
MERGE INTO ${case_db}.collision_v2_${uuid0} t USING (SELECT 10 AS id) s ON t.id=s.id
WHEN MATCHED THEN UPDATE SET __nr_new_amount=901;

-- query 17
SELECT id,amount,__nr_new_amount,flag FROM ${case_db}.collision_v2_${uuid0} ORDER BY id;

-- query 18
-- @skip_result_check=true
CREATE TABLE ${case_db}.collision_v3_${uuid0} (id BIGINT, amount INT, __nr_new_amount INT, flag INT) WITH (format_version = 3);
INSERT INTO ${case_db}.collision_v3_${uuid0} VALUES (7,100,900,0),(8,100,900,0),(9,100,900,0),(10,100,900,0);

-- query 19
-- @skip_result_check=true
-- @expect_update_count=1
UPDATE ${case_db}.collision_v3_${uuid0} SET flag=1 WHERE id=7;

-- query 20
-- @skip_result_check=true
-- @expect_update_count=1
UPDATE ${case_db}.collision_v3_${uuid0} SET __nr_new_amount=901 WHERE id=8;

-- query 21
-- @skip_result_check=true
-- @expect_update_count=1
MERGE INTO ${case_db}.collision_v3_${uuid0} t USING (SELECT 9 AS id) s ON t.id=s.id
WHEN MATCHED THEN UPDATE SET flag=1;

-- query 22
-- @skip_result_check=true
-- @expect_update_count=1
MERGE INTO ${case_db}.collision_v3_${uuid0} t USING (SELECT 10 AS id) s ON t.id=s.id
WHEN MATCHED THEN UPDATE SET __nr_new_amount=901;

-- query 23
SELECT id,amount,__nr_new_amount,flag FROM ${case_db}.collision_v3_${uuid0} ORDER BY id;

-- query 24
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.lineage_absent_${uuid0} ;
DROP TABLE IF EXISTS ${case_db}.lineage_false_${uuid0} ;
DROP TABLE IF EXISTS ${case_db}.lineage_source_${uuid0} ;
DROP TABLE IF EXISTS ${case_db}.lineage_v2_${uuid0} ;
DROP TABLE IF EXISTS ${case_db}.collision_v2_${uuid0};
DROP TABLE IF EXISTS ${case_db}.collision_v3_${uuid0};
