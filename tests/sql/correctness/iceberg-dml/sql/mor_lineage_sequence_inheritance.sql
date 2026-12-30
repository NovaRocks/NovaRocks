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
-- Test Point: updated MoR rows inherit actual commit sequences and retain row IDs.
-- The fresh target has snapshot sequences 1 (CREATE), 2 (INSERT), 3 (UPDATE), and 4 (MERGE).
-- Untouched rows retain sequence 2. a tag compares physical row IDs across writes.

-- query 1
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.t_mor_lineage_sequence ;
DROP TABLE IF EXISTS ${case_db}.s_mor_lineage_sequence ;
CREATE TABLE ${case_db}.t_mor_lineage_sequence (id BIGINT, v VARCHAR) WITH (format_version = 3, extra_properties = MAP(ARRAY['novarocks.update.mode'], ARRAY['merge-on-read']));
INSERT INTO ${case_db}.t_mor_lineage_sequence VALUES ROW(1, 'a'), ROW(2, 'b'), ROW(3, 'c');

-- query 2
-- @skip_trino=Trino cannot create Iceberg tags.
-- @skip_result_check=true
ALTER TABLE ice_rest.${case_db}.t_mor_lineage_sequence EXECUTE create_tag(name => 'before_mutation', replace => false, if_not_exists => false);

-- query 3
-- @skip_trino=The statement reads a NovaRocks metadata column.
SELECT id, v, _last_updated_sequence_number AS sequence_number
FROM ${case_db}.t_mor_lineage_sequence
ORDER BY id;

-- query 4
-- @skip_result_check=true
UPDATE ${case_db}.t_mor_lineage_sequence SET v = 'bb' WHERE id = 2;

-- query 5
-- @skip_trino=The statement reads a NovaRocks metadata column.
SELECT id, v, _last_updated_sequence_number AS sequence_number
FROM ${case_db}.t_mor_lineage_sequence
ORDER BY id;

-- query 6
-- @skip_trino=The statement reads a NovaRocks metadata column.
-- The rewritten row stores no sequence of its own and inherits the file's.
SELECT id FROM ${case_db}.t_mor_lineage_sequence WHERE _last_updated_sequence_number = 3 ORDER BY id;

-- query 7
-- @skip_result_check=true
CREATE TABLE ${case_db}.s_mor_lineage_sequence (id BIGINT, v VARCHAR) WITH (format_version = 3);
INSERT INTO ${case_db}.s_mor_lineage_sequence VALUES ROW(2, 'bbb'), ROW(4, 'd');
MERGE INTO ${case_db}.t_mor_lineage_sequence AS t
USING ${case_db}.s_mor_lineage_sequence AS s
ON t.id = s.id
WHEN MATCHED THEN UPDATE SET v = s.v
WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v);

-- query 8
-- @skip_trino=The statement reads a NovaRocks metadata column.
SELECT id, v, _last_updated_sequence_number AS sequence_number
FROM ${case_db}.t_mor_lineage_sequence
ORDER BY id;

-- query 9
-- @skip_trino=The statement reads a NovaRocks metadata column.
SELECT id FROM ${case_db}.t_mor_lineage_sequence WHERE _last_updated_sequence_number = 4 ORDER BY id;

-- query 10
-- @skip_trino=The statement reads a NovaRocks metadata column.
-- The three original rows hold the row ids 0 to 2; an inserted row is later.
SELECT id FROM ${case_db}.t_mor_lineage_sequence WHERE _row_id >= 3 ORDER BY id;

-- query 11
-- @skip_trino=The branch or tag exists only in NovaRocks.
SELECT
  COUNT(*) AS original_rows,
  SUM(CASE WHEN cur.cur_row_id = old.old_row_id THEN 1 ELSE 0 END) AS preserved_row_ids
FROM (
  SELECT id, _row_id AS cur_row_id FROM ${case_db}.t_mor_lineage_sequence
) cur
JOIN (
  SELECT id, _row_id AS old_row_id
  FROM ${case_db}.t_mor_lineage_sequence FOR VERSION AS OF 'before_mutation'
) old ON cur.id = old.id;

-- query 12
-- @skip_trino=The statement reads a NovaRocks metadata column.
SELECT COUNT(*) AS total_rows, COUNT(DISTINCT _row_id) AS distinct_row_ids
FROM ${case_db}.t_mor_lineage_sequence;

-- query 13
-- @skip_trino=Trino cannot create Iceberg tags.
-- @skip_result_check=true
ALTER TABLE ice_rest.${case_db}.t_mor_lineage_sequence EXECUTE drop_tag(name => 'before_mutation', if_exists => false);

-- query 14
-- @skip_result_check=true
DROP TABLE ${case_db}.t_mor_lineage_sequence ;
DROP TABLE ${case_db}.s_mor_lineage_sequence ;

