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
-- ALTER TABLE SET / UNSET TBLPROPERTIES happy path.
-- Check persisted layout separately from the effective file writer settings.
-- Each SELECT confirms the table is still queryable after each property change.

-- query 1
CREATE SCHEMA ice_rest.tblprops_${uuid0};
USE ice_rest.tblprops_${uuid0};
DROP TABLE IF EXISTS p;
CREATE TABLE p (id INT) WITH (format_version = 2);
INSERT INTO p VALUES ROW(1);

-- query 2
SELECT id FROM p ORDER BY id;

-- query 3
ALTER TABLE p SET PROPERTIES compression_codec = 'ZSTD';

-- query 4
SELECT id FROM p ORDER BY id;

-- query 5
ALTER TABLE p SET PROPERTIES gc_enabled = true, extra_properties = MAP(ARRAY['owner.note'], ARRAY['hello']);

-- query 6
SELECT id FROM p ORDER BY id;

-- query 7
-- Overwrite an existing key.
ALTER TABLE p SET PROPERTIES extra_properties = MAP(ARRAY['owner.note'], ARRAY['world']);

-- query 8
SELECT id FROM p ORDER BY id;

-- query 9
-- @skip_trino=unset_extra_properties is a NovaRocks procedure.
ALTER TABLE p EXECUTE unset_extra_properties(keys => ARRAY['owner.note'], if_exists => false);

-- query 10
SELECT id FROM p ORDER BY id;

-- query 11
-- @skip_result_check=true
CREATE TABLE ordered_rows (id INT, amount BIGINT) WITH (
  sorted_by = ARRAY['amount DESC', 'id ASC NULLS LAST'],
  parquet_bloom_filter_columns = ARRAY['ID'], object_store_layout_enabled = true);
INSERT INTO ordered_rows VALUES (7,120), (8,150), (9,NULL);

-- query 12
-- @result_contains=LAYOUT_OK
SELECT IF(count_if(key='write.parquet.compression-codec' AND value='')=1
      AND count_if(key='write.object-storage.enabled' AND value='true')=1
      AND count_if(key='write.parquet.bloom-filter-enabled.column.id' AND value='true')=1,
      'LAYOUT_OK','wrong table properties') FROM "ordered_rows$properties";

-- query 13
-- @result_contains=SORTED_OK
SELECT IF(min(sort_order_id)>0 AND sum(record_count)=3, 'SORTED_OK','wrong sort order')
FROM "ordered_rows$files";

-- query 14
-- @skip_result_check=true
SET SESSION ice_rest.sorted_writing_enabled=false;

-- query 15
-- @skip_result_check=true
INSERT INTO ordered_rows VALUES (10,1);

-- query 16
-- @result_contains=OFF_OK
SELECT IF(sum(IF(sort_order_id=0,record_count,0))=1,'OFF_OK','wrong disabled order')
FROM "ordered_rows$files";

-- query 17
-- @skip_result_check=true
RESET SESSION ice_rest.sorted_writing_enabled;

-- query 18
-- @skip_result_check=true
ALTER TABLE ordered_rows SET PROPERTIES sorted_by=ARRAY['id'], compression_codec='NONE',
 parquet_bloom_filter_columns=ARRAY['amount'], object_store_layout_enabled=false;
INSERT INTO ordered_rows VALUES (12,50),(11,30);

-- query 19
-- @result_contains=ALTER_OK
SELECT IF(count_if(key='write.parquet.compression-codec' AND value='uncompressed')=1
  AND count_if(key='write.object-storage.enabled' AND value='false')=1
  AND count_if(key='write.parquet.bloom-filter-enabled.column.id')=0
  AND count_if(key='write.parquet.bloom-filter-enabled.column.amount' AND value='true')=1,
  'ALTER_OK','wrong updated layout') FROM "ordered_rows$properties";

-- query 20
-- @result_contains=ORDERS_OK
SELECT IF(count(DISTINCT sort_order_id)=3 AND sum(record_count)=6,'ORDERS_OK','wrong file labels')
FROM "ordered_rows$files";

-- query 21
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE ordered_rows SET PROPERTIES compression_codec='LZ4';

-- query 22
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
CREATE TABLE bad_codec WITH (compression_codec='LZ4') AS SELECT 1 AS id;

-- query 23
-- @expect_trino_error=INVALID_TABLE_PROPERTY,USER_ERROR
CREATE TABLE bad_bloom (flag BOOLEAN) WITH (parquet_bloom_filter_columns=ARRAY['flag']);

-- query 24
-- @expect_trino_error=INVALID_TABLE_PROPERTY,USER_ERROR
ALTER TABLE ordered_rows SET PROPERTIES parquet_bloom_filter_columns=ARRAY['missing'];

-- query 25
-- @skip_result_check=true
ALTER TABLE ordered_rows SET PROPERTIES sorted_by=ARRAY[], parquet_bloom_filter_columns=ARRAY[];
INSERT INTO ordered_rows VALUES (13,60);

-- query 26
-- @result_contains=CLEAR_OK
SELECT IF(sum(IF(sort_order_id=0,record_count,0))=2 AND sum(record_count)=7,
 'CLEAR_OK','wrong unsorted files') FROM "ordered_rows$files";

-- query 27
-- @skip_result_check=true
CREATE TABLE by_leaf (id INTEGER, payload ROW(label VARCHAR, n INTEGER)) WITH
  (sorted_by=ARRAY['"payload.label" DESC NULLS FIRST'], compression_codec='GZIP');
INSERT INTO by_leaf VALUES (1,ROW('a',9)), (2,NULL), (3,ROW('z',1)), (4,ROW(NULL,2));

-- query 28
-- @result_contains=LEAF_OK
SELECT IF(min(sort_order_id)>0 AND sum(record_count)=4,'LEAF_OK','wrong leaf order')
 FROM "by_leaf$files";

-- query 29
-- @skip_result_check=true
CREATE TABLE ordered_copy WITH (sorted_by=ARRAY['amount DESC'], compression_codec='SNAPPY')
AS SELECT id, amount FROM ordered_rows;

-- query 30
-- @result_contains=CTAS_OK
SELECT IF(min(sort_order_id)>0 AND sum(record_count)=7,'CTAS_OK','wrong CTAS order')
FROM "ordered_copy$files" WHERE content=0;

-- query 31
-- Reorder the columns to exercise rebinding against the replacement schema.
-- @skip_result_check=true
CREATE OR REPLACE TABLE ordered_copy WITH (sorted_by=ARRAY['id'], compression_codec='ZSTD')
AS SELECT amount, id FROM ordered_copy WHERE id <= 9;

-- query 32
-- @result_contains=REPLACED_OK
SELECT IF(min(sort_order_id)>0 AND sum(record_count)=3,'REPLACED_OK','wrong replacement order')
FROM "ordered_copy$files" WHERE content=0;

-- query 33
-- @skip_result_check=true
UPDATE ordered_copy SET amount=200 WHERE id=7;
MERGE INTO ordered_copy t USING (VALUES (8, 250), (14, 300)) s(id, amount)
ON t.id=s.id WHEN MATCHED THEN UPDATE SET amount=s.amount
WHEN NOT MATCHED THEN INSERT (id,amount) VALUES (s.id,s.amount);

-- query 34
-- @result_contains=MUTATION_OK
SELECT IF(count(*)=4 AND sum(amount)=750,'MUTATION_OK','wrong visible rows')
FROM ordered_copy;

-- query 35
-- @result_contains=MUTATION_SORT_OK
SELECT IF(min(sort_order_id)>0 AND count_if(sort_order_id IS NULL)=0,
          'MUTATION_SORT_OK','wrong mutation order')
FROM "ordered_copy$files" WHERE content=0;

-- query 36
-- The table comment has its own statement.
-- @expect_trino_error=INVALID_TABLE_PROPERTY,USER_ERROR
ALTER TABLE p SET PROPERTIES extra_properties = MAP(ARRAY['comment'], ARRAY['hello']);

-- query 37
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ordered_copy;
DROP TABLE IF EXISTS by_leaf;
DROP TABLE IF EXISTS ordered_rows;
DROP TABLE p;
DROP SCHEMA ice_rest.tblprops_${uuid0};
