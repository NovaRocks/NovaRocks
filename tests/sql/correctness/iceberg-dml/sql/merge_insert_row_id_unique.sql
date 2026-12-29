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
-- Test Point: matched MERGE rows retain their IDs; unmatched rows and a later
-- INSERT obtain disjoint IDs through the actual manifest-list allocation.

-- query 1
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.t_merge_row_id ;
DROP TABLE IF EXISTS ${case_db}.s_merge_row_id ;
CREATE TABLE ${case_db}.t_merge_row_id (id BIGINT, v VARCHAR) WITH (format_version = 3);
CREATE TABLE ${case_db}.s_merge_row_id (id BIGINT, v VARCHAR) WITH (format_version = 3);
INSERT INTO ${case_db}.t_merge_row_id VALUES ROW(1,'a'),ROW(2,'b'),ROW(3,'c');
INSERT INTO ${case_db}.s_merge_row_id VALUES ROW(2,'bb'),ROW(4,'d'),ROW(5,'e');

-- query 2
-- @skip_trino=Trino cannot create Iceberg tags.
-- @skip_result_check=true
ALTER TABLE ice_rest.${case_db}.t_merge_row_id EXECUTE create_tag(name => 'before_merge', replace => false, if_not_exists => false);

-- query 3
-- @skip_result_check=true
MERGE INTO ${case_db}.t_merge_row_id AS t USING ${case_db}.s_merge_row_id AS s ON t.id=s.id
WHEN MATCHED THEN UPDATE SET v=s.v WHEN NOT MATCHED THEN INSERT (id,v) VALUES (s.id,s.v);
INSERT INTO ${case_db}.t_merge_row_id VALUES ROW(6,'f'),ROW(7,'g');

-- query 4
-- @skip_trino=The statement reads a NovaRocks metadata column.
SELECT COUNT(*) AS total_rows, COUNT(DISTINCT _row_id) AS unique_row_ids,
SUM(CASE WHEN _row_id IS NULL THEN 1 ELSE 0 END) AS null_row_ids FROM ${case_db}.t_merge_row_id;

-- query 5
-- @skip_trino=The branch or tag exists only in NovaRocks.
SELECT COUNT(*) AS source_rows, SUM(CASE WHEN cur.rid=old.rid THEN 1 ELSE 0 END) AS preserved_row_ids
FROM (SELECT id,_row_id AS rid FROM ${case_db}.t_merge_row_id) cur
JOIN (SELECT id,_row_id AS rid FROM ${case_db}.t_merge_row_id FOR VERSION AS OF 'before_merge') old ON cur.id=old.id;

-- query 6
SELECT id,v FROM ${case_db}.t_merge_row_id ORDER BY id;

-- query 7
-- @skip_trino=Trino cannot create Iceberg tags.
-- @skip_result_check=true
ALTER TABLE ice_rest.${case_db}.t_merge_row_id EXECUTE drop_tag(name => 'before_merge', if_exists => false);

-- query 8
-- @skip_result_check=true
DROP TABLE ${case_db}.t_merge_row_id ;
DROP TABLE ${case_db}.s_merge_row_id ;

