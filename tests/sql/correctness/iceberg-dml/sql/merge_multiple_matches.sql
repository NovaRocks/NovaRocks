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
-- Independent oracle: Trino QueryPlanner at 89d09f46c68a6ba43dee2c734c733e6fc54453ab
-- groups matched target identity with its selected clause, including no clause.
-- Literal target/source rows determine the successful result bags below.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.merge_duplicates_${uuid0} (id BIGINT, v VARCHAR) WITH (format_version = 3, extra_properties = MAP(ARRAY['novarocks.update.mode'], ARRAY['merge-on-read']));
INSERT INTO ${case_db}.merge_duplicates_${uuid0} VALUES ROW(1,'a');

-- query 2
-- @expect_error_tier=drift
-- @expect_error=TrinoError { name=MERGE_TARGET_ROW_MULTIPLE_MATCHES type=USER_ERROR code=119 }: One MERGE target table row matched more than one source row
MERGE INTO ${case_db}.merge_duplicates_${uuid0} t
USING (SELECT 1 AS id, 'first' AS v, TRUE AS selected UNION ALL SELECT 1,'second',TRUE) s
ON t.id=s.id AND s.id IN (VALUES 1,1)
WHEN MATCHED AND s.selected THEN UPDATE SET v=s.v;

-- query 3
SELECT id,v FROM ${case_db}.merge_duplicates_${uuid0} ORDER BY id,v;

-- query 4
-- @skip_result_check=true
MERGE INTO ${case_db}.merge_duplicates_${uuid0} t
USING (SELECT 1 AS id, 'first' AS v, TRUE AS selected UNION ALL SELECT 1,'second',FALSE) s
ON t.id=s.id WHEN MATCHED AND s.selected THEN UPDATE SET v=s.v;

-- query 5
SELECT id,v FROM ${case_db}.merge_duplicates_${uuid0} ORDER BY id,v;

-- query 6
-- @expect_error_tier=drift
-- @expect_error=TrinoError { name=MERGE_TARGET_ROW_MULTIPLE_MATCHES type=USER_ERROR code=119 }: One MERGE target table row matched more than one source row
MERGE INTO ${case_db}.merge_duplicates_${uuid0} t
USING (SELECT 1 AS id, 'first' AS v, FALSE AS selected UNION ALL SELECT 1,'second',CAST(NULL AS BOOLEAN)) s
ON t.id=s.id WHEN MATCHED AND s.selected THEN UPDATE SET v=s.v;

-- query 7
-- @expect_error_tier=drift
-- @expect_error=TrinoError { name=MERGE_TARGET_ROW_MULTIPLE_MATCHES type=USER_ERROR code=119 }: One MERGE target table row matched more than one source row
MERGE INTO ${case_db}.merge_duplicates_${uuid0} t
USING (SELECT 1 AS id, 'first' AS v UNION ALL SELECT 1,'second') s
ON t.id=s.id WHEN NOT MATCHED THEN INSERT (id,v) VALUES(s.id,s.v);

-- query 8
-- @skip_result_check=true
MERGE INTO ${case_db}.merge_duplicates_${uuid0} t
USING (SELECT 2 AS id, 'x' AS v UNION ALL SELECT 2,'y') s
ON t.id=s.id WHEN NOT MATCHED THEN INSERT (id,v) VALUES(s.id,s.v);

-- query 9
-- @expect_error_tier=drift
-- @expect_error=TrinoError { name=MERGE_TARGET_ROW_MULTIPLE_MATCHES type=USER_ERROR code=119 }: One MERGE target table row matched more than one source row
MERGE INTO ${case_db}.merge_duplicates_${uuid0} t
USING (SELECT 1 AS id UNION ALL SELECT 1) s
ON t.id=s.id WHEN MATCHED THEN DELETE;

-- query 10
-- @skip_trino=The statement reads a NovaRocks metadata column.
SELECT id,v FROM ${case_db}.merge_duplicates_${uuid0} ORDER BY id,v;
SELECT COUNT(*) AS total_rows, COUNT(DISTINCT _row_id) AS unique_ids FROM ${case_db}.merge_duplicates_${uuid0};

-- query 11
-- @skip_result_check=true
CREATE TABLE ${case_db}.merge_v2_${uuid0} (id BIGINT, amount INTEGER, __nr_new_amount INTEGER) WITH (format_version = 2);
INSERT INTO ${case_db}.merge_v2_${uuid0} VALUES (7, 100, 900), (8, 200, 900), (9, 300, 900), (10, 400, 900), (11, 500, 900), (11, 510, 900), (12,600,900);

-- query 12
-- @expect_trino_error=MERGE_TARGET_ROW_MULTIPLE_MATCHES,USER_ERROR
MERGE INTO ${case_db}.merge_v2_${uuid0} t USING (VALUES (7,'A',120), (7,'A',130), (8,'D',0)) AS s(id, op, amount)
ON t.id=s.id
WHEN MATCHED AND s.op='A' THEN UPDATE SET amount=s.amount
WHEN MATCHED AND s.op='B' THEN UPDATE SET __nr_new_amount=s.amount
WHEN MATCHED AND s.op='D' THEN DELETE
WHEN MATCHED AND s.op='E' THEN DELETE
WHEN NOT MATCHED THEN INSERT VALUES (s.id,s.amount,0);

-- query 13
-- @expect_trino_error=MERGE_TARGET_ROW_MULTIPLE_MATCHES,USER_ERROR
MERGE INTO ${case_db}.merge_v2_${uuid0} t USING (VALUES (7,'Z',1), (7,'X',2)) AS s(id, op, amount)
ON t.id=s.id
WHEN MATCHED AND s.op='A' THEN UPDATE SET amount=s.amount
WHEN MATCHED AND s.op='B' THEN UPDATE SET __nr_new_amount=s.amount
WHEN MATCHED AND s.op='D' THEN DELETE
WHEN MATCHED AND s.op='E' THEN DELETE
WHEN NOT MATCHED THEN INSERT VALUES (s.id,s.amount,0);

-- query 14
SELECT id, amount FROM ${case_db}.merge_v2_${uuid0} WHERE id <= 8 ORDER BY id;

-- query 15
-- @skip_result_check=true
-- @expect_update_count=11
MERGE INTO ${case_db}.merge_v2_${uuid0} t USING (VALUES (7,'A',120), (7,'B',901), (8,'D',0), (8,'A',220), (9,'D',0), (9,'E',0),
                           (10,'X',0), (10,'A',420), (11,'A',520), (13,'N',700), (13,'N',710)) AS s(id, op, amount)
ON t.id=s.id
WHEN MATCHED AND s.op='A' THEN UPDATE SET amount=s.amount
WHEN MATCHED AND s.op='B' THEN UPDATE SET __nr_new_amount=s.amount
WHEN MATCHED AND s.op='D' THEN DELETE
WHEN MATCHED AND s.op='E' THEN DELETE
WHEN NOT MATCHED THEN INSERT VALUES (s.id,s.amount,0);

-- query 16
-- @skip_result_check=true
-- @expect_update_count=2
MERGE INTO ${case_db}.merge_v2_${uuid0} t USING (VALUES (12,'A',650), (12,'B',650)) AS s(id, op, amount)
ON t.id=s.id
WHEN MATCHED AND s.op='A' THEN UPDATE SET amount=s.amount
WHEN MATCHED THEN UPDATE SET amount=s.amount;

-- query 17
SELECT id,amount,__nr_new_amount FROM ${case_db}.merge_v2_${uuid0} ORDER BY id,amount;

-- query 18
SELECT SUM(record_count) AS removed FROM ${case_db}."merge_v2_${uuid0}$files" WHERE content=1;

-- query 19
-- @skip_result_check=true
DROP TABLE ${case_db}.merge_v2_${uuid0};

-- query 20
-- @skip_result_check=true
CREATE TABLE ${case_db}.merge_v3_${uuid0} (id BIGINT, amount INTEGER, __nr_new_amount INTEGER) WITH (format_version = 3);
INSERT INTO ${case_db}.merge_v3_${uuid0} VALUES (7, 100, 900), (8, 200, 900), (9, 300, 900), (10, 400, 900), (11, 500, 900), (11, 510, 900), (12,600,900);

-- query 21
-- @expect_trino_error=MERGE_TARGET_ROW_MULTIPLE_MATCHES,USER_ERROR
MERGE INTO ${case_db}.merge_v3_${uuid0} t USING (VALUES (7,'A',120), (7,'A',130), (8,'D',0)) AS s(id, op, amount)
ON t.id=s.id
WHEN MATCHED AND s.op='A' THEN UPDATE SET amount=s.amount
WHEN MATCHED AND s.op='B' THEN UPDATE SET __nr_new_amount=s.amount
WHEN MATCHED AND s.op='D' THEN DELETE
WHEN MATCHED AND s.op='E' THEN DELETE
WHEN NOT MATCHED THEN INSERT VALUES (s.id,s.amount,0);

-- query 22
-- @expect_trino_error=MERGE_TARGET_ROW_MULTIPLE_MATCHES,USER_ERROR
MERGE INTO ${case_db}.merge_v3_${uuid0} t USING (VALUES (7,'Z',1), (7,'X',2)) AS s(id, op, amount)
ON t.id=s.id
WHEN MATCHED AND s.op='A' THEN UPDATE SET amount=s.amount
WHEN MATCHED AND s.op='B' THEN UPDATE SET __nr_new_amount=s.amount
WHEN MATCHED AND s.op='D' THEN DELETE
WHEN MATCHED AND s.op='E' THEN DELETE
WHEN NOT MATCHED THEN INSERT VALUES (s.id,s.amount,0);

-- query 23
SELECT id, amount FROM ${case_db}.merge_v3_${uuid0} WHERE id <= 8 ORDER BY id;

-- query 24
-- @skip_result_check=true
-- @expect_update_count=11
MERGE INTO ${case_db}.merge_v3_${uuid0} t USING (VALUES (7,'A',120), (7,'B',901), (8,'D',0), (8,'A',220), (9,'D',0), (9,'E',0),
                           (10,'X',0), (10,'A',420), (11,'A',520), (13,'N',700), (13,'N',710)) AS s(id, op, amount)
ON t.id=s.id
WHEN MATCHED AND s.op='A' THEN UPDATE SET amount=s.amount
WHEN MATCHED AND s.op='B' THEN UPDATE SET __nr_new_amount=s.amount
WHEN MATCHED AND s.op='D' THEN DELETE
WHEN MATCHED AND s.op='E' THEN DELETE
WHEN NOT MATCHED THEN INSERT VALUES (s.id,s.amount,0);

-- query 25
-- @non_trino=NovaRocks consolidates positions for a partially covered V3 file into one deletion vector.
SELECT SUM(record_count) AS removed FROM ${case_db}."merge_v3_${uuid0}$files" WHERE content=1;

-- query 26
-- @skip_result_check=true
-- @expect_update_count=2
MERGE INTO ${case_db}.merge_v3_${uuid0} t USING (VALUES (12,'A',650), (12,'B',650)) AS s(id, op, amount)
ON t.id=s.id
WHEN MATCHED AND s.op='A' THEN UPDATE SET amount=s.amount
WHEN MATCHED THEN UPDATE SET amount=s.amount;

-- query 27
SELECT id,amount,__nr_new_amount FROM ${case_db}.merge_v3_${uuid0} ORDER BY id,amount;

-- query 28
-- @non_trino=NovaRocks removes the fully covered V3 file and its deletion vector.
SELECT COUNT(*) AS remaining_delete_files FROM ${case_db}."merge_v3_${uuid0}$files" WHERE content=1;

-- query 29
-- @skip_result_check=true
DROP TABLE ${case_db}.merge_v3_${uuid0};

-- query 30
-- @skip_result_check=true
CREATE SCHEMA ice_rest.merge_other_${uuid0};
USE ice_rest.${case_db};
CREATE TABLE ice_rest.merge_other_${uuid0}.dst (id BIGINT, n INTEGER) WITH (format_version=2);
INSERT INTO ice_rest.merge_other_${uuid0}.dst VALUES (1,10),(2,20);
CREATE TABLE ice_rest.merge_other_${uuid0}.src (id BIGINT) WITH (format_version=2);
INSERT INTO ice_rest.merge_other_${uuid0}.src VALUES (2);
CREATE TABLE ice_rest.${case_db}.src (id BIGINT) WITH (format_version=2);
INSERT INTO ice_rest.${case_db}.src VALUES (1);

-- query 31
-- @skip_result_check=true
-- @expect_update_count=1
MERGE INTO ice_rest.merge_other_${uuid0}.dst USING src ON dst.id=src.id
WHEN MATCHED THEN UPDATE SET n=11;

-- query 32
SELECT id, n FROM ice_rest.merge_other_${uuid0}.dst ORDER BY id;

-- query 33
-- @skip_result_check=true
-- @expect_update_count=1
DELETE FROM ice_rest.merge_other_${uuid0}.dst WHERE id IN (SELECT id FROM src);

-- query 34
SELECT id, n FROM ice_rest.merge_other_${uuid0}.dst ORDER BY id;

-- query 35
-- @skip_result_check=true
-- @cleanup=true
DROP TABLE IF EXISTS ice_rest.merge_other_${uuid0}.dst;
DROP TABLE IF EXISTS ice_rest.merge_other_${uuid0}.src;
DROP SCHEMA IF EXISTS ice_rest.merge_other_${uuid0};
DROP TABLE IF EXISTS ice_rest.${case_db}.src;
DROP TABLE ${case_db}.merge_duplicates_${uuid0};
