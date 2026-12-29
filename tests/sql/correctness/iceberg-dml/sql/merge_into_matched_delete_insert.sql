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
-- Test Point: Iceberg v3 MERGE INTO that combines `WHEN MATCHED THEN DELETE`
--             with `WHEN NOT MATCHED THEN INSERT` commits as a SINGLE snapshot
--             and preserves row lineage.
-- Method: load a v3 row-lineage merge-on-read table with two rows (ids 1,2).
--         MERGE in a source with id=2 (matched -> DELETE) and id=3 (not
--         matched -> INSERT). The matched-DELETE writes a deletion vector and
--         the NOT-MATCHED INSERT appends a data file; both fold into ONE
--         RowDeltaDvFromFiles commit. Verify row 1 survives, row 2 is removed,
--         row 3 is appended, every `_row_id` is unique (the inserted row gets a
--         fresh id), and the `$snapshots` count advances by exactly 1.
-- Scope:  standalone Iceberg DDL/DML, MERGE INTO WHEN MATCHED THEN DELETE +
--         WHEN NOT MATCHED THEN INSERT. Phase-3 invariant: one MERGE = one
--         Iceberg snapshot. This is the case that most directly exercises the
--         DV + INSERT fold into a single snapshot.

-- query 1
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.t_v3_merge_matched_delete_insert ;
DROP TABLE IF EXISTS ${case_db}.s_v3_merge_matched_delete_insert ;
CREATE TABLE ${case_db}.t_v3_merge_matched_delete_insert (
  id BIGINT,
  v VARCHAR
) WITH (format_version = 3, extra_properties = MAP(ARRAY['novarocks.update.mode'], ARRAY['merge-on-read']));
INSERT INTO ${case_db}.t_v3_merge_matched_delete_insert VALUES
  ROW(1, 'a'),
  ROW(2, 'b');
CREATE TABLE ${case_db}.s_v3_merge_matched_delete_insert (
  id BIGINT,
  v VARCHAR
) WITH (format_version = 3);
INSERT INTO ${case_db}.s_v3_merge_matched_delete_insert VALUES
  ROW(2, 'b'),
  ROW(3, 'c');

-- query 2
SELECT id, v
FROM ${case_db}.t_v3_merge_matched_delete_insert
ORDER BY id;

-- query 3
-- @non_trino=Trino also writes an empty snapshot when it creates the table.
-- Atomicity proof: capture the snapshot count immediately before the MERGE.
SELECT count(*) AS snaps_before
FROM ${case_db}."t_v3_merge_matched_delete_insert$snapshots";

-- query 4
-- @skip_result_check=true
MERGE INTO ${case_db}.t_v3_merge_matched_delete_insert AS t
USING ${case_db}.s_v3_merge_matched_delete_insert AS s
ON t.id = s.id
WHEN MATCHED THEN DELETE
WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v);

-- query 5
-- @non_trino=Trino also writes an empty snapshot when it creates the table.
-- Atomicity proof: the matched-DELETE (DV) and NOT-MATCHED INSERT fold into a
-- single RowDeltaDvFromFiles snapshot, so snaps_after - snaps_before MUST be 1.
SELECT count(*) AS snaps_after
FROM ${case_db}."t_v3_merge_matched_delete_insert$snapshots";

-- query 6
-- Row content: id=2 removed via its deletion vector, id=3 appended, id=1 kept.
SELECT id, v
FROM ${case_db}.t_v3_merge_matched_delete_insert
ORDER BY id;

-- query 7
-- @skip_trino=The statement reads a NovaRocks metadata column.
-- Fresh-row-id gate: every surviving/added row carries a unique `_row_id`.
SELECT COUNT(DISTINCT _row_id) AS distinct_row_ids, COUNT(*) AS total_rows
FROM ${case_db}.t_v3_merge_matched_delete_insert;

-- query 8
-- @skip_result_check=true
DROP TABLE ${case_db}.t_v3_merge_matched_delete_insert ;
DROP TABLE ${case_db}.s_v3_merge_matched_delete_insert ;
