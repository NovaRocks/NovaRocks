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
-- Correctness owner: Iceberg optimize. Trino 484 O09/O13/P06/D06/D14/E02
-- independently define file selection, metrics and no-op snapshots (plan1.4).
-- Each seed INSERT creates one tiny file; the case owns its namespace and
-- drops all tables on cleanup. The private suite fixture owns actual shutdown.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.trc_opt_${uuid0};
CREATE TABLE ice_rest.trc_opt_${uuid0}.empty_rows (k BIGINT);
CREATE TABLE ice_rest.trc_opt_${uuid0}.tiny_rows (k BIGINT);
CREATE TABLE ice_rest.trc_opt_${uuid0}.partition_rows (k BIGINT, p VARCHAR) WITH (partitioning = ARRAY['p']);
CREATE TABLE ice_rest.trc_opt_${uuid0}.position_rows (k BIGINT) WITH (format_version = 2);
CREATE TABLE ice_rest.trc_opt_${uuid0}.vector_rows (k BIGINT) WITH (format_version = 3);

-- query 2
ALTER TABLE ice_rest.trc_opt_${uuid0}.empty_rows EXECUTE optimize;

-- query 3
-- @skip_result_check=true
INSERT INTO ice_rest.trc_opt_${uuid0}.tiny_rows VALUES ROW(1);
INSERT INTO ice_rest.trc_opt_${uuid0}.tiny_rows VALUES ROW(2);
INSERT INTO ice_rest.trc_opt_${uuid0}.tiny_rows VALUES ROW(3);

-- query 4
ALTER TABLE ice_rest.trc_opt_${uuid0}.tiny_rows EXECUTE optimize;

-- query 5
-- @skip_trino=Trino cannot create Iceberg tags.
-- Freeze the exact snapshot before the singleton no-op. Tag creation changes
-- reference metadata, not the data snapshot, and provides an independent oracle.
-- @skip_result_check=true
ALTER TABLE ice_rest.trc_opt_${uuid0}.tiny_rows EXECUTE create_tag(name => 'before_noop', replace => false, if_not_exists => false);

-- query 6
-- A single current-spec file without deletes is skipped.
ALTER TABLE ice_rest.trc_opt_${uuid0}.tiny_rows EXECUTE optimize;

-- query 7
-- @skip_trino=The branch or tag exists only in NovaRocks.
-- A no-op retains the exact saved snapshot; this does not assume a history count.
SELECT count(*) AS main_matches_before_noop
FROM ice_rest.trc_opt_${uuid0}."tiny_rows$refs" AS current_ref
JOIN ice_rest.trc_opt_${uuid0}."tiny_rows$refs" AS before_ref
  ON current_ref.snapshot_id = before_ref.snapshot_id
WHERE current_ref.name = 'main' AND before_ref.name = 'before_noop';

-- query 8
-- @skip_result_check=true
INSERT INTO ice_rest.trc_opt_${uuid0}.partition_rows VALUES ROW(1, 'a');
INSERT INTO ice_rest.trc_opt_${uuid0}.partition_rows VALUES ROW(2, 'a');
INSERT INTO ice_rest.trc_opt_${uuid0}.partition_rows VALUES ROW(3, 'b');

-- query 9
-- Only the two-file partition is selected; partition b must survive untouched.
ALTER TABLE ice_rest.trc_opt_${uuid0}.partition_rows EXECUTE optimize;

-- query 10
-- Return the original partition ROW without requiring struct-field expressions.
SELECT "partition", record_count AS physical_rows
FROM ice_rest.trc_opt_${uuid0}."partition_rows$files"
WHERE content = 0 ORDER BY record_count DESC;

-- query 11
-- @skip_result_check=true
INSERT INTO ice_rest.trc_opt_${uuid0}.position_rows VALUES ROW(1), ROW(2);
DELETE FROM ice_rest.trc_opt_${uuid0}.position_rows WHERE k = 1;

-- query 12
-- A singleton carrying a position delete is selected.
ALTER TABLE ice_rest.trc_opt_${uuid0}.position_rows EXECUTE optimize;

-- query 13
SELECT k FROM ice_rest.trc_opt_${uuid0}.position_rows ORDER BY k;

-- query 14
-- @skip_result_check=true
INSERT INTO ice_rest.trc_opt_${uuid0}.vector_rows VALUES ROW(1), ROW(2);
INSERT INTO ice_rest.trc_opt_${uuid0}.vector_rows VALUES ROW(3), ROW(4);
DELETE FROM ice_rest.trc_opt_${uuid0}.vector_rows WHERE k IN (1, 3);

-- query 15
ALTER TABLE ice_rest.trc_opt_${uuid0}.vector_rows EXECUTE optimize;

-- query 16
SELECT k FROM ice_rest.trc_opt_${uuid0}.vector_rows ORDER BY k;

-- query 17
-- Give each partition a second file so the same OPTIMIZE session runs both cohorts.
-- @skip_result_check=true
INSERT INTO ice_rest.trc_opt_${uuid0}.partition_rows VALUES ROW(4, 'a');
INSERT INTO ice_rest.trc_opt_${uuid0}.partition_rows VALUES ROW(5, 'b');

-- query 18
ALTER TABLE ice_rest.trc_opt_${uuid0}.partition_rows EXECUTE optimize;

-- query 19
SELECT p, count(*) AS row_count, sum(k) AS key_sum
FROM ice_rest.trc_opt_${uuid0}.partition_rows
GROUP BY p ORDER BY p;

-- query 20
SELECT "partition", record_count AS physical_rows
FROM ice_rest.trc_opt_${uuid0}."partition_rows$files"
WHERE content = 0 ORDER BY record_count DESC;

-- query 21
-- @skip_result_check=true
ALTER TABLE ice_rest.trc_opt_${uuid0}.partition_rows SET PROPERTIES sorted_by=ARRAY['k'];
INSERT INTO ice_rest.trc_opt_${uuid0}.partition_rows VALUES ROW(8, 'a'), ROW(7, 'a');
INSERT INTO ice_rest.trc_opt_${uuid0}.partition_rows VALUES ROW(6, 'b');

-- query 22
-- A row filter must not become a rewrite of the containing partition.
-- @expect_error=cannot handle provided WHERE expression
ALTER TABLE ice_rest.trc_opt_${uuid0}.partition_rows EXECUTE optimize WHERE k=7;

-- query 23
ALTER TABLE ice_rest.trc_opt_${uuid0}.partition_rows EXECUTE optimize WHERE "$path" = 'missing';

-- query 24
ALTER TABLE ice_rest.trc_opt_${uuid0}.partition_rows EXECUTE optimize WHERE "$file_modified_time" < TIMESTAMP '1970-01-01 00:00:00 UTC';

-- query 25
-- @skip_result_check=true
SET SESSION ice_rest.query_partition_filter_required=true;

-- query 26
-- A temporary order does not register a new sort ID. Keep b untouched.
-- @skip_result_check=true
ALTER TABLE ice_rest.trc_opt_${uuid0}.partition_rows EXECUTE optimize(sorted_by => ARRAY['k DESC NULLS LAST']) WHERE p='a';

-- query 27
-- @result_contains=TEMPORARY_OK
SELECT IF(sum(IF(sort_order_id>0,record_count,0))=1 AND sum(record_count)=8,'TEMPORARY_OK','unexpected order')
FROM ice_rest.trc_opt_${uuid0}."partition_rows$files" WHERE content=0;

-- query 28
-- @skip_result_check=true
ALTER TABLE ice_rest.trc_opt_${uuid0}.partition_rows EXECUTE optimize WHERE "$partition"='p=b';

-- query 29
-- @skip_result_check=true
RESET SESSION ice_rest.query_partition_filter_required;
INSERT INTO ice_rest.trc_opt_${uuid0}.partition_rows VALUES ROW(9, 'a');

-- query 30
-- @result_contains=INHERITED_OK
SELECT IF(sum(IF(sort_order_id>0,record_count,0))=4 AND sum(record_count)=9,'INHERITED_OK','unexpected order')
FROM ice_rest.trc_opt_${uuid0}."partition_rows$files" WHERE content=0;

-- query 31
-- @skip_result_check=true
ALTER TABLE ice_rest.trc_opt_${uuid0}.partition_rows EXECUTE optimize(sorted_by => ARRAY[]) WHERE p IN ('a');

-- query 32
-- @result_contains=DISABLED_OK
SELECT IF(sum(IF(sort_order_id>0,record_count,0))=3 AND sum(record_count)=9,'DISABLED_OK','unexpected order')
FROM ice_rest.trc_opt_${uuid0}."partition_rows$files" WHERE content=0;

-- query 33
SELECT p, count(*) AS row_count, sum(k) AS key_sum
FROM ice_rest.trc_opt_${uuid0}.partition_rows GROUP BY p ORDER BY p;

-- query 34
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest.trc_opt_${uuid0}.empty_rows ;
DROP TABLE IF EXISTS ice_rest.trc_opt_${uuid0}.tiny_rows ;
DROP TABLE IF EXISTS ice_rest.trc_opt_${uuid0}.partition_rows ;
DROP TABLE IF EXISTS ice_rest.trc_opt_${uuid0}.position_rows ;
DROP TABLE IF EXISTS ice_rest.trc_opt_${uuid0}.vector_rows ;
DROP SCHEMA IF EXISTS ice_rest.trc_opt_${uuid0};
