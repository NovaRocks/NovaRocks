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
-- IV3-8: $manifests lists manifest files with file counts.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.iv38m_db_${uuid0};

-- query 2
-- @skip_result_check=true
CREATE TABLE ice_rest.iv38m_db_${uuid0}.t_${uuid0} (id INT, v INT) WITH (format_version = 3);

-- query 3
-- @skip_result_check=true
INSERT INTO ice_rest.iv38m_db_${uuid0}.t_${uuid0} VALUES ROW(1,10);

-- query 4
-- @skip_result_check=true
INSERT INTO ice_rest.iv38m_db_${uuid0}.t_${uuid0} VALUES ROW(2,20);

-- query 5
-- $manifests is non-empty and reports added data files.
SELECT count(*) > 0 AS has_manifests, sum(added_data_files_count) > 0 AS has_added
  FROM ice_rest.iv38m_db_${uuid0}."t_${uuid0}$manifests";

-- query 6
-- @skip_result_check=true
CREATE TABLE ice_rest.iv38m_db_${uuid0}.v1_${uuid0} (id INT) WITH (format_version = 1);

-- query 7
-- @skip_result_check=true
INSERT INTO ice_rest.iv38m_db_${uuid0}.v1_${uuid0} VALUES ROW(1);

-- query 8
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT count(*) FROM ice_rest.iv38m_db_${uuid0}."v1_${uuid0}$manifests";

-- query 9
SELECT count(*) > 0 AS has_snapshots
  FROM ice_rest.iv38m_db_${uuid0}."v1_${uuid0}$snapshots";

-- query 10
SELECT count(*) > 0 AS has_files
  FROM ice_rest.iv38m_db_${uuid0}."v1_${uuid0}$files";

-- query 11
SELECT * FROM ice_rest.iv38m_db_${uuid0}."t_${uuid0}$manifests" LIMIT 0;

-- query 12
-- @result_contains=REFERENCES_OK
SELECT IF(count(DISTINCT reference_snapshot_id)=2 AND count(*)>count(DISTINCT path)
 AND sum(added_delete_files_count+existing_delete_files_count+deleted_delete_files_count)=0,
 'REFERENCES_OK','wrong manifest references') FROM ice_rest.iv38m_db_${uuid0}."t_${uuid0}$all_manifests";

-- query 13
-- @result_contains=ENTRIES_OK
SELECT IF(count(*)=2 AND sum(e.data_file.record_count)=2,'ENTRIES_OK','duplicate entries')
FROM ice_rest.iv38m_db_${uuid0}."t_${uuid0}$all_entries" e;

-- query 14
-- @result_contains=PROPERTIES_OK
SELECT IF(count_if(key='provider' AND value='iceberg')=1 AND count_if(key='format-version' AND value='3')=1
 AND count_if(key='current-snapshot-id' AND value<>'none')=1 AND count(*)=count(DISTINCT key),
 'PROPERTIES_OK','wrong properties') FROM ice_rest.iv38m_db_${uuid0}."t_${uuid0}$properties";

-- query 15
-- @result_contains=LOG_OK
SELECT IF(count(DISTINCT latest_snapshot_id)=3 AND max(latest_sequence_number)=3 AND min(latest_schema_id) IS NOT NULL
 AND count(DISTINCT file)=count(*)
 AND min(typeof("timestamp"))='timestamp(3) with time zone','LOG_OK','wrong log') FROM ice_rest.iv38m_db_${uuid0}."t_${uuid0}$metadata_log_entries";

-- query 16
-- @skip_result_check=true
CREATE TABLE ice_rest.iv38m_db_${uuid0}.empty_table (n BIGINT);

-- query 17
-- @result_contains=EMPTY_OK
SELECT IF(file_count=0 AND record_count IS NULL AND total_size IS NULL,'EMPTY_OK','wrong aggregate') FROM ice_rest.iv38m_db_${uuid0}."empty_table$partitions";

-- query 18
-- @result_contains=INITIAL_OK
-- A NovaRocks CREATE writes an initial empty append.
SELECT IF(value=(SELECT CAST(snapshot_id AS VARCHAR) FROM ice_rest.iv38m_db_${uuid0}."empty_table$snapshots"),'INITIAL_OK','wrong snapshot') FROM ice_rest.iv38m_db_${uuid0}."empty_table$properties" WHERE key='current-snapshot-id';

-- query 19
-- @skip_result_check=true
CREATE BRANCH dev IN TABLE ice_rest.iv38m_db_${uuid0}.t_${uuid0};

-- query 20
-- @skip_result_check=true
INSERT INTO ice_rest.iv38m_db_${uuid0}.t_${uuid0} @dev VALUES (3,30);

-- query 21
-- @result_contains=BRANCH_OK
SELECT IF(count(DISTINCT reference_snapshot_id)=3 AND
 (SELECT count(*) FROM ice_rest.iv38m_db_${uuid0}."t_${uuid0}$all_entries")=3 AND
 (SELECT count(*) FROM ice_rest.iv38m_db_${uuid0}.t_${uuid0})=2,'BRANCH_OK','wrong history')
 FROM ice_rest.iv38m_db_${uuid0}."t_${uuid0}$all_manifests";

-- query 22
-- @skip_result_check=true
DROP BRANCH dev IN TABLE ice_rest.iv38m_db_${uuid0}.t_${uuid0};

-- query 23
-- @skip_result_check=true
DROP SCHEMA ice_rest.iv38m_db_${uuid0} CASCADE;
