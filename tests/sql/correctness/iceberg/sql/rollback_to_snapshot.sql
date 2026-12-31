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
-- Snapshot IDs are bound at runtime in table-maintenance/snapshot-recovery.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.recovery (id BIGINT)
WITH (max_previous_versions = 2, delete_after_commit_enabled = false);

-- query 2
ALTER TABLE ${case_db}.recovery EXECUTE drop_extended_stats;

-- query 3
-- @skip_result_check=true
INSERT INTO ${case_db}.recovery VALUES (7), (7);
ANALYZE ${case_db}.recovery;
INSERT INTO ${case_db}.recovery VALUES (8);
ANALYZE ${case_db}.recovery;

-- query 4
SHOW STATS FOR ${case_db}.recovery;

-- query 5
ALTER TABLE ${case_db}.recovery EXECUTE drop_extended_stats();

-- query 6
ALTER TABLE ${case_db}.recovery EXECUTE drop_extended_stats;

-- query 7
SHOW STATS FOR ${case_db}.recovery;

-- query 8
-- @skip_result_check=true
ANALYZE ${case_db}.recovery;

-- query 9
SHOW STATS FOR ${case_db}.recovery;

-- query 10
ALTER TABLE ${case_db}.recovery EXECUTE drop_extended_stats;

-- query 11
-- @expect_trino_error=INVALID_TABLE_PROPERTY,USER_ERROR
ALTER TABLE ${case_db}.recovery SET PROPERTIES max_previous_versions = 0;

-- query 12
-- @skip_result_check=true
ALTER TABLE ${case_db}.recovery SET PROPERTIES delete_after_commit_enabled = true;
ALTER TABLE ${case_db}.recovery SET PROPERTIES max_commit_retry = 2;
ALTER TABLE ${case_db}.recovery SET PROPERTIES max_commit_retry = 3;

-- query 13
SELECT count(*) AS versions FROM ice_rest.${case_db}."recovery$metadata_log_entries";

-- query 14
SELECT key, value FROM ice_rest.${case_db}."recovery$properties"
WHERE key IN ('write.metadata.previous-versions-max', 'write.metadata.delete-after-commit.enabled')
ORDER BY key;

-- query 15
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE ${case_db}.recovery EXECUTE rollback_to_snapshot(1) WHERE id = 7;

-- query 16
-- @expect_error=Cannot roll back to unknown snapshot id
ALTER TABLE ${case_db}.recovery EXECUTE rollback_to_snapshot(-2);

-- query 17
-- @expect_error=Cannot roll back to unknown snapshot id
CALL ice_rest.system.rollback_to_snapshot('${case_db}', 'recovery', -2);

-- query 18
SELECT count(*) AS versions FROM ice_rest.${case_db}."recovery$history";

-- query 19
SELECT id FROM ${case_db}.recovery ORDER BY id;

-- query 20
-- @expect_error=Required procedure argument 'SNAPSHOT_ID' is missing
CALL ice_rest.system.rollback_to_snapshot('${case_db}', 'recovery');

-- query 21
-- @expect_error=Duplicate procedure argument: SNAPSHOT_ID
CALL ice_rest.system.rollback_to_snapshot(snapshot_id => 1, snapshot_id => 2);

-- query 22
-- @expect_error=snapshot_id cannot be null
CALL ice_rest.system.rollback_to_snapshot('${case_db}', 'recovery', CAST(NULL AS BIGINT));

-- query 23
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE ${case_db}.recovery EXECUTE drop_extended_stats WHERE id = 8;
