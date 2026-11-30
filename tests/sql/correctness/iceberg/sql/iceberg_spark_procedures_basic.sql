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

-- @sequential=true
-- @order_sensitive=true
-- @tags=iceberg,procedures,spark
-- Verify that retired Spark-style CALL procedures leave Iceberg data unchanged.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_hadoop.ns_${uuid0};
CREATE TABLE ice_hadoop.ns_${uuid0}.orders (
  id INT,
  amount INT
) WITH (format_version = 3);
INSERT INTO ice_hadoop.ns_${uuid0}.orders VALUES ROW(1, 10);

-- query 2
-- @skip_result_check=true
-- @be_log_contains=NOVAROCKS_PARTICIPATION_ESTABLISH_APPLIED
-- @be_log_contains=NOVAROCKS_TASK_CREATE_APPLIED
-- @be_log_contains=NOVAROCKS_CONNECTOR_WRITER_OPENED
INSERT INTO ice_hadoop.ns_${uuid0}.orders VALUES ROW(2, 20);

-- query 3
-- @db=ice_hadoop.ns_${uuid0}
-- @be_log_not_contains=NOVAROCKS_PARTICIPATION_ESTABLISH_APPLIED
-- @be_log_not_contains=NOVAROCKS_TASK_CREATE_APPLIED
-- @be_log_not_contains=NOVAROCKS_CONNECTOR_WRITER_OPENED
-- @expect_trino_error=PROCEDURE_NOT_FOUND,USER_ERROR
-- @expect_error=Procedure not registered: system.rewrite_manifests
CALL ice_hadoop.system.rewrite_manifests("table" => 'ns_${uuid0}.orders');

-- query 4
-- @db=ice_hadoop.ns_${uuid0}
-- @be_log_not_contains=NOVAROCKS_PARTICIPATION_ESTABLISH_APPLIED
-- @be_log_not_contains=NOVAROCKS_TASK_CREATE_APPLIED
-- @be_log_not_contains=NOVAROCKS_CONNECTOR_WRITER_OPENED
-- @expect_trino_error=PROCEDURE_NOT_FOUND,USER_ERROR
-- @expect_error=Procedure not registered: system.rewrite_position_delete_files
CALL ice_hadoop.system.rewrite_position_delete_files("table" => 'ns_${uuid0}.orders');

-- query 5
-- @db=ice_hadoop.ns_${uuid0}
-- @be_log_not_contains=NOVAROCKS_PARTICIPATION_ESTABLISH_APPLIED
-- @be_log_not_contains=NOVAROCKS_TASK_CREATE_APPLIED
-- @be_log_not_contains=NOVAROCKS_CONNECTOR_WRITER_OPENED
-- @expect_trino_error=PROCEDURE_NOT_FOUND,USER_ERROR
-- @expect_error=Procedure not registered: system.remove_orphan_files
CALL ice_hadoop.system.remove_orphan_files("table" => 'ns_${uuid0}.orders', older_than => TIMESTAMP '2020-01-01 00:00:00');

-- query 6
-- @db=ice_hadoop.ns_${uuid0}
SELECT id, amount FROM orders ORDER BY id;

-- query 7
-- @db=ice_hadoop.ns_${uuid0}
-- @be_log_not_contains=NOVAROCKS_PARTICIPATION_ESTABLISH_APPLIED
-- @be_log_not_contains=NOVAROCKS_TASK_CREATE_APPLIED
-- @be_log_not_contains=NOVAROCKS_CONNECTOR_WRITER_OPENED
-- @expect_trino_error=PROCEDURE_NOT_FOUND,USER_ERROR
-- @expect_error=Procedure not registered: system.expire_snapshots
CALL ice_hadoop.system.expire_snapshots("table" => 'ns_${uuid0}.orders', retain_last => 1);

-- query 8
-- @db=ice_hadoop.ns_${uuid0}
-- @be_log_not_contains=NOVAROCKS_CONNECTOR_WRITER_OPENED
-- @expect_trino_error=PROCEDURE_NOT_FOUND,USER_ERROR
-- @expect_error=Procedure not registered: system.rewrite_data_files
CALL ice_hadoop.system.rewrite_data_files("table" => 'ns_${uuid0}.orders', options => MAP(ARRAY['rewrite-all'], ARRAY['true']));

-- query 9
-- @skip_result_check=true
DROP TABLE ice_hadoop.ns_${uuid0}.orders ;
DROP SCHEMA ice_hadoop.ns_${uuid0};
