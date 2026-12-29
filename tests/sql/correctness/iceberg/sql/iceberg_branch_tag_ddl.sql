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
-- Validate ALTER TABLE ... CREATE/DROP BRANCH|TAG happy path on iceberg.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.iceberg_ref_db_${uuid0};

-- query 2
-- @skip_result_check=true
CREATE TABLE ice_rest.iceberg_ref_db_${uuid0}.t_ref_${uuid0} (id INT, v INT);

-- query 3
-- @skip_result_check=true
INSERT INTO ice_rest.iceberg_ref_db_${uuid0}.t_ref_${uuid0} VALUES ROW(1, 10), ROW(2, 20);

-- query 4
-- @skip_trino=Trino cannot create Iceberg branches.
-- @skip_result_check=true
-- @nova_extension=iceberg branch and tag DDL
CREATE BRANCH dev IN TABLE ice_rest.iceberg_ref_db_${uuid0}.t_ref_${uuid0};

-- query 5
-- @skip_trino=Trino cannot create Iceberg branches.
-- @skip_result_check=true
CREATE BRANCH IF NOT EXISTS dev IN TABLE ice_rest.iceberg_ref_db_${uuid0}.t_ref_${uuid0};

-- query 6
-- @skip_trino=Trino cannot create Iceberg branches.
-- @skip_result_check=true
CREATE OR REPLACE BRANCH dev IN TABLE ice_rest.iceberg_ref_db_${uuid0}.t_ref_${uuid0};

-- query 7
-- @skip_trino=Trino cannot create Iceberg tags.
-- @skip_result_check=true
ALTER TABLE ice_rest.iceberg_ref_db_${uuid0}.t_ref_${uuid0} EXECUTE create_tag(name => 'release_v1', replace => false, if_not_exists => false);

-- query 8
-- @skip_trino=Trino cannot create Iceberg tags.
-- @skip_result_check=true
ALTER TABLE ice_rest.iceberg_ref_db_${uuid0}.t_ref_${uuid0} EXECUTE drop_tag(name => 'release_v1', if_exists => false);

-- query 9
-- @skip_trino=Trino cannot create Iceberg branches.
-- @skip_result_check=true
DROP BRANCH IF EXISTS dev IN TABLE ice_rest.iceberg_ref_db_${uuid0}.t_ref_${uuid0};

-- query 10
-- @skip_trino=Trino cannot create Iceberg branches.
-- @skip_result_check=true
DROP BRANCH IF EXISTS dev IN TABLE ice_rest.iceberg_ref_db_${uuid0}.t_ref_${uuid0};

-- query 11
-- @skip_result_check=true
DROP TABLE ice_rest.iceberg_ref_db_${uuid0}.t_ref_${uuid0};

-- query 12
-- @skip_result_check=true
DROP SCHEMA ice_rest.iceberg_ref_db_${uuid0};
