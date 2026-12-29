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
-- An INSERT into an emptied table counts only its own values.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ndv_truncate_${uuid0};

-- query 2
-- @skip_trino=statistics_collect_on_write is a NovaRocks table property.
-- @skip_result_check=true
CREATE TABLE ice_rest.ndv_truncate_${uuid0}.truncated_rows (id BIGINT) WITH (statistics_collect_on_write = true);

-- query 3
-- @only_trino=true
-- @skip_result_check=true
CREATE TABLE ice_rest.ndv_truncate_${uuid0}.truncated_rows (id BIGINT);

-- query 4
-- @skip_result_check=true
INSERT INTO ice_rest.ndv_truncate_${uuid0}.truncated_rows VALUES 1, 2, 3;
TRUNCATE TABLE ice_rest.ndv_truncate_${uuid0}.truncated_rows;
INSERT INTO ice_rest.ndv_truncate_${uuid0}.truncated_rows VALUES 4, 5;

-- query 5
SHOW STATS FOR ice_rest.ndv_truncate_${uuid0}.truncated_rows;

-- query 6
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest.ndv_truncate_${uuid0}.truncated_rows;
DROP SCHEMA IF EXISTS ice_rest.ndv_truncate_${uuid0};
