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
-- SHOW STATS with a distinct count older than the data. The k rows were taken
-- from Trino 484 on the same steps.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ndv_older_${uuid0};
CREATE TABLE ice_rest.ndv_older_${uuid0}.older_rows (id BIGINT, k BIGINT) WITH (statistics_collect_on_write = false);
INSERT INTO ice_rest.ndv_older_${uuid0}.older_rows VALUES (1, NULL);
ANALYZE ice_rest.ndv_older_${uuid0}.older_rows WITH (columns = ARRAY['k']);

-- query 2
SHOW STATS FOR ice_rest.ndv_older_${uuid0}.older_rows;

-- query 3
-- @skip_result_check=true
INSERT INTO ice_rest.ndv_older_${uuid0}.older_rows VALUES (2, 7);

-- query 4
-- The NDV of k is still 0, and an NDV of 0 is shown as a column of NULLs.
SHOW STATS FOR ice_rest.ndv_older_${uuid0}.older_rows;

-- query 5
-- That is display only. The value is found.
SELECT id, k FROM ice_rest.ndv_older_${uuid0}.older_rows WHERE k = 7;

-- query 6
-- @skip_result_check=true
ANALYZE ice_rest.ndv_older_${uuid0}.older_rows WITH (columns = ARRAY['id']);

-- query 7
SHOW STATS FOR ice_rest.ndv_older_${uuid0}.older_rows;

-- query 8
-- @skip_result_check=true
ANALYZE ice_rest.ndv_older_${uuid0}.older_rows;

-- query 9
SHOW STATS FOR ice_rest.ndv_older_${uuid0}.older_rows;

-- query 10
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest.ndv_older_${uuid0}.older_rows;
DROP SCHEMA IF EXISTS ice_rest.ndv_older_${uuid0};
