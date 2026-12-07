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
-- The REST catalog publishes both CTAS forms. The explicit-only
-- The iceberg-publication suite covers faults at the publication boundary.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.src (id INT, name VARCHAR(16)) WITH (format_version = 3);

-- query 2
-- @skip_result_check=true
INSERT INTO ${case_db}.src VALUES ROW(1, 'alice'), ROW(2, 'bob');

-- query 3
-- @skip_result_check=true
CREATE TABLE ${case_db}.ctas_dst AS SELECT id, UPPER(name) AS uname FROM ${case_db}.src;

-- query 4
-- @skip_result_check=true
CREATE TABLE IF NOT EXISTS ${case_db}.ctas_dst_if_missing AS SELECT id FROM ${case_db}.src;

-- query 5
SELECT id, CAST(uname AS VARCHAR) AS uname FROM ${case_db}.ctas_dst ORDER BY id;

-- query 6
SELECT id FROM ${case_db}.ctas_dst_if_missing ORDER BY id;

-- query 7
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.ctas_dst_if_missing;
DROP TABLE IF EXISTS ${case_db}.ctas_dst;
DROP TABLE IF EXISTS ${case_db}.src;
