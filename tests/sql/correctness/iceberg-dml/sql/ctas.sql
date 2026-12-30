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
-- The REST catalog publishes both populated and empty CTAS results.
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
-- @expect_update_count=0
-- @skip_result_check=true
CREATE TABLE ${case_db}.ctas_empty (renamed)
AS SELECT 10 / (id - id) FROM ${case_db}.src WITH NO DATA;

-- query 8
SELECT count(*) AS n FROM ${case_db}.ctas_empty;

-- query 9
-- @expect_update_count=1
-- @skip_result_check=true
CREATE TABLE ${case_db}.load_log (id, changed_at) AS
SELECT CAST(7 AS SMALLINT), TIMESTAMP '2026-05-01 16:00:00.123 UTC';

-- query 10
-- @expect_update_count=0
-- @skip_result_check=true
CREATE TABLE IF NOT EXISTS ${case_db}.load_log AS SELECT 1 / (id - id) AS bad FROM ${case_db}.src;

-- query 11
-- @skip_result_check=true
INSERT INTO ${case_db}.load_log VALUES (NULL, NULL);

-- query 12
SELECT * FROM ${case_db}.load_log ORDER BY id NULLS LAST;

-- query 13
-- @skip_result_check=true
CREATE TABLE ${case_db}.ctas_aliases (a, b)
AS SELECT CAST(7 AS SMALLINT), CAST('xy' AS CHAR(2)) WITH DATA;
INSERT INTO ${case_db}.ctas_aliases VALUES (NULL, NULL);

-- query 14
SELECT * FROM ${case_db}.ctas_aliases ORDER BY a NULLS LAST;

-- query 15
-- @skip_result_check=true
-- @expect_update_count=1
CREATE OR REPLACE TABLE ${case_db}.ctas_dst (id, label)
AS SELECT id, LOWER(uname) FROM ${case_db}.ctas_dst WHERE id = 2;

-- query 16
SELECT id, label FROM ${case_db}.ctas_dst;

-- query 17
-- @skip_result_check=true
-- @expect_update_count=0
CREATE OR REPLACE TABLE ${case_db}.ctas_dst (id)
AS SELECT id FROM ${case_db}.ctas_dst WITH NO DATA;

-- query 18
SELECT count(id) AS n FROM ${case_db}.ctas_dst;

-- query 19
-- @skip_result_check=true
CREATE OR REPLACE TABLE ${case_db}.ctas_dst (id INTEGER, note VARCHAR);
INSERT INTO ${case_db}.ctas_dst (id) VALUES 42;

-- query 20
SELECT id, note FROM ${case_db}.ctas_dst;

-- query 21
-- @skip_result_check=true
-- @expect_update_count=0
CREATE OR REPLACE TABLE ${case_db}.ctas_dst AS SELECT id FROM ${case_db}.src WHERE id < 0;

-- query 22
SELECT count(*) AS n FROM ${case_db}.ctas_dst;

-- query 23
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.ctas_empty;
DROP TABLE IF EXISTS ${case_db}.ctas_aliases;
DROP TABLE IF EXISTS ${case_db}.ctas_dst_if_missing;
DROP TABLE IF EXISTS ${case_db}.ctas_dst;
DROP TABLE IF EXISTS ${case_db}.load_log;
DROP TABLE IF EXISTS ${case_db}.src;
