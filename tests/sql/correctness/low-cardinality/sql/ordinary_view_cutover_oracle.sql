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

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.visits (visit_id INTEGER, city VARCHAR, bytes VARBINARY) WITH (format_version = 3);
-- query 2
-- @skip_result_check=true
INSERT INTO ${case_db}.visits VALUES
    (1, 'Brighton Marina', X'FF00'),
    (2, 'Oslo', X'03'),
    (3, 'Brighton Marina', X'00'),
    (4, NULL, NULL),
    (5, 'Björk Harbour', X'000102030405060708090A0B0C');
-- query 3
-- @skip_result_check=true
CREATE TABLE ${case_db}.cities (city VARCHAR) WITH (format_version = 3);
-- query 4
-- @skip_result_check=true
INSERT INTO ${case_db}.cities VALUES 'Brighton Marina', 'Oslo';
SET SESSION novarocks_cbo_broadcast_node_mem_budget_bytes = 0;
-- query 5
-- @explain_contains=HASH JOIN (PARTITIONED, INNER
-- @be_log_contains=NOVAROCKS_CONNECTOR_SCAN_FIRST_CHUNK utf8_offsets=0 utf8_view=1 utf8_dictionary=0
SELECT v.city, upper(v.city) AS upper_city, count(*) AS n
FROM ${case_db}.visits v JOIN ${case_db}.cities c ON v.city = c.city
WHERE v.city LIKE 'B%'
GROUP BY v.city
ORDER BY v.city;
-- query 6
-- @be_log_contains=NOVAROCKS_CONNECTOR_SCAN_FIRST_CHUNK utf8_offsets=0 utf8_view=1 utf8_dictionary=0 binary_offsets=0 binary_view=1
SELECT visit_id, city, length(city) AS chars, to_hex(bytes) AS hex_bytes
FROM ${case_db}.visits
WHERE city LIKE 'B%'
ORDER BY visit_id;
-- query 7
SELECT city, count(*) AS n FROM ${case_db}.visits WHERE city LIKE 'B%' GROUP BY city ORDER BY city;
-- query 8
-- @skip_result_check=true
CREATE TABLE ${case_db}.copied (city VARCHAR) WITH (format_version = 3);
-- query 9
-- @skip_result_check=true
INSERT INTO ${case_db}.copied
SELECT v.city FROM ${case_db}.visits v JOIN ${case_db}.cities c ON v.city = c.city WHERE v.city LIKE 'B%';
-- query 10
SELECT city FROM ${case_db}.copied ORDER BY city;
