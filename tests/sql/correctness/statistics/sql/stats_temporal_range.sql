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

-- The bounds span ten days. No distinct counts are collected.
CREATE TABLE ${case_db}.temporal_rows (
    id INTEGER,
    d DATE,
    ts TIMESTAMP(6),
    ns TIMESTAMP(9),
    tz TIMESTAMP(6) WITH TIME ZONE,
    nz TIMESTAMP(9) WITH TIME ZONE
) WITH (format_version = 3, statistics_collect_on_write = false);
INSERT INTO ${case_db}.temporal_rows VALUES
    (0, DATE '2024-01-01', TIMESTAMP '2024-01-01 00:00:00.000000', TIMESTAMP '2024-01-01 00:00:00.000000000', TIMESTAMP '2024-01-01 00:00:00.000000 UTC', TIMESTAMP '2024-01-01 00:00:00.000000000 UTC'),
    (1, DATE '2024-01-02', TIMESTAMP '2024-01-02 00:00:00.000000', TIMESTAMP '2024-01-02 00:00:00.000000000', TIMESTAMP '2024-01-02 00:00:00.000000 UTC', TIMESTAMP '2024-01-02 00:00:00.000000000 UTC'),
    (2, DATE '2024-01-03', TIMESTAMP '2024-01-03 00:00:00.000000', TIMESTAMP '2024-01-03 00:00:00.000000000', TIMESTAMP '2024-01-03 00:00:00.000000 UTC', TIMESTAMP '2024-01-03 00:00:00.000000000 UTC'),
    (3, DATE '2024-01-04', TIMESTAMP '2024-01-04 00:00:00.000000', TIMESTAMP '2024-01-04 00:00:00.000000000', TIMESTAMP '2024-01-04 00:00:00.000000 UTC', TIMESTAMP '2024-01-04 00:00:00.000000000 UTC'),
    (4, DATE '2024-01-05', TIMESTAMP '2024-01-05 00:00:00.000000', TIMESTAMP '2024-01-05 00:00:00.000000000', TIMESTAMP '2024-01-05 00:00:00.000000 UTC', TIMESTAMP '2024-01-05 00:00:00.000000000 UTC'),
    (5, DATE '2024-01-06', TIMESTAMP '2024-01-06 00:00:00.000000', TIMESTAMP '2024-01-06 00:00:00.000000000', TIMESTAMP '2024-01-06 00:00:00.000000 UTC', TIMESTAMP '2024-01-06 00:00:00.000000000 UTC'),
    (6, DATE '2024-01-07', TIMESTAMP '2024-01-07 00:00:00.000000', TIMESTAMP '2024-01-07 00:00:00.000000000', TIMESTAMP '2024-01-07 00:00:00.000000 UTC', TIMESTAMP '2024-01-07 00:00:00.000000000 UTC'),
    (7, DATE '2024-01-08', TIMESTAMP '2024-01-08 00:00:00.000000', TIMESTAMP '2024-01-08 00:00:00.000000000', TIMESTAMP '2024-01-08 00:00:00.000000 UTC', TIMESTAMP '2024-01-08 00:00:00.000000000 UTC'),
    (8, DATE '2024-01-09', TIMESTAMP '2024-01-09 00:00:00.000000', TIMESTAMP '2024-01-09 00:00:00.000000000', TIMESTAMP '2024-01-09 00:00:00.000000 UTC', TIMESTAMP '2024-01-09 00:00:00.000000000 UTC'),
    (10, DATE '2024-01-11', TIMESTAMP '2024-01-11 00:00:00.000000', TIMESTAMP '2024-01-11 00:00:00.000000000', TIMESTAMP '2024-01-11 00:00:00.000000 UTC', TIMESTAMP '2024-01-11 00:00:00.000000000 UTC');
SHOW STATS FOR ${case_db}.temporal_rows;

-- @skip_result_check=true
-- @result_contains=Estimates: {rows: 5 (
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT id FROM ${case_db}.temporal_rows WHERE d >= DATE '2024-01-03' AND d < DATE '2024-01-08';
SELECT id FROM ${case_db}.temporal_rows WHERE d >= DATE '2024-01-03' AND d < DATE '2024-01-08' ORDER BY id;

-- @skip_result_check=true
-- @result_contains=Estimates: {rows: 5 (
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT id FROM ${case_db}.temporal_rows WHERE ts >= TIMESTAMP '2024-01-03 00:00:00.000000' AND ts < TIMESTAMP '2024-01-08 00:00:00.000000';
SELECT id FROM ${case_db}.temporal_rows WHERE ts >= TIMESTAMP '2024-01-03 00:00:00.000000' AND ts < TIMESTAMP '2024-01-08 00:00:00.000000' ORDER BY id;

-- @skip_result_check=true
-- @result_contains=Estimates: {rows: 5 (
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT id FROM ${case_db}.temporal_rows WHERE ns >= TIMESTAMP '2024-01-03 00:00:00.000000000' AND ns < TIMESTAMP '2024-01-08 00:00:00.000000000';
SELECT id FROM ${case_db}.temporal_rows WHERE ns >= TIMESTAMP '2024-01-03 00:00:00.000000000' AND ns < TIMESTAMP '2024-01-08 00:00:00.000000000' ORDER BY id;

-- @skip_result_check=true
-- @result_contains=Estimates: {rows: 5 (
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT id FROM ${case_db}.temporal_rows WHERE tz >= TIMESTAMP '2024-01-03 00:00:00.000000 UTC' AND tz < TIMESTAMP '2024-01-08 00:00:00.000000 UTC';
SELECT id FROM ${case_db}.temporal_rows WHERE tz >= TIMESTAMP '2024-01-03 00:00:00.000000 UTC' AND tz < TIMESTAMP '2024-01-08 00:00:00.000000 UTC' ORDER BY id;

-- @skip_result_check=true
-- @result_contains=Estimates: {rows: 5 (
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT id FROM ${case_db}.temporal_rows WHERE nz >= TIMESTAMP '2024-01-03 00:00:00.000000000 UTC' AND nz < TIMESTAMP '2024-01-08 00:00:00.000000000 UTC';
SELECT id FROM ${case_db}.temporal_rows WHERE nz >= TIMESTAMP '2024-01-03 00:00:00.000000000 UTC' AND nz < TIMESTAMP '2024-01-08 00:00:00.000000000 UTC' ORDER BY id;
DROP TABLE ${case_db}.temporal_rows;
