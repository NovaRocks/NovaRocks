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
CREATE TABLE t1 (id BIGINT) WITH (format_version = 2);
CREATE TABLE t2 (id BIGINT) WITH (format_version = 3);
INSERT INTO t1 VALUES 1,1,2;
INSERT INTO t2 VALUES 3,3;
CREATE MATERIALIZED VIEW branch_counts AS
SELECT count(*) AS n FROM t1 GROUP BY id
UNION ALL
SELECT count(*) AS n FROM t2 GROUP BY id;
REFRESH MATERIALIZED VIEW branch_counts;

-- query 2
SELECT n FROM branch_counts ORDER BY n;

-- query 3
-- @skip_result_check=true
DROP TABLE t2;
CREATE TABLE t2 (id VARCHAR) WITH (format_version = 3);
INSERT INTO t2 VALUES 'x','y';

-- query 4
-- @result_contains=Reason: StateLayoutUnsupported
-- @result_contains=MV refresh: FullReplace
EXPLAIN REFRESH MATERIALIZED VIEW branch_counts;

-- query 5
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW branch_counts;

-- query 6
SELECT n FROM branch_counts ORDER BY n;

-- query 7
-- @skip_result_check=true
DROP TABLE t1;
CREATE TABLE t1 (id VARCHAR) WITH (format_version = 2);
INSERT INTO t1 VALUES 'a','a','b';

-- query 8
-- @result_contains=Reason: StateRebuildRequired
-- @result_contains=MV refresh: FullReplace
EXPLAIN REFRESH MATERIALIZED VIEW branch_counts;

-- query 9
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW branch_counts;

-- query 10
SELECT n FROM branch_counts ORDER BY n;

-- query 11
-- @skip_result_check=true
DROP TABLE t1;
DROP TABLE t2;
CREATE TABLE t1 (id BIGINT) WITH (format_version = 3);
CREATE TABLE t2 (id BIGINT) WITH (format_version = 3);
INSERT INTO t1 VALUES 1,2,2;
INSERT INTO t2 VALUES 2,2;

-- query 12
-- @result_contains=Reason: StateRebuildRequired
-- @result_contains=MV refresh: FullReplace
EXPLAIN REFRESH MATERIALIZED VIEW branch_counts;

-- query 13
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW branch_counts;

-- query 14
SELECT n FROM branch_counts ORDER BY n;

-- query 15
-- @skip_result_check=true
INSERT INTO t2 VALUES 2;
REFRESH MATERIALIZED VIEW branch_counts;

-- query 16
SELECT n FROM branch_counts ORDER BY n;

-- query 17
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS branch_counts;
DROP TABLE IF EXISTS t1;
DROP TABLE IF EXISTS t2;
