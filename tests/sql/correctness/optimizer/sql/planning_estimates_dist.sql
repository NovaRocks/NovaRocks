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

-- Four orders. Each has two items, and only the first two were paid.
-- Orders to payments is the cheap first join. Each count identifies one join.
CREATE TABLE ${case_db}.o (id BIGINT, payment BIGINT);
CREATE TABLE ${case_db}.i (order_id BIGINT, quantity BIGINT);
CREATE TABLE ${case_db}.p (id BIGINT);
INSERT INTO ${case_db}.o VALUES (1, 1), (2, 2), (3, 3), (4, 4);
INSERT INTO ${case_db}.i VALUES (1, 1), (1, 1), (2, 1), (2, 1), (3, 1), (3, 1), (4, 0), (4, 0);
INSERT INTO ${case_db}.p VALUES (1), (2);
ANALYZE ${case_db}.o;
ANALYZE ${case_db}.i;
ANALYZE ${case_db}.p;

-- The whole plan is recorded, so every node shows its line and no other.
-- @skip_trino=EXPLAIN prints the NovaRocks plan.
EXPLAIN
SELECT o.id, i.quantity FROM ${case_db}.o o
JOIN ${case_db}.i i ON o.id = i.order_id JOIN ${case_db}.p p ON o.payment = p.id;

-- @skip_result_check=true
-- @result_contains=Estimates: {rows: 4 (
-- @result_not_contains=Reorder joins cost
EXPLAIN ANALYZE
SELECT o.id, i.quantity FROM ${case_db}.o o
JOIN ${case_db}.i i ON o.id = i.order_id JOIN ${case_db}.p p ON o.payment = p.id;

-- @skip_result_check=true
-- @result_contains=Reorder joins cost : {rows: 2 (
-- @result_contains=Reorder joins cost : {rows: 4 (
EXPLAIN ANALYZE VERBOSE
SELECT o.id, i.quantity FROM ${case_db}.o o
JOIN ${case_db}.i i ON o.id = i.order_id JOIN ${case_db}.p p ON o.payment = p.id;

-- @skip_result_check=true
-- @result_contains=Estimates: {rows: 4 (
-- @result_not_contains=Reorder joins cost
EXPLAIN ANALYZE VERBOSE WITH SESSION join_reordering_strategy = 'NONE'
SELECT o.id, i.quantity FROM ${case_db}.o o
JOIN ${case_db}.i i ON o.id = i.order_id JOIN ${case_db}.p p ON o.payment = p.id;

-- An outer join has a fixed order.
-- @skip_result_check=true
-- @result_contains=OUTER
-- @result_contains=Estimates: {rows: 8 (
-- @result_not_contains=Reorder joins cost
EXPLAIN ANALYZE VERBOSE
SELECT o.id, i.quantity FROM ${case_db}.o o LEFT JOIN ${case_db}.i i ON o.id = i.order_id;

-- A system table has no row count. Counting its rows still returns one row.
-- @skip_trino=EXPLAIN prints the NovaRocks plan.
EXPLAIN SELECT node_id FROM system.runtime.nodes;
-- @skip_trino=EXPLAIN prints the NovaRocks plan.
EXPLAIN SELECT count(*) FROM system.runtime.nodes;

-- The count has a known size, but the scan below it is priced from a
-- placeholder. The join above it therefore shows no cumulative cost, while the
-- join between the two tables does. The key of the upper join reads both
-- tables, so no other order exists. One coordinator and three workers make n 4.
-- @skip_result_check=true
-- @result_contains=Estimates: {rows: 1 (
-- @result_contains=Reorder joins cost : {rows: 8 (
-- @result_not_contains=Reorder joins cost : {rows: 4 (
-- @result_not_contains=Reorder joins cost : {rows: 2 (
-- @result_not_contains=Reorder joins cost : {rows: 1 (
EXPLAIN ANALYZE VERBOSE
SELECT o.id, i.quantity FROM ${case_db}.o o JOIN ${case_db}.i i ON o.id = i.order_id
JOIN (SELECT count(*) AS n FROM system.runtime.nodes) s ON o.id + i.quantity = s.n;
-- @non_trino=The rows depend on the number of cluster nodes.
SELECT o.id, i.quantity FROM ${case_db}.o o JOIN ${case_db}.i i ON o.id = i.order_id
JOIN (SELECT count(*) AS n FROM system.runtime.nodes) s ON o.id + i.quantity = s.n
ORDER BY o.id, i.quantity;
