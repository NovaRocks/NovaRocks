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

-- Request the second key first, once through the probe and once through the build.
SET SESSION join_reordering_strategy = 'NONE';
SET SESSION novarocks_disable_optimizer_rules = 'JoinCommutativity';
SET SESSION join_distribution_type = 'PARTITIONED';
CREATE TABLE ${case_db}.a (k1 BIGINT, k2 BIGINT);
CREATE TABLE ${case_db}.b (k1 BIGINT, k2 BIGINT);
CREATE TABLE ${case_db}.c (k1 BIGINT, k2 BIGINT);
INSERT INTO ${case_db}.a VALUES (1, 2), (2, 1), (NULL, 2);
INSERT INTO ${case_db}.b VALUES (1, 2), (1, 2), (NULL, 2);
INSERT INTO ${case_db}.c VALUES (1, 2), (NULL, 2);

-- @explain_contains=PARTITION: HASH_PARTITIONED (a.k2, a.k1)
-- @explain_contains=PARTITION: HASH_PARTITIONED (b.k2, b.k1)
-- @explain_contains=HASH JOIN (PARTITIONED, INNER, eq: [a.k2 = b.k2, a.k1 = b.k1])
-- @explain_contains=HASH JOIN (PARTITIONED, INNER, eq: [a.k2 = c.k2, a.k1 = c.k1])
SELECT a.k1, a.k2, b.k1, b.k2, c.k1, c.k2
FROM ${case_db}.a a JOIN ${case_db}.b b ON a.k1 = b.k1 AND a.k2 = b.k2
JOIN ${case_db}.c c ON a.k2 = c.k2 AND a.k1 = c.k1;

-- @explain_contains=PARTITION: HASH_PARTITIONED (a.k2, a.k1)
-- @explain_contains=PARTITION: HASH_PARTITIONED (b.k2, b.k1)
-- @explain_contains=HASH JOIN (PARTITIONED, INNER, eq: [a.k2 = b.k2, a.k1 = b.k1])
-- @explain_contains=HASH JOIN (PARTITIONED, INNER, eq: [a.k2 = c.k2, a.k1 = c.k1])
SELECT a.k1, a.k2, b.k1, b.k2, c.k1, c.k2
FROM ${case_db}.a a JOIN ${case_db}.b b ON a.k1 = b.k1 AND a.k2 = b.k2
JOIN ${case_db}.c c ON b.k2 = c.k2 AND b.k1 = c.k1;

-- Each row with x <> y satisfies at most one comparison. Both positions must survive.
CREATE TABLE ${case_db}.single_a (k BIGINT);
CREATE TABLE ${case_db}.single_b (k BIGINT);
CREATE TABLE ${case_db}.pairs (x BIGINT, y BIGINT);
INSERT INTO ${case_db}.single_a VALUES (1), (2), (NULL);
INSERT INTO ${case_db}.single_b VALUES (1), (1), (2), (NULL);
INSERT INTO ${case_db}.pairs VALUES (1, 1), (1, 2), (2, 1), (NULL, NULL);

-- @explain_contains=PARTITION: HASH_PARTITIONED (a.k, b.k)
-- @explain_contains=PARTITION: HASH_PARTITIONED (c.x, c.y)
SELECT a.k, b.k, c.x, c.y
FROM ${case_db}.single_a a JOIN ${case_db}.single_b b ON a.k = b.k
JOIN ${case_db}.pairs c ON a.k = c.x AND b.k = c.y;

-- @explain_contains=PARTITION: HASH_PARTITIONED (b.k, a.k)
-- @explain_contains=PARTITION: HASH_PARTITIONED (c.y, c.x)
SELECT a.k, b.k, c.x, c.y
FROM ${case_db}.single_a a JOIN ${case_db}.single_b b ON a.k = b.k
JOIN ${case_db}.pairs c ON b.k = c.y AND a.k = c.x;
