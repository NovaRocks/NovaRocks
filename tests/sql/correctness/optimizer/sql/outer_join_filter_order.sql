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

-- WHERE terms that stay above an outer join keep their written order, so a row
-- the first term removes never reaches the division. The three pairs of tables
-- differ only in their single rows.
SET SESSION join_reordering_strategy = 'NONE';
CREATE TABLE ${case_db}.a_match (k BIGINT, x BIGINT);
CREATE TABLE ${case_db}.a_other (k BIGINT, x BIGINT);
CREATE TABLE ${case_db}.b_zero (k BIGINT, w BIGINT);
CREATE TABLE ${case_db}.b_five (k BIGINT, w BIGINT);
INSERT INTO ${case_db}.a_match VALUES (5, 1);
INSERT INTO ${case_db}.a_other VALUES (6, 1);
INSERT INTO ${case_db}.b_zero VALUES (5, 0);
INSERT INTO ${case_db}.b_five VALUES (5, 5);

-- The matched row fails a.x IS NULL first.
-- @non_trino=SQL does not fix the order in which predicates are evaluated.
SELECT a.k, a.x, b.k, b.w FROM ${case_db}.a_match a RIGHT JOIN ${case_db}.b_zero b ON a.k = b.k
WHERE a.x IS NULL AND 100 / b.w > 10 AND b.k = 5;
-- @non_trino=SQL does not fix the order in which predicates are evaluated.
SELECT a.k, a.x, b.k, b.w FROM ${case_db}.a_match a FULL JOIN ${case_db}.b_zero b ON a.k = b.k
WHERE a.x IS NULL AND 100 / b.w > 10 AND b.k = 5;

-- An unmatched row passes the first term and is divided.
SELECT a.k, a.x, b.k, b.w FROM ${case_db}.a_other a RIGHT JOIN ${case_db}.b_five b ON a.k = b.k
WHERE a.x IS NULL AND 100 / b.w > 10 AND b.k = 5;
SELECT a.k, a.x, b.k, b.w FROM ${case_db}.a_other a FULL JOIN ${case_db}.b_five b ON a.k = b.k
WHERE a.x IS NULL AND 100 / b.w > 10 AND b.k = 5;

-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT a.k, a.x, b.k, b.w FROM ${case_db}.a_other a RIGHT JOIN ${case_db}.b_zero b ON a.k = b.k
WHERE a.x IS NULL AND 100 / b.w > 10 AND b.k = 5;
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT a.k, a.x, b.k, b.w FROM ${case_db}.a_other a FULL JOIN ${case_db}.b_zero b ON a.k = b.k
WHERE a.x IS NULL AND 100 / b.w > 10 AND b.k = 5;

-- The key filter of the preserved side moves although the product stays.
SELECT a.k, a.x, b.w FROM ${case_db}.a_match a LEFT JOIN ${case_db}.b_zero b ON a.k = b.k
WHERE a.x * 2 > 1 AND a.k = 5;
SELECT a.k, a.x, b.w FROM ${case_db}.a_other a LEFT JOIN ${case_db}.b_zero b ON a.k = b.k
WHERE a.x * 2 > 1 AND a.k = 6;
