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

-- Migrated from dev/test/sql/test_function/T/test_str_to_map
-- Test Objective:
-- 1. Validate split_to_map() correctly parses string values into maps.
-- 2. Validate cardinality of resulting maps over a large dataset (10000 rows).
-- 3. Ensure sum of cardinalities matches expected total.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.t1(c1 INT, c2 VARCHAR) WITH (format_version = 3);

-- query 2
-- @skip_result_check=true
USE ${case_db};
INSERT INTO t1
SELECT i, concat(CAST(i AS VARCHAR), ':value')
FROM TABLE(sequence(1, 10000)) AS source(i);

-- query 3
USE ${case_db};
select sum(cardinality(split_to_map(c2, ',', ':'))) from t1;

-- query 4
-- @skip_result_check=true
CREATE TABLE ${case_db}.samples (id INTEGER, label VARCHAR, digits VARCHAR, pairs VARCHAR)
WITH (format_version = 3);

-- query 5
-- @skip_result_check=true
CREATE TABLE ${case_db}.patterns (id INTEGER, pattern VARCHAR, separator VARCHAR)
WITH (format_version = 3);

-- query 6
-- @skip_result_check=true
INSERT INTO ${case_db}.samples VALUES
    (1, 'Robert', '79927398713', '猫:1,b:0,猫:2,猫:2,'),
    (2, '猫a', '１', 'x:1,x:2,bad'),
    (3, '中文', '', '猫=>三||猫=>四'),
    (4, NULL, NULL, NULL);

-- query 7
-- @skip_result_check=true
INSERT INTO ${case_db}.patterns VALUES (1, 'Ro', ','), (2, '猫b', ','), (3, '文', '||'), (4, 'x', '');

-- query 8
-- @skip_result_check=true
SET SESSION novarocks_cbo_broadcast_node_mem_budget_bytes = 0;

-- query 9
-- @explain_contains=HASH JOIN (PARTITIONED, INNER
-- @explain_contains=PARTITION: HASH_PARTITIONED
-- @statement_stage_exists=nodes>=2,processedRows>0
-- @order_sensitive=true
SELECT s.id, starts_with(label, pattern) AS prefix_ok, ends_with(label, pattern) AS suffix_ok,
       TRY(hamming_distance(label, pattern)) AS mismatches,
       levenshtein_distance(label, pattern) AS edits, TRY(luhn_check(digits)) AS valid_digits,
       TRY(soundex(label)) AS code,
       element_at(TRY(split_to_multimap(pairs, separator, IF(separator = '||', '=>', ':'))), '猫') AS ordered_values
FROM ${case_db}.samples s JOIN ${case_db}.patterns p ON s.id = p.id
ORDER BY s.id;

-- query 10
-- @skip_result_check=true
RESET SESSION novarocks_cbo_broadcast_node_mem_budget_bytes;

-- query 11
-- @skip_result_check=true
DROP TABLE ${case_db}.samples;

-- query 12
-- @skip_result_check=true
DROP TABLE ${case_db}.patterns;
