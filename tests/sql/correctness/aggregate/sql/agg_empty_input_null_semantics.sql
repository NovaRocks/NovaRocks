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
-- Test Objective:
-- 1. Validate aggregate output on empty filtered input.
-- 2. Prevent regressions in COUNT vs nullable aggregate semantics.
-- Test Flow:
-- 1. Create/reset source table.
-- 2. Insert deterministic rows.
-- 3. Aggregate on an empty predicate and assert scalar output.
-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.t_agg_empty_input_null_semantics (
    g INT,
    v INT
) WITH (format_version = 3);

-- query 2
-- @skip_result_check=true
INSERT INTO ${case_db}.t_agg_empty_input_null_semantics VALUES
    ROW(1, 10),
    ROW(2, NULL);

-- query 3
SELECT
    COUNT(*) AS c_all,
    COUNT(v) AS c_not_null,
    SUM(v) AS s_v,
    AVG(v) AS avg_v,
    MIN(v) AS min_v,
    MAX(v) AS max_v
FROM ${case_db}.t_agg_empty_input_null_semantics
WHERE g = 999;

-- query 4
SELECT bitwise_or_agg(v) AS bits, to_hex(checksum(v)) AS all_null,
       to_hex(checksum(v) FILTER (WHERE g = 1)) AS no_rows
FROM ${case_db}.t_agg_empty_input_null_semantics WHERE g = 2;

-- query 5
SELECT bitwise_and_agg(x) AS band, bitwise_or_agg(x) AS bor, bitwise_xor_agg(x) AS bxor,
       bitwise_xor_agg(DISTINCT x) AS dxor, to_hex(checksum(x)) AS digest,
       to_hex(checksum(DISTINCT x)) AS distinct_digest
FROM (VALUES BIGINT '6', 3, 3, NULL, NULL) t(x);

-- query 6
SELECT to_hex(checksum(CAST(12.3 AS NUMBER))) AS num,
       to_hex(checksum(CAST(1 AS VARIANT))) AS variant_hash,
       to_hex(checksum(ARRAY[CAST(1 AS VARIANT), NULL])) AS nested,
       to_hex(checksum(json_parse('{"a":1}'))) AS doc,
       to_hex(checksum(ROW(ARRAY[1,NULL,2],MAP(ARRAY['x'],ARRAY[1])))) AS compound;

-- query 7
SELECT to_hex(checksum(DISTINCT v)) AS digest, to_hex(checksum(v)) AS full_digest
FROM (VALUES (CAST(1 AS VARIANT)), (CAST(1 AS VARIANT)), (CAST(2 AS VARIANT)), (NULL), (NULL)) t(v);

-- query 8
SELECT to_hex(checksum(CAST(x AS BIGINT))) AS digest, bitwise_xor_agg(x) AS xor_value
FROM (VALUES (BIGINT '-9223372036854775808'), (BIGINT '-1'), (NULL)) t(x);

-- query 9
-- @expect_trino_error=EXPRESSION_NOT_IN_DISTINCT,USER_ERROR
SELECT bitwise_xor_agg(DISTINCT x ORDER BY i) FROM (VALUES (1,2),(2,2),(3,1)) t(i,x);
