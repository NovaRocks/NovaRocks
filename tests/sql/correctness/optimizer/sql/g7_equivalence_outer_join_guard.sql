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

-- Test Objective:
-- An ON predicate of an outer join must never filter the preserved input.
-- `l.lk = 10` stays in the LEFT OUTER JOIN, so every left row is returned.
-- The equality may still derive `r.rk = 10` for the right input, because the
-- right rows it discards could not match any left row.
DROP TABLE IF EXISTS ${case_db}.g7_outer_l;
DROP TABLE IF EXISTS ${case_db}.g7_outer_r;
CREATE TABLE ${case_db}.g7_outer_l (lk BIGINT, payload BIGINT);
CREATE TABLE ${case_db}.g7_outer_r (rk BIGINT, payload BIGINT);
INSERT INTO ${case_db}.g7_outer_l VALUES ROW(10, 1), ROW(20, 2), ROW(NULL, 3);
INSERT INTO ${case_db}.g7_outer_r VALUES ROW(10, 1), ROW(20, 2), ROW(NULL, 3);
-- @skip_result_check=true
-- @result_contains=LEFT OUTER, eq: [l.lk = r.rk]
-- @result_contains=other: l.lk = 10
-- @result_contains=predicates: r.rk = 10
-- @result_not_contains=predicates: l.lk = 10
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT l.lk, r.rk
FROM ${case_db}.g7_outer_l l
LEFT JOIN ${case_db}.g7_outer_r r ON l.lk = r.rk AND l.lk = 10;

SELECT l.lk, r.rk
FROM ${case_db}.g7_outer_l l
LEFT JOIN ${case_db}.g7_outer_r r ON l.lk = r.rk AND l.lk = 10
ORDER BY l.lk NULLS LAST;
