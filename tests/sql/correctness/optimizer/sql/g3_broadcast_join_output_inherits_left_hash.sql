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

-- Each scan is partitioned once. Both inner joins preserve the single
-- probe key, so the window requires only a sort above the joins.
DROP TABLE IF EXISTS ${case_db}.g3_bj_left;
DROP TABLE IF EXISTS ${case_db}.g3_bj_right;
DROP TABLE IF EXISTS ${case_db}.g3_bj_small;
CREATE TABLE ${case_db}.g3_bj_left  (k INT, v INT);
CREATE TABLE ${case_db}.g3_bj_right (k INT, w INT);
CREATE TABLE ${case_db}.g3_bj_small (s INT, x INT);
INSERT INTO ${case_db}.g3_bj_left  VALUES ROW(1, 10), ROW(2, 20);
INSERT INTO ${case_db}.g3_bj_right VALUES ROW(1, 100), ROW(2, 200);
INSERT INTO ${case_db}.g3_bj_small VALUES ROW(1, 1000);
ANALYZE ${case_db}.g3_bj_left;
ANALYZE ${case_db}.g3_bj_right;
ANALYZE ${case_db}.g3_bj_small;
-- @non_trino=The verbose plan includes NovaRocks fragment placement and driver domains.
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT a.k, a.v, b.w, ROW_NUMBER() OVER (PARTITION BY a.k ORDER BY a.v NULLS FIRST) AS rn
FROM ${case_db}.g3_bj_left  a
INNER JOIN ${case_db}.g3_bj_right b ON a.k = b.k
INNER JOIN ${case_db}.g3_bj_small s ON a.k = s.s;
