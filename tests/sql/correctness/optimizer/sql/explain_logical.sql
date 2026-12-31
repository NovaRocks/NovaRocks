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
-- Preserve logical text selected by the session, and verify distributed
-- JSON independently of the text detail setting.
DROP TABLE IF EXISTS ${case_db}.explain_logical_l;
DROP TABLE IF EXISTS ${case_db}.explain_logical_r;
CREATE TABLE ${case_db}.explain_logical_l (k INT, v INT);
CREATE TABLE ${case_db}.explain_logical_r (k INT, v INT);
INSERT INTO ${case_db}.explain_logical_l VALUES ROW(1, 10), ROW(2, 20);
INSERT INTO ${case_db}.explain_logical_r VALUES ROW(1, 100), ROW(3, 300);

-- @skip_result_check=true
-- @result_contains=PROJECT [
-- @result_contains=INNER JOIN
-- @result_contains=on: l.k = r.k
-- @result_contains=0:SCAN
-- @result_not_contains=PLAN FRAGMENT
-- @result_not_contains=HASH JOIN
EXPLAIN WITH SESSION novarocks_explain_detail = 'LOGICAL'
SELECT l.k, r.v
FROM ${case_db}.explain_logical_l l
INNER JOIN ${case_db}.explain_logical_r r ON l.k = r.k;

-- @skip_result_check=true
-- @result_contains="name":"Output"
-- @result_contains="type":"integer"
-- @result_contains="name":"Values"
EXPLAIN (FORMAT JSON) SELECT 1 AS answer;

-- @skip_result_check=true
-- @result_contains="name":"InnerJoin"
-- @result_contains="name":"Aggregate"
-- @result_contains="name":"RemoteSource"
-- @result_not_contains="name":"RemoteMerge"
EXPLAIN (TYPE LOGICAL, FORMAT JSON)
SELECT l.k, sum(r.v)
FROM ${case_db}.explain_logical_l l JOIN ${case_db}.explain_logical_r r ON l.k = r.k
GROUP BY l.k;

-- @skip_result_check=true
-- @result_contains="name":"LocalMerge"
-- @result_contains="name":"PartialSort"
-- @result_contains="orderBy"
-- @result_contains="name":"RemoteMerge"
EXPLAIN (TYPE DISTRIBUTED, FORMAT JSON)
SELECT k FROM ${case_db}.explain_logical_l ORDER BY k DESC NULLS FIRST;

-- @skip_result_check=true
-- @result_contains="name":"RemoteMerge"
-- @result_contains="name":"TopNPartial"
-- @result_contains="name":"Limit"
-- @result_contains="step":"FINAL"
-- @result_contains="offset":"1"
EXPLAIN (TYPE DISTRIBUTED, FORMAT JSON)
SELECT k FROM ${case_db}.explain_logical_l ORDER BY k DESC NULLS FIRST OFFSET 1 LIMIT 2;

-- @skip_result_check=true
-- @result_contains="withTies":"true"
-- @result_not_contains="name":"RemoteMerge"
-- @result_contains="count":"1"
EXPLAIN (FORMAT JSON)
SELECT k FROM ${case_db}.explain_logical_l ORDER BY k FETCH FIRST 1 ROW WITH TIES;

-- @skip_result_check=true
-- @result_contains="name":"Filter"
-- @result_contains=random
-- @result_not_contains="name":"Sample"
EXPLAIN (FORMAT JSON)
SELECT k FROM ${case_db}.explain_logical_l TABLESAMPLE BERNOULLI (50);

-- The scan runs on several nodes, so its rows are merged in one last stage.
-- That stage delivers the result and has number 0.
-- @skip_result_check=true
-- @result_contains={"0":{"descriptor":{"columnNames":"[k, v]"}
-- @result_contains="sourceFragmentIds":"[1]"
-- @result_contains=,"1":{"descriptor":
-- @result_contains="name":"RemoteMerge"
-- @result_not_contains=,"2":{"descriptor":
EXPLAIN (TYPE DISTRIBUTED, FORMAT JSON)
SELECT k, v FROM ${case_db}.explain_logical_l ORDER BY v DESC LIMIT 3;
