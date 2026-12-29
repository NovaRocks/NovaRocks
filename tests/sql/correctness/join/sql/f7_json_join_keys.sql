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

-- query 1
-- Independently routed JSON and integer key positions both have to match.
-- @explain_contains=HASH JOIN (PARTITIONED, FULL OUTER
WITH l(id, g, j) AS (
  VALUES (1, 7, JSON '1.00'), (2, 7, JSON 'null'),
         (3, 7, CAST(NULL AS JSON)), (4, 8, JSON '1.00')
), r(id, g, j) AS (
  VALUES (11, 7, JSON '1'), (12, 7, JSON 'null'),
         (13, 7, CAST(NULL AS JSON)), (14, 9, JSON '1'),
         (15, 7, JSON '99')
)
SELECT l.id AS left_id, r.id AS right_id,
       json_format(l.j) AS left_json, json_format(r.j) AS right_json
FROM l FULL OUTER JOIN r ON l.g = r.g AND l.j = r.j
ORDER BY left_id NULLS LAST, right_id NULLS LAST;

-- query 2
-- A small build may broadcast. The public values keep their original bytes.
-- @explain_contains=HASH JOIN (BROADCAST, LEFT OUTER
WITH l(id, j) AS (
  VALUES (1, JSON '1.00'), (2, JSON '2.00')
), r(id, j) AS (
  VALUES (11, JSON '1'), (13, CAST(NULL AS JSON))
)
SELECT l.id AS left_id, r.id AS right_id,
       json_format(l.j) AS left_json, json_format(r.j) AS right_json
FROM l LEFT JOIN r ON l.j = r.j
ORDER BY left_id;

-- query 3
-- @non_trino=Trino replaces the compared value with an equal one that prints differently.
-- A same-key comparison does not authorize substituting stored representations.
WITH l(id, j) AS (VALUES (1, JSON '1.00'), (3, JSON '2')),
     r(id, j) AS (VALUES (11, JSON '1'), (12, JSON '2'))
SELECT l.id AS left_id, r.id AS right_id
FROM l JOIN r ON l.j = r.j
WHERE json_format(l.j) = '1.00' AND json_format(r.j) = '1'
ORDER BY left_id, right_id;

-- query 4
-- The direct JSON key rules out all pairs before the checked residual.
-- @explain_contains=HASH JOIN
WITH l(j, text) AS (VALUES (JSON '1', 'not JSON'), (JSON '1.00', '1')),
     r(j) AS (VALUES JSON '2', JSON '3')
SELECT count(*) AS cnt FROM l JOIN r
ON json_parse(l.text) = l.j AND l.j = r.j;

-- query 5
-- A JSON comparison nested under a ROW remains an ordinary residual comparison.
-- @explain_contains=NEST LOOP JOIN
-- @explain_not_contains=HASH JOIN
WITH l(id, j) AS (VALUES (1, JSON '1.00'), (2, JSON '2')),
     r(id, j) AS (VALUES (11, JSON '1'), (13, JSON '3'))
SELECT l.id AS left_id, r.id AS right_id
FROM l JOIN r ON ROW(l.j, l.id) = ROW(r.j, r.id - 10)
ORDER BY left_id, right_id;
