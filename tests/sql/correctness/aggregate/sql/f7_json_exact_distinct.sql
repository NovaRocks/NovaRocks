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

-- query 1
WITH per_group AS (
    SELECT grp, count(*) AS all_rows,
           count(DISTINCT j) FILTER (WHERE participate) AS counted,
           array_agg(DISTINCT j) FILTER (WHERE participate) AS items
    FROM (VALUES
        (1, true, JSON '1'), (1, true, JSON '1.00'),
        (1, true, JSON 'null'), (1, true, CAST(NULL AS JSON)),
        (1, false, JSON '2'), (1, CAST(NULL AS BOOLEAN), JSON '3'),
        (2, false, JSON '4'), (2, CAST(NULL AS BOOLEAN), JSON '5')
    ) t(grp, participate, j)
    GROUP BY grp
)
SELECT grp, all_rows, counted, cardinality(items) AS collected,
       contains(items, JSON '1e0') AS has_one,
       contains(items, JSON 'null') AS has_json_null,
       cardinality(filter(items, x -> x IS NULL)) AS sql_nulls
FROM per_group
ORDER BY grp;

-- query 2
SELECT count(DISTINCT j) AS counted, cardinality(array_agg(DISTINCT j)) AS collected
FROM (VALUES (JSON '1'), (JSON '1.00'), (JSON 'null'), (CAST(NULL AS JSON))) t(j);

-- query 3
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT count(DISTINCT json_parse(doc)) FILTER (WHERE participate)
FROM (VALUES ('1', true), ('invalid JSON', false)) t(doc, participate);

-- query 4
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT array_agg(DISTINCT json_parse(doc)) FILTER (WHERE participate)
FROM (VALUES ('1', true), ('invalid JSON', false)) t(doc, participate);

-- query 5
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT count(DISTINCT j) OVER (ORDER BY seq)
FROM (VALUES (1, JSON '1'), (2, JSON '1.00')) t(seq, j);

-- query 6
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT j FROM (VALUES (JSON '1'), (JSON '1.00')) t(j)
ORDER BY j;

-- query 7
-- @expect_error=can't rewrite distinct to group by on (array<json>).
-- @expect_sql_code=sql.analyze.invalid_argument
-- @expect_sql_phase=Analyze
SELECT array_agg(DISTINCT a)
FROM (VALUES (ARRAY[JSON '1'])) t(a)
WHERE false;

-- query 8
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT row_number() OVER (ORDER BY j)
FROM (VALUES (JSON '1'), (JSON '1.00')) t(j);

-- query 9
SELECT array_agg(DISTINCT JSON_OBJECT('2:3' VALUE NULL RETURNING JSON)) AS items
FROM (VALUES 1, 2) t(n);
