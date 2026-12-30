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

-- @order_sensitive=true

-- query 1
SELECT i, array_join(array_agg(DISTINCT v ORDER BY k) OVER w, ',', '_') AS items,
       listagg(DISTINCT v, '|') WITHIN GROUP (ORDER BY k) OVER w AS labels,
       array_join(array_agg(DISTINCT v ORDER BY v) OVER w, ',', '_') AS by_value,
       count(DISTINCT v ORDER BY k) OVER w AS n
FROM (VALUES (1,'b',2),(2,'b',1),(3,'a',3),(4,'b',1),(5,NULL,0)) t(i,v,k)
WINDOW w AS (ORDER BY i ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
ORDER BY i;

-- query 2
WITH collected AS (
    SELECT i, array_agg(DISTINCT j ORDER BY k) OVER w AS scalar_items,
           array_agg(DISTINCT ARRAY[j] ORDER BY k) OVER w AS arrays,
           array_agg(DISTINCT ROW(j) ORDER BY k) OVER w AS records,
           array_agg(DISTINCT MAP(ARRAY[1], ARRAY[j]) ORDER BY k) OVER w AS maps
    FROM (VALUES (1,JSON '1',1),(2,JSON '1.0',1),(3,JSON '1',2),(4,JSON '1.0',1)) t(i,j,k)
    WINDOW w AS (ORDER BY i ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
)
SELECT i, cardinality(scalar_items) AS n, json_format(scalar_items[1]) AS first_item,
       cardinality(arrays) AS na, json_format(arrays[1][1]) AS first_array,
       cardinality(records) AS nr, json_format(records[1][1]) AS first_record,
       cardinality(maps) AS nm, json_format(element_at(maps[1],1)) AS first_map
FROM collected ORDER BY i;

-- query 3
SELECT i, array_join(array_agg(DISTINCT v ORDER BY abs(k) DESC NULLS FIRST, v) OVER w, ',') AS items,
       listagg(DISTINCT v, '|') WITHIN GROUP (ORDER BY abs(k) DESC NULLS FIRST, v) OVER w AS labels
FROM (VALUES (1,'a',1),(2,'b',NULL),(3,'a',-1),(4,'a',2),(5,'b',NULL)) t(i,v,k)
WINDOW w AS (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW)
ORDER BY i;

-- query 4
WITH SESSION distinct_aggregations_strategy = 'SINGLE_STEP'
SELECT count(DISTINCT v ORDER BY k) OVER () AS n,
       array_agg(DISTINCT v ORDER BY k) OVER () AS items
FROM (VALUES (1,1),(1,2)) t(v,k) ORDER BY k;

-- query 5
-- @expect_trino_error=EXPRESSION_NOT_IN_DISTINCT,USER_ERROR
SELECT array_agg(DISTINCT v ORDER BY k) FROM (VALUES (1,1),(1,2)) t(v,k);

-- query 6
-- @expect_trino_error=EXPRESSION_NOT_IN_DISTINCT,USER_ERROR
SELECT listagg(DISTINCT v, ',') WITHIN GROUP (ORDER BY k) FROM (VALUES ('a',1),('a',2)) t(v,k);

-- query 7
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT array_agg(DISTINCT v ORDER BY j) OVER () FROM (VALUES (1,JSON '1')) t(v,j);

-- query 8
SELECT i, array_agg(DISTINCT v ORDER BY k, k) OVER w AS items,
       array_agg(DISTINCT v) OVER w AS by_value,
       listagg(DISTINCT v, '|') WITHIN GROUP (ORDER BY k) OVER w AS labels
FROM (VALUES (1,1,CAST(NULL AS VARCHAR)), (2,2,NULL), (3,2,NULL), (4,1,NULL)) t(i,k,v)
WINDOW w AS (ORDER BY i ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING)
ORDER BY i;

-- query 9
WITH collected AS (
    SELECT i, listagg(DISTINCT v, '|' ON OVERFLOW TRUNCATE '!' WITH COUNT)
                    WITHIN GROUP (ORDER BY k) OVER w AS counted,
           listagg(DISTINCT v, '|' ON OVERFLOW TRUNCATE '!' WITHOUT COUNT)
                    WITHIN GROUP (ORDER BY k) OVER w AS truncated
    FROM (VALUES (1,1,rpad('é',524288,'é')),(2,2,'b'),(3,2,'b'),(4,3,'b')) t(i,k,v)
    WINDOW w AS (ORDER BY i ROWS UNBOUNDED PRECEDING)
)
SELECT i, length(counted) AS characters, substr(counted, -5) AS tail_with_count,
       substr(truncated, -2) AS tail_without_count
FROM collected ORDER BY i;

-- query 10
-- @expect_trino_error=EXCEEDED_FUNCTION_MEMORY_LIMIT,USER_ERROR
SELECT listagg(DISTINCT v) WITHIN GROUP (ORDER BY k) OVER ()
FROM (VALUES (1,rpad('é',524288,'é')), (2,'b')) t(k,v);

-- query 11
-- @expect_trino_error=NESTED_WINDOW,USER_ERROR
SELECT array_agg(DISTINCT v ORDER BY row_number() OVER ()) OVER () FROM (VALUES 1,2) t(v);

-- query 12
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT array_agg(DISTINCT v ORDER BY k) FILTER (WHERE k=1) OVER ()
FROM (VALUES (1,1),(1,2)) t(v,k);
