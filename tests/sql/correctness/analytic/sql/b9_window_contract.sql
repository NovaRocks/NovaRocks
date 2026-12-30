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
SELECT seq,
       array_join(array_agg(v ORDER BY k)
           OVER (ORDER BY seq ROWS UNBOUNDED PRECEDING), ',') AS ordered_values,
       array_join(array_agg(DISTINCT v)
           OVER (ORDER BY seq ROWS UNBOUNDED PRECEDING), ',') AS distinct_values,
       array_join(array_agg(DISTINCT v ORDER BY v)
           OVER (ORDER BY seq ROWS UNBOUNDED PRECEDING), ',') AS distinct_ordered,
       listagg(v, '|') WITHIN GROUP (ORDER BY k)
           OVER (ORDER BY seq ROWS UNBOUNDED PRECEDING) AS ordered_text,
       listagg(DISTINCT v, '|') WITHIN GROUP (ORDER BY v)
           OVER (ORDER BY seq ROWS UNBOUNDED PRECEDING) AS distinct_ordered_text
FROM (VALUES (1, 'b', 2), (2, 'b', 1), (3, 'a', 3)) t(seq, v, k)
ORDER BY seq;

-- query 2
SELECT array_join(array_agg(DISTINCT v ORDER BY k, seq) OVER (
    ORDER BY seq ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), ',') AS items
FROM (VALUES (1, 'b', 2), (2, 'b', 1), (3, 'a', 1)) t(seq, v, k)
ORDER BY seq;

-- query 3
SELECT listagg(DISTINCT v, ',') WITHIN GROUP (ORDER BY k, seq) OVER (
    ORDER BY seq ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS labels
FROM (VALUES (1, 'b', 2), (2, 'b', 1), (3, 'a', 1)) t(seq, v, k)
ORDER BY seq;

-- query 4
SELECT seq,
       count_if(p) OVER (ORDER BY seq ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING) AS n,
       bool_and(p) OVER (ORDER BY seq ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING) AS both_values,
       every(p) OVER (ORDER BY seq ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING) AS every_value,
       var_pop(x) OVER (ORDER BY seq ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING) AS variance,
       stddev_pop(x) OVER (ORDER BY seq ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING) AS deviation
FROM (VALUES (1, true, DOUBLE '4'), (2, NULL, DOUBLE '2'),
             (3, false, DOUBLE '8')) t(seq, p, x)
ORDER BY seq;

-- query 5
SELECT count_if(DISTINCT p) OVER (ORDER BY seq) AS n
FROM (VALUES (1, true), (2, false)) t(seq, p)
ORDER BY seq;

-- query 6
WITH collected AS (
    SELECT seq, array_agg(DISTINCT m) OVER (
        ORDER BY seq ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS representatives
    FROM (VALUES (1, MAP(ARRAY[2, 1], ARRAY[20, 10])),
                 (2, MAP(ARRAY[1, 2], ARRAY[10, 20])),
                 (3, MAP(ARRAY[1, 2], ARRAY[10, 20]))) t(seq, m)
)
SELECT seq, cardinality(representatives) AS count_of_keys,
       map_entries(representatives[1])[1][1] AS first_key
FROM collected
ORDER BY seq;

-- query 7
WITH collected AS (
    SELECT seq, j, array_agg(j) OVER (ORDER BY seq ROWS UNBOUNDED PRECEDING) AS items
    FROM (VALUES (1, JSON '{"a":1,"b":2}'), (2, JSON '{"b":2,"a":1}')) t(seq, j)
)
SELECT seq, j IN (JSON '{"a":1,"b":2}') AS same_value,
       json_format(items[seq]) AS observed_member_order
FROM collected
ORDER BY seq;

-- query 8
WITH collected AS (
    SELECT seq, array_agg(DISTINCT j) OVER (
        ORDER BY seq ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS representatives
    FROM (VALUES (1, JSON '1'), (2, JSON '1.00'), (3, JSON '1.00')) t(seq, j)
)
SELECT seq, cardinality(representatives) AS representatives,
       json_format(representatives[1]) AS first_value
FROM collected
ORDER BY seq;

-- query 9
-- @skip_result_check=true
CREATE TABLE ${case_db}.b9_mixed (
    part_id INTEGER, subpart INTEGER, seq INTEGER, v VARCHAR, sort_key INTEGER, a ARRAY(INTEGER)
) WITH (format_version = 3, partitioning = ARRAY['part_id']);
-- 24,588 rows exceed three 8,192-row output batches. Each frame stays small.
INSERT INTO ${case_db}.b9_mixed
SELECT p, CAST(subpart AS INTEGER), seq, v, k, ARRAY[seq]
FROM (VALUES 1, 2, 3, 4, 5, 6) partitions(p)
CROSS JOIN TABLE(sequence(1, 1366)) groups_per_partition(subpart)
CROSS JOIN (VALUES (1, 'b', 2), (2, 'a', 1), (3, 'c', 3)) payload(seq, v, k);

-- query 10
-- @explain_contains=WINDOW
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
WITH observed AS (
    SELECT part_id, seq, min_by(v, seq) OVER (PARTITION BY part_id, subpart ORDER BY seq) AS lowest,
           lag(a, 1, ARRAY[-seq]) OVER (PARTITION BY part_id, subpart ORDER BY seq) AS prior,
           array_join(array_agg(v ORDER BY sort_key) OVER (PARTITION BY part_id, subpart ORDER BY seq), ',') AS items
    FROM ${case_db}.b9_mixed
)
SELECT count(*) AS num_rows, count(DISTINCT part_id) AS partitions,
       bool_and(lowest = 'b' AND prior[1] = IF(seq = 1, -1, seq - 1)
           AND items = CASE seq WHEN 1 THEN 'b' WHEN 2 THEN 'a,b' ELSE 'a,b,c' END) AS verified
FROM observed;

-- query 11
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT lag(ARRAY[seq], 0, ARRAY[CAST(value AS INTEGER)]) OVER (ORDER BY seq)
FROM (VALUES (1, '1'), (2, 'invalid')) t(seq, value);

-- query 12
SELECT seq,
       row_number() OVER (ORDER BY k) AS sorted_position,
       array_join(array_agg(v ORDER BY k ASC) OVER (), ',') AS ascending_values,
       array_join(array_agg(v ORDER BY k DESC) OVER (), ',') AS descending_values,
       array_join(array_agg(v ORDER BY k NULLS FIRST) OVER (), ',') AS explicit_first
FROM (VALUES (1, CAST(NULL AS INTEGER), 'n'), (2, 1, 'a'), (3, 2, 'b')) t(seq, k, v)
ORDER BY seq;

-- query 13
SELECT seq, sum(seq) OVER (
    ORDER BY seq ROWS BETWEEN
    -9223372036854775808 + 9223372036854775807 + 2 PRECEDING AND CURRENT ROW
) AS running_sum
FROM (VALUES 1, 2, 3) t(seq)
ORDER BY seq;

-- query 14
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT sum(seq) OVER (
    ORDER BY seq ROWS BETWEEN -(-9223372036854775808) PRECEDING AND CURRENT ROW
)
FROM (VALUES 1, 2, 3) t(seq);

-- query 15
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT sum(seq) OVER (
    ORDER BY seq ROWS BETWEEN -9223372036854775808 / -1 PRECEDING AND CURRENT ROW
)
FROM (VALUES 1, 2, 3) t(seq);

-- query 16
-- @skip_result_check=true
-- @result_contains=WINDOW
-- @result_contains=act={rows=24588,
-- @statement_detail=scope=analyzed,node=scan,metric=outputPositions,distinctBe>=2
EXPLAIN ANALYZE
WITH observed AS (
    SELECT part_id, seq, min_by(v, seq) OVER (PARTITION BY part_id, subpart ORDER BY seq) AS lowest,
           lag(a, 1, ARRAY[-seq]) OVER (PARTITION BY part_id, subpart ORDER BY seq) AS prior,
           array_join(array_agg(v ORDER BY sort_key) OVER (PARTITION BY part_id, subpart ORDER BY seq), ',') AS items
    FROM ${case_db}.b9_mixed
)
SELECT count(*) AS num_rows, count(DISTINCT part_id) AS partitions,
       bool_and(lowest = 'b' AND prior[1] = IF(seq = 1, -1, seq - 1)
           AND items = CASE seq WHEN 1 THEN 'b' WHEN 2 THEN 'a,b' ELSE 'a,b,c' END) AS verified
FROM observed;

-- query 17
SELECT bitwise_xor_agg(BIGINT '1' ORDER BY sum(x)) OVER () AS xor_value
FROM (VALUES 1,2) t(x);

-- query 18
SELECT bitwise_xor_agg(BIGINT '1') OVER () AS xor_value
FROM (VALUES 1,2) t(x);

-- query 19
SELECT i, bitwise_xor_agg(DISTINCT x ORDER BY i DESC) OVER
           (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS moving,
       bitwise_xor_agg(x ORDER BY i DESC) OVER
           (ORDER BY i ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS suffix_xor,
       to_hex(checksum(DISTINCT x) OVER
           (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)) AS digest
FROM (VALUES (1,2),(2,3),(3,2),(4,NULL),(5,NULL)) t(i,x)
ORDER BY i;

-- query 20
-- @expect_trino_error=NULL_TREATMENT_NOT_ALLOWED,USER_ERROR
SELECT bitwise_or_agg(x) RESPECT NULLS OVER () FROM (VALUES 1,2) t(x);

-- query 21
-- @expect_trino_error=NULL_TREATMENT_NOT_ALLOWED,USER_ERROR
SELECT bitwise_or_agg(x) IGNORE NULLS OVER () FROM (VALUES 1,2) t(x);

-- query 22
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT bitwise_or_agg(x) FILTER (WHERE x=1) RESPECT NULLS OVER () FROM (VALUES 1,2) t(x);

-- query 23
-- @expect_trino_error=NESTED_WINDOW,USER_ERROR
SELECT bitwise_xor_agg(1 ORDER BY row_number() OVER ()) OVER ();

-- query 24
-- @explain_contains=WINDOW
WITH samples AS (
    SELECT seq AS i, IF(seq = 1, 9007199254740992e0, 9007199254740994e0) AS x
    FROM ${case_db}.b9_mixed WHERE part_id = 1 AND subpart = 1 AND seq <= 2
)
SELECT i,
       regr_slope(x,x ORDER BY i DESC) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS prefix_ordered,
       regr_slope(x,x) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS prefix_plain,
       regr_slope(x,x ORDER BY i DESC) OVER (ORDER BY i ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS suffix_ordered,
       regr_slope(x,x) OVER (ORDER BY i ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS suffix_plain
FROM samples ORDER BY i;

-- query 25
SELECT i, round(kurtosis(x) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)) AS excess
FROM (VALUES (1,-3e76),(2,-3e76),(3,3e76),(4,3e76)) t(i,x) ORDER BY i;

-- query 26
-- @float_epsilon=1e-12
SELECT i, geometric_mean(DISTINCT x ORDER BY x) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS unique_mean,
       geometric_mean(x ORDER BY i DESC) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS all_mean
FROM (VALUES (1,2),(2,2),(3,1)) t(i,x) ORDER BY i;

-- query 27
SELECT geometric_mean(1 ORDER BY sum(x)) OVER () AS mean_value FROM (VALUES 1,2) t(x);

-- query 28
SELECT geometric_mean(1) OVER () AS mean_value FROM (VALUES 1,2) t(x);

-- query 29
-- @expect_trino_error=NULL_TREATMENT_NOT_ALLOWED,USER_ERROR
SELECT geometric_mean(x) RESPECT NULLS OVER () FROM (VALUES 1,2) t(x);

-- query 30
-- @expect_trino_error=NULL_TREATMENT_NOT_ALLOWED,USER_ERROR
SELECT geometric_mean(x) IGNORE NULLS OVER () FROM (VALUES 1,2) t(x);

-- query 31
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT geometric_mean(x) FILTER (WHERE x = 1) OVER () FROM (VALUES 1,2) t(x);

-- query 32
SELECT i, element_at(multimap_agg(DISTINCT 1,x ORDER BY i DESC) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),1) AS by_position,
       element_at(multimap_agg(DISTINCT 1,x ORDER BY x DESC) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),1) AS by_value,
       element_at(histogram(DISTINCT x ORDER BY x) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),2) AS twos,
       element_at(map_union(MAP(ARRAY[i],ARRAY[x]) ORDER BY i DESC) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),1) AS first_value
FROM (VALUES (1,2),(2,2),(3,1)) t(i,x)
ORDER BY i;

-- query 33
SELECT g, element_at(multimap_agg(1,g ORDER BY sum(x)) OVER (),1) AS by_total
FROM (VALUES (1,4),(2,1),(2,1)) t(g,x) GROUP BY g ORDER BY g;

-- query 34
SELECT i, element_at(histogram(DISTINCT x) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW),2) AS twos,
       element_at(histogram(DISTINCT x) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW),3) AS threes,
       element_at(multimap_agg(1,x ORDER BY i DESC) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW),1) AS items
FROM (VALUES (1,2),(2,3),(3,2)) t(i,x)
ORDER BY i;

-- query 35
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT histogram(x) FILTER (WHERE x=1) OVER () FROM (VALUES 1,2) t(x);

-- query 36
-- @expect_trino_error=NULL_TREATMENT_NOT_ALLOWED,USER_ERROR
SELECT multimap_agg(1,x) IGNORE NULLS OVER () FROM (VALUES 1,2) t(x);

-- query 37
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT histogram(x ORDER BY JSON '1') OVER () FROM (VALUES 1,2) t(x);

-- query 38
SELECT seq,
       reduce_agg(seq,0,(s,v)->10*s+v,(a,b)->a+b ORDER BY seq DESC)
           OVER (ORDER BY seq ROWS UNBOUNDED PRECEDING) AS digits,
       reduce_agg(seq,0,(s,v)->10*s+v,(a,b)->a+b)
           OVER (ORDER BY seq ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS suffix,
       reduce_agg(seq,CAST('init' AS VARCHAR),
           (s,v)->IF(v=1,CAST(NULL AS VARCHAR),IF(s IS NULL,'ok',s)),(a,b)->a)
           OVER (ORDER BY seq ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS restored
FROM ${case_db}.b9_mixed WHERE part_id=1 AND subpart=1 ORDER BY seq;

-- query 39
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT reduce_agg(seq,CAST('init' AS VARCHAR),
           (s,v)->IF(v=1,CAST(NULL AS VARCHAR),IF(s IS NULL,'ok','reset')),(a,b)->a)
           OVER (ORDER BY seq ROWS UNBOUNDED PRECEDING)
FROM ${case_db}.b9_mixed WHERE part_id=1 AND subpart=1 AND seq<=2;

-- query 40
SELECT k,x,reduce_agg(x,0,(s,v)->s+v,(a,b)->a+b) OVER(PARTITION BY k) AS total FROM (VALUES (1,2),(1,3),(2,7)) t(k,x) ORDER BY k,x;

-- query 41
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT reduce_agg(x,0,(s,v)->s+v,(a,b)->a+b) FILTER (WHERE x=1) OVER () FROM (VALUES 1,2) t(x);

-- query 42
-- @expect_trino_error=NULL_TREATMENT_NOT_ALLOWED,USER_ERROR
SELECT reduce_agg(x,0,(s,v)->s+v,(a,b)->a+b) IGNORE NULLS OVER () FROM (VALUES 1,2) t(x);

-- query 43
-- @expect_trino_error=NULL_TREATMENT_NOT_ALLOWED,USER_ERROR
SELECT reduce_agg(x,0,(s,v)->s+v,(a,b)->a+b) RESPECT NULLS OVER () FROM (VALUES 1,2) t(x);

-- query 44
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT reduce_agg(x,0,(s,v)->s+v,(a,b)->a+b ORDER BY JSON '1') OVER () FROM (VALUES 1) t(x);

-- query 45
SELECT reduce_agg(1,0,(s,v)->s+v,(a,b)->a+b ORDER BY sum(x)) OVER () AS grouped FROM (VALUES 1,2) t(x);

-- query 46
SELECT i, bitwise_xor_agg(x) OVER w AS bits,
       regr_slope(CAST(x*x AS DOUBLE), CAST(i AS DOUBLE)) OVER w AS slope,
       element_at(multimap_agg(1,x ORDER BY i DESC) OVER w, 1) AS reversed_values,
       reduce_agg(x, BIGINT '0', (s,v) -> s+v*v, (a,b) -> a+b) OVER w AS squares
FROM (VALUES (1,BIGINT '1'), (2,BIGINT '2'), (3,BIGINT '4')) t(i,x)
WINDOW w AS (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW)
ORDER BY i;

-- query 47
SELECT i, first_value(v) IGNORE NULLS OVER w AS first_v,
       last_value(v) IGNORE NULLS OVER w AS last_v,
       nth_value(v,2) IGNORE NULLS OVER w AS second_v, count(*) OVER w AS n
FROM (VALUES (1,1,10),(2,1,NULL),(3,2,30),(4,2,40),(5,3,50)) t(i,k,v)
WINDOW w AS (ORDER BY k GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE GROUP)
ORDER BY i;

-- query 48
SELECT i, count(*) OVER (ORDER BY k GROUPS BETWEEN d PRECEDING AND CURRENT ROW EXCLUDE TIES) AS n,
       sum(k) OVER (ORDER BY k RANGE BETWEEN d PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) AS total
FROM (VALUES (1,1,0),(2,1,1),(3,3,1),(4,4,3),(5,4,0)) t(i,k,d)
ORDER BY i;

-- query 49
SELECT i, array_agg(i ORDER BY i) OVER (ORDER BY k RANGE BETWEEN DOUBLE '0.5' PRECEDING AND TINYINT '1' FOLLOWING) AS members
FROM (VALUES (1,1),(2,2),(3,NULL)) t(i,k)
ORDER BY i;

-- query 50
SELECT d, count(*) OVER (ORDER BY d RANGE BETWEEN INTERVAL '1' MONTH PRECEDING AND CURRENT ROW) AS n
FROM (VALUES DATE '2024-02-28', DATE '2024-02-29', DATE '2024-03-31') t(d)
ORDER BY d;

-- query 51
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT i, count(*) OVER (ORDER BY k RANGE BETWEEN INTERVAL '1' HOUR PRECEDING AND CURRENT ROW) AS n
FROM (VALUES (1, DATE '2024-03-31')) t(i,k);

-- query 52
SELECT i, count(*) OVER (ORDER BY k DESC NULLS FIRST RANGE BETWEEN DECIMAL '1.1' PRECEDING AND DECIMAL '0.9' FOLLOWING EXCLUDE NO OTHERS) AS n
FROM (VALUES (1,DECIMAL '1.00'),(2,DECIMAL '2.10'),(3,DECIMAL '3.00'),(4,NULL),(5,NULL)) t(i,k)
ORDER BY i;

-- query 53
SELECT x, sum(x) OVER (ORDER BY x+1 RANGE 1 PRECEDING) AS increasing_sum,
       sum(x) OVER (ORDER BY 4-x RANGE 1 PRECEDING) AS decreasing_sum
FROM (VALUES 1,2,4) t(x) ORDER BY x;

-- query 54
SELECT nth_value(1,1) OVER (ROWS BETWEEN sum(x) PRECEDING AND CURRENT ROW) AS grouped FROM (VALUES 1,2) t(x);

-- query 55
SELECT nth_value(1,1) OVER (ROWS BETWEEN CURRENT ROW AND sum(x) FOLLOWING) AS grouped FROM (VALUES 1,2) t(x);

-- query 56
SELECT i, nth_value(i,0) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND 2 PRECEDING) AS empty_frame FROM (VALUES 1,2,3) t(i) ORDER BY i;

-- query 57
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT nth_value(1,0) OVER (ROWS CURRENT ROW EXCLUDE CURRENT ROW);

-- query 58
-- @expect_trino_error=INVALID_WINDOW_FRAME,USER_ERROR
SELECT count(*) OVER (ORDER BY k RANGE d PRECEDING) FROM (VALUES (CAST(NULL AS INTEGER), -1)) t(k,d);

-- query 59
-- @expect_trino_error=INVALID_WINDOW_FRAME,USER_ERROR
SELECT count(*) OVER (ORDER BY k RANGE d PRECEDING) FROM (VALUES (CAST(NULL AS INTEGER), CAST(NULL AS INTEGER))) t(k,d);

-- query 60
-- @expect_trino_error=INVALID_WINDOW_FRAME,USER_ERROR
SELECT count(*) OVER (ORDER BY k RANGE nan() PRECEDING) FROM (VALUES DOUBLE '1') t(k);

-- query 61
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT count(*) OVER (ROWS NULL PRECEDING);

-- query 62
-- @expect_trino_error=INVALID_WINDOW_FRAME,USER_ERROR
SELECT count(*) OVER (ROWS 0 FOLLOWING);

-- query 63
-- @expect_trino_error=MISSING_ORDER_BY,USER_ERROR
SELECT count(*) OVER (GROUPS 1 PRECEDING);

-- query 64
-- @expect_trino_error=MISSING_ORDER_BY,USER_ERROR
SELECT count(*) OVER (RANGE 1 PRECEDING);

-- query 65
-- @expect_trino_error=INVALID_ORDER_BY,USER_ERROR
SELECT count(*) OVER (ORDER BY x, y RANGE 1 PRECEDING) FROM (VALUES (1,2)) t(x,y);

-- query 66
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT nth_value(k,1) OVER (ORDER BY CAST(k AS NUMBER) RANGE 1 PRECEDING) FROM (VALUES 1,2) t(k);

-- query 67
SELECT i, count(*) OVER (GROUPS CURRENT ROW EXCLUDE TIES) AS n FROM (VALUES 1,2) t(i) ORDER BY i;

-- query 68
SELECT i, nth_value(i,1) OVER (ORDER BY i ROWS CAST(off AS DECIMAL(18,0)) PRECEDING) AS p18,
       nth_value(i,1) OVER (ORDER BY i ROWS CAST(off AS DECIMAL(19,0)) PRECEDING) AS p19,
       nth_value(i,1) OVER (ORDER BY i ROWS CAST(off AS DECIMAL(20,0)) PRECEDING) AS p20,
       nth_value(i,1) OVER (ORDER BY i ROWS CAST(off AS DECIMAL(38,0)) PRECEDING) AS p38
FROM (VALUES (1,0),(2,0),(3,1)) t(i,off) ORDER BY i;

-- query 69
SELECT i, nth_value(i,1) OVER (ORDER BY i GROUPS CAST(off AS DECIMAL(18,0)) PRECEDING) AS p18,
       nth_value(i,1) OVER (ORDER BY i GROUPS CAST(off AS DECIMAL(19,0)) PRECEDING) AS p19,
       nth_value(i,1) OVER (ORDER BY i GROUPS CAST(off AS DECIMAL(20,0)) PRECEDING) AS p20,
       nth_value(i,1) OVER (ORDER BY i GROUPS CAST(off AS DECIMAL(38,0)) PRECEDING) AS p38
FROM (VALUES (1,0),(2,0),(3,1)) t(i,off) ORDER BY i;

-- query 70
-- @expect_trino_error=INVALID_WINDOW_FRAME,USER_ERROR
SELECT nth_value(i,1) OVER (ORDER BY i ROWS CAST(off AS DECIMAL(38,0)) PRECEDING) FROM (VALUES (1,0),(2,NULL),(3,1)) t(i,off);

-- query 71
-- @expect_trino_error=INVALID_WINDOW_FRAME,USER_ERROR
SELECT nth_value(i,1) OVER (ORDER BY i ROWS CAST(off AS DECIMAL(38,0)) PRECEDING) FROM (VALUES (1,0),(2,-1),(3,1)) t(i,off);

-- query 72
-- @expect_trino_error=INVALID_WINDOW_FRAME,USER_ERROR
SELECT nth_value(i,1) OVER (ORDER BY i GROUPS CAST(off AS DECIMAL(38,0)) PRECEDING) FROM (VALUES (1,0),(2,NULL),(3,1)) t(i,off);

-- query 73
-- @expect_trino_error=INVALID_WINDOW_FRAME,USER_ERROR
SELECT nth_value(i,1) OVER (ORDER BY i GROUPS CAST(off AS DECIMAL(38,0)) PRECEDING) FROM (VALUES (1,0),(2,-1),(3,1)) t(i,off);

-- query 74
SELECT i,count(*) OVER w AS range_n, count(*) OVER (ORDER BY k ASC NULLS FIRST GROUPS CURRENT ROW EXCLUDE TIES) AS ties_n
FROM (VALUES (1,NULL),(2,DOUBLE '-0.0'),(3,DOUBLE '0.0'),(4,nan()),(5,-infinity()),(6,infinity()),(7,DOUBLE '3')) t(i,k)
WINDOW w AS (ORDER BY k ASC NULLS FIRST RANGE BETWEEN DOUBLE '1' PRECEDING AND DOUBLE '1' FOLLOWING) ORDER BY i;

-- query 75
SELECT i,count(*) OVER w AS range_n, count(*) OVER (ORDER BY k ASC NULLS FIRST GROUPS CURRENT ROW EXCLUDE TIES) AS ties_n
FROM (VALUES (1,NULL),(2,DOUBLE '-0.0'),(3,DOUBLE '0.0'),(4,nan()),(5,-infinity()),(6,infinity()),(7,DOUBLE '3')) t(i,k)
WINDOW w AS (ORDER BY k ASC NULLS FIRST RANGE BETWEEN infinity() PRECEDING AND infinity() FOLLOWING) ORDER BY i;

-- query 76
SELECT i,count(*) OVER w AS range_n, count(*) OVER (ORDER BY k ASC NULLS LAST GROUPS CURRENT ROW EXCLUDE TIES) AS ties_n
FROM (VALUES (1,NULL),(2,DOUBLE '-0.0'),(3,DOUBLE '0.0'),(4,nan()),(5,-infinity()),(6,infinity()),(7,DOUBLE '3')) t(i,k)
WINDOW w AS (ORDER BY k ASC NULLS LAST RANGE BETWEEN DOUBLE '1' PRECEDING AND DOUBLE '1' FOLLOWING) ORDER BY i;

-- query 77
SELECT i,count(*) OVER w AS range_n, count(*) OVER (ORDER BY k ASC NULLS LAST GROUPS CURRENT ROW EXCLUDE TIES) AS ties_n
FROM (VALUES (1,NULL),(2,DOUBLE '-0.0'),(3,DOUBLE '0.0'),(4,nan()),(5,-infinity()),(6,infinity()),(7,DOUBLE '3')) t(i,k)
WINDOW w AS (ORDER BY k ASC NULLS LAST RANGE BETWEEN infinity() PRECEDING AND infinity() FOLLOWING) ORDER BY i;

-- query 78
SELECT i,count(*) OVER w AS range_n, count(*) OVER (ORDER BY k DESC NULLS FIRST GROUPS CURRENT ROW EXCLUDE TIES) AS ties_n
FROM (VALUES (1,NULL),(2,DOUBLE '-0.0'),(3,DOUBLE '0.0'),(4,nan()),(5,-infinity()),(6,infinity()),(7,DOUBLE '3')) t(i,k)
WINDOW w AS (ORDER BY k DESC NULLS FIRST RANGE BETWEEN DOUBLE '1' PRECEDING AND DOUBLE '1' FOLLOWING) ORDER BY i;

-- query 79
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT i,count(*) OVER w AS range_n, count(*) OVER (ORDER BY k DESC NULLS FIRST GROUPS CURRENT ROW EXCLUDE TIES) AS ties_n
FROM (VALUES (1,NULL),(2,DOUBLE '-0.0'),(3,DOUBLE '0.0'),(4,nan()),(5,-infinity()),(6,infinity()),(7,DOUBLE '3')) t(i,k)
WINDOW w AS (ORDER BY k DESC NULLS FIRST RANGE BETWEEN infinity() PRECEDING AND infinity() FOLLOWING) ORDER BY i;

-- query 80
SELECT i,count(*) OVER w AS range_n, count(*) OVER (ORDER BY k DESC NULLS LAST GROUPS CURRENT ROW EXCLUDE TIES) AS ties_n
FROM (VALUES (1,NULL),(2,DOUBLE '-0.0'),(3,DOUBLE '0.0'),(4,nan()),(5,-infinity()),(6,infinity()),(7,DOUBLE '3')) t(i,k)
WINDOW w AS (ORDER BY k DESC NULLS LAST RANGE BETWEEN DOUBLE '1' PRECEDING AND DOUBLE '1' FOLLOWING) ORDER BY i;

-- query 81
SELECT i,count(*) OVER w AS range_n, count(*) OVER (ORDER BY k DESC NULLS LAST GROUPS CURRENT ROW EXCLUDE TIES) AS ties_n
FROM (VALUES (1,NULL),(2,DOUBLE '-0.0'),(3,DOUBLE '0.0'),(4,nan()),(5,-infinity()),(6,infinity()),(7,DOUBLE '3')) t(i,k)
WINDOW w AS (ORDER BY k DESC NULLS LAST RANGE BETWEEN infinity() PRECEDING AND infinity() FOLLOWING) ORDER BY i;

-- query 82
-- @explain_contains=WINDOW
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
-- Every peer run spans the six physical source partitions.
WITH observed AS (
    SELECT subpart, seq,
           count(*) OVER (PARTITION BY subpart ORDER BY seq
               GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE TIES) AS retained,
           count(*) OVER (PARTITION BY subpart ORDER BY seq
               RANGE BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE GROUP) AS prior_rows
    FROM ${case_db}.b9_mixed
)
SELECT count(*) AS num_rows, bool_and(retained = IF(seq = 1,1,7) AND prior_rows = IF(seq = 1,0,6)) AS verified
FROM observed;

-- query 83
SELECT i, sum(i) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
                       EXCLUDE CURRENT ROW) AS others_sum
FROM (VALUES 1,2,4,8,16,32) t(i) ORDER BY i;

-- query 84
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT i FROM (VALUES (1,MAP(ARRAY[1,2],ARRAY[3,4]))) t(i,m) ORDER BY m;

-- query 85
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT rank() OVER (ORDER BY m) FROM (VALUES (1,MAP(ARRAY[1,2],ARRAY[3,4]))) t(i,m);

-- query 86
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT count(*) OVER (PARTITION BY m) FROM (VALUES (1,MAP(ARRAY[1,2],ARRAY[3,4]))) t(i,m);

-- query 87
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT i FROM (VALUES (1,MAP(ARRAY[1,2],ARRAY[3,4]))) t(i,m) ORDER BY ARRAY[m];

-- query 88
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT array_agg(i ORDER BY m) FROM (VALUES (1,MAP(ARRAY[1,2],ARRAY[3,4]))) t(i,m);

-- query 89
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT array_agg(i ORDER BY m) OVER () FROM (VALUES (1,MAP(ARRAY[1,2],ARRAY[3,4]))) t(i,m);

-- query 90
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT listagg('a', ',') WITHIN GROUP (ORDER BY m) FROM (VALUES (1,MAP(ARRAY[1,2],ARRAY[3,4]))) t(i,m);

-- query 91
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT listagg('a', ',') WITHIN GROUP (ORDER BY m) OVER () FROM (VALUES (1,MAP(ARRAY[1,2],ARRAY[3,4]))) t(i,m);

-- query 92
-- The 2731st peer group occupies rows 8191..8193 in the global order.
-- Add a unique suffix only to LAG, so the peer rank stays equal across pages.
WITH observed AS (
    SELECT part_id, subpart, seq,
           rank() OVER (ORDER BY part_id, subpart) AS peer_rank,
           lag(seq) OVER (ORDER BY part_id, subpart, seq) AS prior_seq
    FROM ${case_db}.b9_mixed
)
SELECT subpart, seq, peer_rank, prior_seq
FROM observed
WHERE part_id = 2 AND subpart IN (1365, 1366)
ORDER BY subpart, seq;

-- query 93
-- @explain_contains=WINDOW
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
WITH counted AS (
    SELECT reduce_agg(CAST(seq AS BIGINT),BIGINT '0',(s,x)->s+x,(a,b)->a+b)
           OVER (ORDER BY part_id,subpart,seq ROWS UNBOUNDED PRECEDING) AS running
    FROM ${case_db}.b9_mixed
)
SELECT count(*) AS num_rows, min(running) AS first_sum, max(running) AS last_sum FROM counted;

-- query 94
-- @explain_contains=WINDOW
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
WITH v AS (
    SELECT part_id,subpart,seq,
           count(*) OVER (PARTITION BY part_id) AS by_part,
           sum(seq+1) OVER (PARTITION BY subpart) AS by_subpart
    FROM ${case_db}.b9_mixed
)
SELECT count(*) AS num_rows, bool_and(by_part=4098 AND by_subpart=54) AS verified FROM v;

-- query 95
WITH positions AS (
    SELECT id, row_number() OVER (ORDER BY k) AS rn,
           row_number() OVER (ORDER BY id DESC) AS backwards,
           lag(id) OVER (ORDER BY k) AS prior
    FROM (VALUES (1,2),(2,2),(3,1),(4,NULL),(5,1)) t(id,k)
), verified AS (
    SELECT *, lag(id) OVER (ORDER BY rn) AS previous_id FROM positions
)
SELECT count(*) AS num_rows,
       bool_and((prior IS NOT DISTINCT FROM previous_id) AND
                (prior IS NULL)=(rn=1) AND backwards=6-id AND (id<>4 OR rn=5)) AS valid_order
FROM verified;

-- query 96
SELECT i, reduce_agg(i,0,(s,x)->10*s+x,(a,b)->a) OVER w AS forward_digits,
       reduce_agg(i,0,(s,x)->s+x,(a,b)->a+b) OVER w AS running_sum
FROM (VALUES 1,2,3) t(i)
WINDOW w AS (ORDER BY i ROWS UNBOUNDED PRECEDING)
ORDER BY i;

-- query 97
SELECT i,
       sum(x) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE GROUP) AS without_group,
       sum(x) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE TIES) AS without_ties
FROM (VALUES (1,1,BIGINT '2'),(2,1,BIGINT '4'),(3,2,BIGINT '8')) t(i,k,x)
ORDER BY i;

-- query 98
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT sum(x) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW)
FROM (VALUES (1,BIGINT '9223372036854775807'),(2,BIGINT '1'),(3,BIGINT '-1')) t(i,x);

-- query 99
-- The intervening window must see both rows, including the discarded number.
SELECT k, rn, partition_size FROM (
    SELECT k, rn, count(*) OVER (PARTITION BY k) AS partition_size
    FROM (SELECT k, row_number() OVER (PARTITION BY k) AS rn
          FROM (VALUES 1,1,2,2) t(k)) numbered
) counted WHERE rn=1 ORDER BY k;

-- query 100
WITH SESSION task_concurrency=4
SELECT k, n FROM (
    SELECT k, rn AS n FROM (
        SELECT k, row_number() OVER (PARTITION BY k) AS rn
        FROM (VALUES 1,2,1,2,1,3) t(k)
    ) numbered
) projected WHERE n IN (1,3) ORDER BY k,n;

-- query 101
WITH SESSION task_concurrency=4
SELECT a,b,c,
       lag(v) OVER (PARTITION BY a,b ORDER BY c) AS prev_asc,
       lag(v) OVER (PARTITION BY a,b ORDER BY c DESC) AS prev_desc
FROM (SELECT * FROM (VALUES (1,1,1,10),(1,1,2,20),(1,2,1,40),(1,2,2,80)) t(a,b,c,v)
      ORDER BY b DESC,a,c LIMIT 100) s
ORDER BY a,b,c;

-- query 102
SELECT i, rank() OVER (PARTITION BY k ORDER BY d) AS r,
       row_number() OVER (PARTITION BY k ORDER BY d,i) AS n
FROM (VALUES (1,1,10),(1,1,20),(1,2,30)) t(k,d,i) ORDER BY i;

-- query 103
WITH SESSION task_concurrency=1
SELECT a, count(*) AS n, min(rn) AS first_number, max(rn) AS last_number,
       bool_and(r=a) AS correct_rank
FROM (
    SELECT a,b,rn,rank() OVER (PARTITION BY b ORDER BY a) AS r
    FROM (
        SELECT a,b,row_number() OVER (PARTITION BY a) AS rn
        FROM (SELECT a,b FROM (VALUES (3,1),(2,2),(1,1),(3,2),(2,1),(1,2)) t(a,b)
              ORDER BY b NULLS FIRST,a LIMIT 100) s
    ) numbered
) ranked GROUP BY a ORDER BY a;

-- query 104
WITH SESSION task_concurrency=4
SELECT a, count(*) AS n, min(rn) AS first_number, max(rn) AS last_number,
       bool_and(r=a) AS correct_rank
FROM (
    SELECT a,b,rn,rank() OVER (PARTITION BY b ORDER BY a) AS r
    FROM (
        SELECT a,b,row_number() OVER (PARTITION BY a) AS rn
        FROM (SELECT a,b FROM (VALUES (3,1),(2,2),(1,1),(3,2),(2,1),(1,2)) t(a,b)
              ORDER BY b NULLS FIRST,a LIMIT 100) s
    ) numbered
) ranked GROUP BY a ORDER BY a;

-- query 105
WITH samples(i,y,x) AS (
  VALUES (1,1e0,2e0),(2,1e0,3e0),(3,1e0,2e0),(4,3e0,4e0),
         (5,NULL,4e0),(6,3e0,NULL),(7,NULL,NULL))
SELECT i, var_pop(DISTINCT y) OVER w AS vy,
       round(covar_pop(DISTINCT y,x) OVER w,6) AS cp,
       covar_samp(DISTINCT y,x) OVER w AS cs,
       round(corr(DISTINCT y,x) OVER w,6) AS r
FROM samples WINDOW w AS (ORDER BY i ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
ORDER BY i;

-- query 106
SELECT i, round(corr(DISTINCT y,x) OVER w,6) AS r,
       is_nan(covar_pop(DISTINCT y,x) OVER w) AS cp_nan,
       is_nan(var_samp(DISTINCT y) OVER w) AS vs_nan
FROM (VALUES (1,DOUBLE 'NaN',1e0),(2,DOUBLE 'NaN',1e0),
             (3,DOUBLE 'Infinity',2e0),(4,2e0,3e0),(5,4e0,5e0)) t(i,y,x)
WINDOW w AS (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
ORDER BY i;

-- query 107
SELECT i, variance(DISTINCT v) OVER w AS s,
       stddev_samp(DISTINCT v) OVER w AS d,
       stddev_pop(DISTINCT v) OVER w AS p,
       stddev(DISTINCT v) OVER w AS alias_d
FROM (VALUES (1,10),(2,10),(3,12)) t(i,v)
WINDOW w AS (ORDER BY v GROUPS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE GROUP)
ORDER BY i;

-- query 108
SELECT i, var_samp(DISTINCT x ORDER BY i) OVER () AS sample_v,
       var_pop(DISTINCT x) OVER (ORDER BY i) AS population_v
FROM (VALUES (1,7),(2,7)) t(i,x) ORDER BY i;

-- query 109
SELECT i, array_join(array_agg(DISTINCT v ORDER BY k) OVER w, ',', '_') AS items,
       listagg(DISTINCT v, '|') WITHIN GROUP (ORDER BY k) OVER w AS labels,
       array_join(array_agg(DISTINCT v ORDER BY v) OVER w, ',', '_') AS by_value,
       count(DISTINCT v ORDER BY k) OVER w AS n
FROM (VALUES (1,'b',2),(2,'b',1),(3,'a',3),(4,'b',1),(5,NULL,0)) t(i,v,k)
WINDOW w AS (ORDER BY i ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
ORDER BY i;

-- query 110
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

-- query 111
SELECT i, array_join(array_agg(DISTINCT v ORDER BY abs(k) DESC NULLS FIRST, v) OVER w, ',') AS items,
       listagg(DISTINCT v, '|') WITHIN GROUP (ORDER BY abs(k) DESC NULLS FIRST, v) OVER w AS labels
FROM (VALUES (1,'a',1),(2,'b',NULL),(3,'a',-1),(4,'a',2),(5,'b',NULL)) t(i,v,k)
WINDOW w AS (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW)
ORDER BY i;

-- query 112
WITH SESSION distinct_aggregations_strategy = 'SINGLE_STEP'
SELECT count(DISTINCT v ORDER BY k) OVER () AS n,
       array_agg(DISTINCT v ORDER BY k) OVER () AS items
FROM (VALUES (1,1),(1,2)) t(v,k) ORDER BY k;

-- query 113
-- @expect_trino_error=EXPRESSION_NOT_IN_DISTINCT,USER_ERROR
SELECT array_agg(DISTINCT v ORDER BY k) FROM (VALUES (1,1),(1,2)) t(v,k);

-- query 114
-- @expect_trino_error=EXPRESSION_NOT_IN_DISTINCT,USER_ERROR
SELECT listagg(DISTINCT v, ',') WITHIN GROUP (ORDER BY k) FROM (VALUES ('a',1),('a',2)) t(v,k);

-- query 115
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT array_agg(DISTINCT v ORDER BY j) OVER () FROM (VALUES (1,JSON '1')) t(v,j);

-- query 116
SELECT subpart, seq, part_id, items, labels
FROM (
    SELECT subpart, seq, part_id,
           array_join(array_agg(DISTINCT v ORDER BY part_id % 2, sort_key) OVER w, ',') AS items,
           listagg(DISTINCT v, '|') WITHIN GROUP (ORDER BY part_id % 2, sort_key) OVER w AS labels
    FROM ${case_db}.b9_mixed
    WINDOW w AS (PARTITION BY subpart ORDER BY seq, part_id ROWS BETWEEN 4 PRECEDING AND CURRENT ROW)
) q
WHERE subpart IN (1,1366) AND part_id IN (1,6)
ORDER BY subpart, seq, part_id;

-- query 117
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
WITH observed AS (
    SELECT part_id, seq,
           array_join(array_agg(DISTINCT v ORDER BY part_id % 2, sort_key) OVER w, ',') AS items,
           listagg(DISTINCT v, '|') WITHIN GROUP (ORDER BY part_id % 2, sort_key) OVER w AS labels
    FROM ${case_db}.b9_mixed
    WINDOW w AS (PARTITION BY subpart ORDER BY seq, part_id ROWS BETWEEN 4 PRECEDING AND CURRENT ROW)
)
SELECT count(*) AS num_rows,
       count_if(items IS DISTINCT FROM expected OR labels IS DISTINCT FROM replace(expected, ',', '|')) AS violations
FROM (
    SELECT items, labels, CASE seq
        WHEN 1 THEN IF(part_id = 1, 'b', 'b,b')
        WHEN 2 THEN CASE part_id WHEN 1 THEN 'b,a,b' WHEN 2 THEN 'a,b,a,b'
            WHEN 3 THEN 'a,b,a,b' WHEN 4 THEN 'a,b,a' ELSE 'a,a' END
        ELSE CASE part_id WHEN 1 THEN 'a,a,c' WHEN 2 THEN 'a,c,a,c'
            WHEN 3 THEN 'a,c,a,c' WHEN 4 THEN 'a,c,c' ELSE 'c,c' END
    END AS expected
    FROM observed
) checked;

-- query 118
SELECT i, array_agg(DISTINCT v ORDER BY k, k) OVER w AS items,
       array_agg(DISTINCT v) OVER w AS by_value,
       listagg(DISTINCT v, '|') WITHIN GROUP (ORDER BY k) OVER w AS labels
FROM (VALUES (1,1,CAST(NULL AS VARCHAR)), (2,2,NULL), (3,2,NULL), (4,1,NULL)) t(i,k,v)
WINDOW w AS (ORDER BY i ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING)
ORDER BY i;

-- query 119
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

-- query 120
-- @expect_trino_error=EXCEEDED_FUNCTION_MEMORY_LIMIT,USER_ERROR
SELECT listagg(DISTINCT v) WITHIN GROUP (ORDER BY k) OVER ()
FROM (VALUES (1,rpad('é',524288,'é')), (2,'b')) t(k,v);

-- query 121
-- @expect_trino_error=NESTED_WINDOW,USER_ERROR
SELECT array_agg(DISTINCT v ORDER BY row_number() OVER ()) OVER () FROM (VALUES 1,2) t(v);

-- query 122
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT array_agg(DISTINCT v ORDER BY k) FILTER (WHERE k=1) OVER ()
FROM (VALUES (1,1),(1,2)) t(v,k);

-- query 123
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.b9_mixed;
