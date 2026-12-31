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
-- @skip_result_check=true
-- Each partition has one selected and one rejected row for the same group.
CREATE TABLE ${case_db}.filter_two_phase (
    part_id INTEGER, g INTEGER, x INTEGER, keep_row BOOLEAN
) WITH (format_version = 3, partitioning = ARRAY['part_id']);
INSERT INTO ${case_db}.filter_two_phase VALUES
    ROW(1, 7, 1, true), ROW(1, 7, 101, false),
    ROW(2, 7, 2, true), ROW(2, 7, 102, false),
    ROW(3, 7, 3, true), ROW(3, 7, 103, false),
    ROW(4, 7, 4, true), ROW(4, 7, 104, false),
    ROW(5, 7, 5, true), ROW(5, 7, 105, false),
    ROW(6, 7, 6, true), ROW(6, 7, 106, false);
-- The same rows with ten NULL rows added to each partition. Several aggregate
-- states are wider than twelve input rows, so the optimizer splits those
-- aggregations only when each partition has more rows to reduce.
CREATE TABLE ${case_db}.filter_two_phase_padded (
    part_id INTEGER, g INTEGER, x INTEGER, keep_row BOOLEAN
) WITH (format_version = 3, partitioning = ARRAY['part_id']);
INSERT INTO ${case_db}.filter_two_phase_padded
SELECT part_id, g, x, keep_row FROM ${case_db}.filter_two_phase
UNION ALL
SELECT CAST(p AS INTEGER), 7, CAST(NULL AS INTEGER), CAST(NULL AS BOOLEAN)
FROM UNNEST(sequence(1, 6)) AS parts(p) CROSS JOIN UNNEST(sequence(1, 10)) AS copies(i);

-- query 2
-- @order_sensitive=false
SELECT "partition", record_count
FROM ${case_db}."filter_two_phase$files"
WHERE content = 0;

-- query 3
-- @result_contains=HASH AGGREGATE (LOCAL,
-- @result_contains=HASH AGGREGATE (GLOBAL,
-- @result_contains=HASH EXCHANGE
-- @result_contains=SCAN ${case_db}.filter_two_phase
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT g, count(*) AS n, sum(x) FILTER (WHERE keep_row) AS kept,
       sum(x) FILTER (WHERE NOT keep_row) AS discarded
FROM ${case_db}.filter_two_phase GROUP BY g;

-- query 4
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT g, count(*) AS n, sum(x) FILTER (WHERE keep_row) AS kept,
       sum(x) FILTER (WHERE NOT keep_row) AS discarded
FROM ${case_db}.filter_two_phase GROUP BY g;

-- query 5
-- @explain_contains=HASH AGGREGATE (SINGLE,
-- @explain_not_contains=HASH AGGREGATE (LOCAL,
WITH SESSION novarocks_disable_optimizer_rules = 'SplitAggregateRule'
SELECT g, count(*) AS n, sum(x) FILTER (WHERE keep_row) AS kept,
       sum(x) FILTER (WHERE NOT keep_row) AS discarded
FROM ${case_db}.filter_two_phase GROUP BY g;

-- query 6
-- @explain_contains=HASH AGGREGATE (SINGLE,
-- @explain_contains=GATHER
-- @explain_not_contains=HASH AGGREGATE (DISTINCT_GLOBAL,
-- @explain_not_contains=HASH AGGREGATE (INTERMEDIATE,
-- @explain_not_contains=HASH AGGREGATE (MIXED,
SELECT g, count(DISTINCT x) FILTER (WHERE keep_row) AS dc, sum(x) AS total
FROM ${case_db}.filter_two_phase GROUP BY g;

-- query 7
-- @result_contains=HASH AGGREGATE (LOCAL,
-- @result_contains=HASH AGGREGATE (GLOBAL,
-- @result_contains=HASH EXCHANGE
-- @result_contains=SCAN ${case_db}.filter_two_phase_padded
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT g, approx_distinct(x) FILTER (WHERE keep_row) AS kept,
       approx_distinct(x, 2.3E-2) FILTER (WHERE keep_row) AS explicit_kept,
       approx_distinct(x % 2 = 0) FILTER (WHERE keep_row) AS kept_boolean,
       approx_distinct(x) FILTER (WHERE false) AS empty_count
FROM ${case_db}.filter_two_phase_padded GROUP BY g;

-- query 8
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT g, approx_distinct(x) FILTER (WHERE keep_row) AS kept,
       approx_distinct(x, 2.3E-2) FILTER (WHERE keep_row) AS explicit_kept,
       approx_distinct(x % 2 = 0) FILTER (WHERE keep_row) AS kept_boolean,
       approx_distinct(x) FILTER (WHERE false) AS empty_count
FROM ${case_db}.filter_two_phase_padded GROUP BY g;

-- query 9
-- @explain_contains=HASH AGGREGATE (SINGLE,
-- @explain_not_contains=HASH AGGREGATE (LOCAL,
WITH SESSION novarocks_disable_optimizer_rules = 'SplitAggregateRule', task_concurrency = 1
SELECT g, approx_distinct(x) FILTER (WHERE keep_row) AS kept,
       approx_distinct(x, 2.3E-2) FILTER (WHERE keep_row) AS explicit_kept,
       approx_distinct(x % 2 = 0) FILTER (WHERE keep_row) AS kept_boolean,
       approx_distinct(x) FILTER (WHERE false) AS empty_count
FROM ${case_db}.filter_two_phase_padded GROUP BY g;

-- query 10
SELECT g, count(DISTINCT x) FILTER (WHERE keep_row) AS kept,
       count(DISTINCT (x % 2 = 0)) FILTER (WHERE keep_row) AS kept_boolean,
       count(DISTINCT x) FILTER (WHERE false) AS empty_count
FROM ${case_db}.filter_two_phase GROUP BY g;

-- query 11
-- @explain_contains=HASH AGGREGATE (SINGLE,
-- @explain_not_contains=HASH AGGREGATE (LOCAL,
SELECT g, approx_distinct(x, IF(keep_row, DOUBLE '0.023', DOUBLE '-1'))
           FILTER (WHERE keep_row) AS dynamic_kept
FROM ${case_db}.filter_two_phase GROUP BY g;

-- query 12
-- @skip_result_check=true
-- @result_contains=HASH AGGREGATE (LOCAL)
-- @result_contains=HASH AGGREGATE (GLOBAL)
-- @result_contains=act={rows=
-- @statement_detail=scope=analyzed,node=scan,metric=outputPositions,distinctBe>=2
EXPLAIN ANALYZE
SELECT g, approx_distinct(x) FILTER (WHERE keep_row) AS kept,
       approx_distinct(x, 2.3E-2) FILTER (WHERE keep_row) AS explicit_kept,
       approx_distinct(x % 2 = 0) FILTER (WHERE keep_row) AS kept_boolean,
       approx_distinct(x) FILTER (WHERE false) AS empty_count
FROM ${case_db}.filter_two_phase_padded GROUP BY g;

-- query 13
-- @skip_result_check=true
-- @result_contains=HASH AGGREGATE (SINGLE)
-- @result_not_contains=HASH AGGREGATE (LOCAL)
-- @result_contains=act={rows=
EXPLAIN ANALYZE
SELECT g, approx_distinct(x, IF(keep_row, DOUBLE '0.023', DOUBLE '-1'))
           FILTER (WHERE keep_row) AS dynamic_kept
FROM ${case_db}.filter_two_phase GROUP BY g;

-- query 14
-- @explain_contains=HASH AGGREGATE (LOCAL,
-- @explain_contains=HASH AGGREGATE (GLOBAL,
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT g, bitwise_and_agg(x) FILTER (WHERE keep_row) AS band,
       bitwise_or_agg(x ORDER BY part_id DESC) AS bor,
       bitwise_xor_agg(x) FILTER (WHERE NOT keep_row) AS bxor,
       to_hex(checksum(IF(keep_row, x))) AS digest,
       to_hex(checksum(x) FILTER (WHERE false)) AS empty_hash
FROM ${case_db}.filter_two_phase GROUP BY g;

-- query 15
-- @explain_contains=HASH AGGREGATE (SINGLE,
-- @explain_not_contains=HASH AGGREGATE (LOCAL,
WITH SESSION novarocks_disable_optimizer_rules = 'SplitAggregateRule', task_concurrency = 1
SELECT g, bitwise_and_agg(x) FILTER (WHERE keep_row) AS band,
       bitwise_or_agg(x ORDER BY part_id DESC) AS bor,
       bitwise_xor_agg(x) FILTER (WHERE NOT keep_row) AS bxor,
       to_hex(checksum(IF(keep_row, x))) AS digest,
       to_hex(checksum(x) FILTER (WHERE false)) AS empty_hash
FROM ${case_db}.filter_two_phase GROUP BY g;

-- query 16
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT g, count(DISTINCT x % 2) AS kinds,
       to_hex(checksum(IF(keep_row, x % 3))) AS digest
FROM ${case_db}.filter_two_phase GROUP BY g;

-- query 17
-- @float_epsilon=1e-12
-- @explain_contains=HASH AGGREGATE (LOCAL,
-- @explain_contains=HASH EXCHANGE
-- @explain_contains=HASH AGGREGATE (GLOBAL,
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT g, geometric_mean(x ORDER BY part_id DESC) FILTER (WHERE keep_row) AS gm,
       skewness(x) FILTER (WHERE NOT keep_row) AS skew,
       kurtosis(x) FILTER (WHERE keep_row) AS excess,
       regr_slope(2e0 * x + 3, CAST(x AS DOUBLE)) FILTER (WHERE keep_row) AS slope,
       regr_intercept(2e0 * x + 3, CAST(x AS DOUBLE)) FILTER (WHERE NOT keep_row) AS intercept,
       geometric_mean(x) FILTER (WHERE part_id = 1 AND keep_row) AS sparse_mean,
       regr_slope(x, x) FILTER (WHERE false) AS empty_slope
FROM ${case_db}.filter_two_phase_padded GROUP BY g;

-- query 18
-- @float_epsilon=1e-12
-- @explain_contains=HASH AGGREGATE (SINGLE,
-- @explain_not_contains=HASH AGGREGATE (LOCAL,
WITH SESSION novarocks_disable_optimizer_rules = 'SplitAggregateRule', task_concurrency = 1
SELECT g, geometric_mean(x ORDER BY part_id DESC) FILTER (WHERE keep_row) AS gm,
       skewness(x) FILTER (WHERE NOT keep_row) AS skew,
       kurtosis(x) FILTER (WHERE keep_row) AS excess,
       regr_slope(2e0 * x + 3, CAST(x AS DOUBLE)) FILTER (WHERE keep_row) AS slope,
       regr_intercept(2e0 * x + 3, CAST(x AS DOUBLE)) FILTER (WHERE NOT keep_row) AS intercept,
       geometric_mean(x) FILTER (WHERE part_id = 1 AND keep_row) AS sparse_mean,
       regr_slope(x, x) FILTER (WHERE false) AS empty_slope
FROM ${case_db}.filter_two_phase_padded GROUP BY g;

-- query 19
-- @float_epsilon=1e-12
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
-- Each y occurs at x = y and x = y + 100. Reducing to one x per y changes the slope.
SELECT g, count(DISTINCT part_id) AS kinds,
       regr_slope(CAST(part_id AS DOUBLE), CAST(x AS DOUBLE)) AS slope
FROM ${case_db}.filter_two_phase GROUP BY g;

-- query 20
-- @explain_contains=HASH AGGREGATE (LOCAL,
-- @explain_contains=HASH AGGREGATE (GLOBAL,
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
-- The padding rows have k = 0 and a NULL v, so all 72 rows share one key.
SELECT g, histogram(k ORDER BY x)[0e0] AS n, cardinality(multimap_agg(k,v)) AS key_count,
       cardinality(multimap_agg(k,v)[0e0]) AS contributions,
       cardinality(map_union(MAP(ARRAY[k],ARRAY[v]) ORDER BY x)) AS union_keys,
       histogram(x) FILTER (WHERE keep_row) IS NOT NULL AS has_selected
FROM (SELECT g,x,keep_row, IF(keep_row,DOUBLE '-0.0',0e0) AS k, IF(keep_row,x) AS v
      FROM ${case_db}.filter_two_phase_padded) t GROUP BY g;

-- query 21
-- @explain_contains=HASH AGGREGATE (SINGLE,
-- @explain_not_contains=HASH AGGREGATE (LOCAL,
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT g, count(DISTINCT part_id) AS kinds,
       multimap_agg(g, part_id ORDER BY x DESC)[7] AS items
FROM ${case_db}.filter_two_phase GROUP BY g;

-- query 22
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT g, count(DISTINCT part_id) AS kinds,
       array_sort(multimap_agg(g, part_id)[7]) AS items
FROM ${case_db}.filter_two_phase GROUP BY g;

-- query 23
-- @explain_contains=HASH AGGREGATE (LOCAL,
-- @explain_contains=HASH AGGREGATE (GLOBAL,
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT g, element_at(histogram(n), CAST(7 AS NUMBER)) AS num_count,
       element_at(histogram(ARRAY[n]), ARRAY[CAST(7 AS NUMBER)]) AS nested_count,
       element_at(histogram(k), ROW(JSON '1', CAST(7 AS VARIANT))) AS row_count,
       element_at(histogram(j), JSON '1') AS json_count,
       element_at(histogram(v), CAST(7 AS VARIANT)) AS variant_count,
       element_at(histogram(ARRAY[j]), ARRAY[JSON '1']) AS json_nested,
       cardinality(element_at(multimap_agg(ARRAY[v],x), ARRAY[CAST(7 AS VARIANT)])) AS variant_nested,
       cardinality(element_at(multimap_agg(k,x), ROW(JSON '1', CAST(7 AS VARIANT)))) AS items,
       element_at(map_union(map_from_entries(ARRAY[ROW(k,g)])), ROW(JSON '1', CAST(7 AS VARIANT))) AS val
FROM (SELECT g,x,CAST(g AS NUMBER) AS n, JSON '1' AS j,
             CAST(g AS VARIANT) AS v, ROW(JSON '1', CAST(g AS VARIANT)) AS k
      FROM ${case_db}.filter_two_phase) t GROUP BY g;

-- query 24
-- @explain_contains=HASH AGGREGATE (LOCAL,
-- @explain_contains=HASH EXCHANGE
-- @explain_contains=HASH AGGREGATE (GLOBAL,
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
-- Every partition contributes to group 7 and has a selected row.
SELECT g, reduce_agg(x, 0, (s,v) -> s+v*v, (a,b) -> a+b ORDER BY x DESC)
           FILTER (WHERE keep_row) AS squares,
       reduce_agg(x, 0, (s,v) -> s+v, (a,b) -> a+b) AS total,
       reduce_agg(x, FALSE, (s,v) -> s OR v>105, (a,b) -> a OR b) AS seen,
       reduce_agg(x, 0, (s,v) -> s+v, (a,b) -> a+b) FILTER (WHERE x<0) AS absent
FROM ${case_db}.filter_two_phase GROUP BY g;

-- query 25
-- @explain_contains=HASH AGGREGATE (SINGLE,
WITH SESSION novarocks_disable_optimizer_rules = 'SplitAggregateRule'
SELECT g, reduce_agg(x, 0, (s,v) -> s+v*v, (a,b) -> a+b) FILTER (WHERE keep_row) AS squares
FROM ${case_db}.filter_two_phase GROUP BY g;

-- query 26
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
SELECT g, count(DISTINCT part_id) AS parts, reduce_agg(x,0,(s,v)->s+v,(a,b)->a+b) AS total
FROM ${case_db}.filter_two_phase GROUP BY g;

-- query 27
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
-- Only combining two nonempty contributions can reach this failure.
SELECT g, reduce_agg(x,0,(s,v)->s+v,(a,b)->a/(b-b)) FROM ${case_db}.filter_two_phase GROUP BY g;

-- query 28
SELECT reduce_agg(x,0,(s,v)->s+v*v,(a,b)->a+b) AS squares,
       reduce_agg(x,CAST(NULL AS INTEGER),(s,v)->s+v,(a,b)->a+b) AS absent,
       reduce_agg(x,CAST(0 AS DECIMAL(18,0)),(s,v)->s,(a,b)->a) AS short_state,
       reduce_agg(x,0,(s,v)->s+v,(a,b)->a+CAST(b AS BIGINT)) AS wide
FROM (VALUES 2,NULL,3) t(x);

-- query 29
SELECT reduce_agg(x,CAST('' AS VARCHAR),(s,v)->CAST(v AS VARCHAR),(a,b)->a) AS text_state,
       reduce_agg(x,0,(s,v)->s+v,(a,b)->a/0) AS singleton
FROM (VALUES 1) t(x);

-- query 30
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT reduce_agg(x,CAST(0 AS DECIMAL(19,0)),(s,v)->s,(a,b)->a) FROM (VALUES 1,2) t(x);

-- query 31
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT reduce_agg(x,CAST(ARRAY[] AS ARRAY(INTEGER)),(s,v)->s,(a,b)->a) FROM (VALUES 1) t(x);

-- query 32
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT reduce_agg(x,0,(s,v)->CAST(NULL AS INTEGER),(a,b)->a+b) FROM (VALUES 1) t(x);

-- query 33
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT reduce_agg(DISTINCT x,0,(s,v)->s+v,(a,b)->a+b) FROM (VALUES 1) t(x);

-- query 34
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT reduce_agg(x,0,(s,v)->s+v+y,(a,b)->a+b) FROM (VALUES (1,2),(3,4)) t(x,y);

-- query 35
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT reduce_agg(x,0,(s,v)->s+1/v,(a,b)->a+b) FROM (VALUES 0) t(x);

-- query 36
SELECT reduce_agg(x,0,(s,v)->s+v,(a,b)->a+b) AS empty_state
FROM ${case_db}.filter_two_phase WHERE x<0;

-- query 37
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT reduce_agg(x,0,(s,v)->NULL,(a,b)->a+b) FROM (VALUES 1,2) t(x);

-- query 38
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT reduce_agg(x,DECIMAL '1',(s,v)->s+v,(a,b)->a) FROM (VALUES 1,2) t(x);

-- query 39
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.filter_two_phase;

-- query 40
-- @skip_result_check=true
CREATE TABLE ${case_db}.approx_distinct_vectors (
    part_id INTEGER, g INTEGER, x BIGINT
) WITH (format_version = 3, partitioning = ARRAY['part_id']);
INSERT INTO ${case_db}.approx_distinct_vectors
SELECT CAST((x - 1) % 6 AS INTEGER), 7, x
FROM TABLE(sequence(1, 8192)) AS vector(x);

-- query 41
-- @non_trino=Trino's estimate changes when it merges partial states. The engines agree without them.
-- @explain_contains=HASH AGGREGATE (LOCAL,
-- @explain_contains=HASH AGGREGATE (GLOBAL,
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT g, approx_distinct(IF(x <= 4, x), 2.6E-1) AS crossing_low,
       approx_distinct(IF(x <= 251, x)) AS sparse_default,
       approx_distinct(IF(x <= 252, x)) AS crossing_default,
       approx_distinct(IF(x <= 252, x), 2.3E-2) AS crossing_explicit,
       approx_distinct(IF(x <= 8191, x), 4.0625E-3) AS sparse_high,
       approx_distinct(x, 2.6E-1) AS dense_low,
       approx_distinct(x) AS dense_default,
       approx_distinct(x, 4.0625E-3) AS crossing_high
FROM ${case_db}.approx_distinct_vectors GROUP BY g;

-- query 42
-- @non_trino=Trino's estimate changes when it merges partial states. The engines agree without them.
-- @explain_contains=HASH AGGREGATE (SINGLE,
-- @explain_not_contains=HASH AGGREGATE (LOCAL,
WITH SESSION novarocks_disable_optimizer_rules = 'SplitAggregateRule', task_concurrency = 1
SELECT g, approx_distinct(IF(x <= 4, x), 2.6E-1) AS crossing_low,
       approx_distinct(IF(x <= 251, x)) AS sparse_default,
       approx_distinct(IF(x <= 252, x)) AS crossing_default,
       approx_distinct(IF(x <= 252, x), 2.3E-2) AS crossing_explicit,
       approx_distinct(IF(x <= 8191, x), 4.0625E-3) AS sparse_high,
       approx_distinct(x, 2.6E-1) AS dense_low,
       approx_distinct(x) AS dense_default,
       approx_distinct(x, 4.0625E-3) AS crossing_high
FROM ${case_db}.approx_distinct_vectors GROUP BY g;

-- query 43
SELECT element_at(multimap_agg(1,tag ORDER BY k ASC NULLS FIRST),1) AS v1,
       element_at(multimap_agg(1,tag ORDER BY k ASC NULLS LAST),1) AS v2,
       element_at(multimap_agg(1,tag ORDER BY k DESC NULLS FIRST),1) AS v3,
       element_at(multimap_agg(1,tag ORDER BY k DESC NULLS LAST),1) AS v4
FROM (VALUES ('n',CAST(NULL AS DOUBLE)),('a',nan()),('p',1e0),('m',-1e0)) t(tag,k);

-- query 44
SELECT element_at(multimap_agg(1,tag ORDER BY k ASC NULLS FIRST) OVER (),1) AS v1,
       element_at(multimap_agg(1,tag ORDER BY k ASC NULLS LAST) OVER (),1) AS v2,
       element_at(multimap_agg(1,tag ORDER BY k DESC NULLS FIRST) OVER (),1) AS v3,
       element_at(multimap_agg(1,tag ORDER BY k DESC NULLS LAST) OVER (),1) AS v4
FROM (VALUES ('n',CAST(NULL AS DOUBLE)),('a',nan()),('p',1e0),('m',-1e0)) t(tag,k);

-- query 45
-- @explain_contains=HASH AGGREGATE (LOCAL,
-- @explain_contains=HASH AGGREGATE (GLOBAL,
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT lo[1] AS low_a, lo[2] AS low_b, hi[1] AS high_a, hi[2] AS high_b,
       first_array[1] AS smallest, last_array[2] AS final_element
FROM (
    SELECT min(ROW(100-part_id,part_id+1)) AS lo, max(ROW(100-part_id,part_id+1)) AS hi,
           min(ARRAY[100-part_id,part_id+1]) AS first_array,
           max(ARRAY[100-part_id,part_id+1]) AS last_array
    FROM ${case_db}.approx_distinct_vectors GROUP BY g
);

-- query 46
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.approx_distinct_vectors;
