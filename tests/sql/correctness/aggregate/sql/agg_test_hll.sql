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

-- Migrated from dev/test/sql/test_agg_function/R/test_hll
-- Test Objective:
-- Compare approx_distinct with the exact count and check grouped estimates.
-- query 1
-- @skip_result_check=true
USE ${case_db};

-- name: test_hll_function
-- query 2
-- @skip_result_check=true
USE ${case_db};
CREATE TABLE t1 (
    c1 int,
    c2 int
    ) WITH (format_version = 3);

-- query 3
-- @skip_result_check=true
USE ${case_db};
insert into t1 select generate_series, generate_series from table(sequence(1, 1000)) AS generate_series(generate_series);

-- query 4
-- @skip_result_check=true
USE ${case_db};
SET SESSION novarocks_pipeline_dop = 1;

-- query 5
USE ${case_db};
WITH counts AS (
    SELECT count(DISTINCT c1) AS exact_count, approx_distinct(c1) AS estimate
    FROM t1
)
SELECT exact_count, estimate BETWEEN exact_count - BIGINT '46' AND exact_count + BIGINT '46'
       AS within_error
FROM counts;

-- query 6
USE ${case_db};
select c2, approx_distinct(c1) from t1 group by c2 order by c2 limit 10;

-- query 7
USE ${case_db};
WITH counts AS (
    SELECT count(DISTINCT c1) AS exact_count, approx_distinct(c1) AS estimate
    FROM t1
)
SELECT exact_count, estimate BETWEEN exact_count - BIGINT '46' AND exact_count + BIGINT '46'
       AS within_error
FROM counts;

-- query 8
USE ${case_db};
select c2,approx_distinct(c1) from t1 group by c2 order by c2 limit 10;

-- query 9
SELECT make_set_digest(7) AS sketch, CAST(make_set_digest(7) AS HyperLogLog) AS embedded;

-- query 10
SELECT hash_counts(d) AS counts, cardinality(d) AS distinct_values, cardinality(hash_counts(d)) AS keys, cardinality(CAST(d AS HyperLogLog)) AS estimate
FROM (SELECT make_set_digest(x) AS d
FROM (VALUES 1,1,1,2,2,NULL) t(x)) src;

-- query 11
SELECT cardinality(ARRAY[1,1,NULL]) AS a, cardinality(map(ARRAY[1], ARRAY[2])) AS m,
       cardinality(empty_approx_set()) AS h, cardinality(make_set_digest(7)) AS s;

-- query 12
SELECT make_set_digest(CAST(NULL AS BIGINT)) AS missing, merge_set_digest(CAST(NULL AS SetDigest)) AS empty_merge,
       cardinality(make_set_digest(x) FILTER (WHERE x > 10)) AS filtered
FROM (VALUES 1,2) t(x);

-- query 13
SELECT cardinality(d) AS elements, hash_counts(d) AS counts, jaccard_index(d,d) AS score, intersection_cardinality(d,d) AS shared
FROM (VALUES CAST(X'0104000000020B00000020000000000000' AS SetDigest)) t(d);

-- query 14
SELECT jaccard_index(a,b) AS score, intersection_cardinality(a,b) AS shared,
       intersection_cardinality(b,a) AS reverse_shared, jaccard_index(a,a) AS same_set
FROM (SELECT make_set_digest(x) a,make_set_digest(y) b
FROM (VALUES (1,2),(2,3),(3,4)) t(x,y)) src;

-- query 15
SELECT jaccard_index(a,b) AS score, intersection_cardinality(a,b) AS shared
FROM (SELECT make_set_digest('a') a, make_set_digest('b') b) src;

-- query 16
SELECT hash_counts(merge_set_digest(d)) AS repeated
FROM (VALUES CAST(X'0108000000020B01008129E1300020000001000000B28F7F259329E1300100' AS SetDigest), CAST(X'0108000000020B01008129E1300020000001000000B28F7F259329E1300100' AS SetDigest), CAST(NULL AS SetDigest)) t(d);

-- query 17
SELECT cardinality(CAST(d AS HyperLogLog)) AS estimate, CAST(d AS VARBINARY) AS prefix
FROM (VALUES CAST(X'0108000000020B01008129E130' AS SetDigest)) t(d);

-- query 18
SELECT CAST(CAST(d AS HyperLogLog) AS VARBINARY) AS shallow, CAST(TRY_CAST(d AS HyperLogLog) AS VARBINARY) AS safe_shallow
FROM (VALUES CAST(X'0101000000FE' AS SetDigest)) t(d);

-- query 19
SELECT TRY_CAST(d AS HyperLogLog) AS rejected, CAST(d AS VARBINARY) AS unchanged
FROM (VALUES CAST(X'00' AS SetDigest)) t(d);

-- query 20
SELECT hash_counts(make_set_digest(d)) AS date_hash
FROM (VALUES DATE '1969-12-31') t(d);

-- query 21
SELECT hash_counts(make_set_digest(x)) AS char_hash, hash_counts(make_set_digest(y)) AS text_hash
FROM (VALUES (CAST('ab  ' AS CHAR(4)), 'ab')) t(x,y);

-- query 22
SELECT hash_counts(make_set_digest(REAL '-3.25')) AS real_hash, hash_counts(make_set_digest(DECIMAL '-1.23')) AS decimal_hash;

-- query 23
SELECT hash_counts(make_set_digest(UUID '00112233-4455-6677-8899-aabbccddeeff')) AS id_hash, hash_counts(make_set_digest(X'00112233445566778899AABBCCDDEEFF')) AS byte_hash;

-- query 24
SELECT hash_counts(make_set_digest(INTERVAL '1' SECOND)) AS interval_hash, hash_counts(make_set_digest(TIMESTAMP '1969-12-31 23:59:59.999999')) AS before_epoch;

-- query 25
SELECT hash_counts(make_set_digest(DISTINCT x ORDER BY x)) AS counts
FROM (VALUES 1,1,2) t(x);

-- query 26
SELECT cardinality(make_set_digest(x ORDER BY n DESC)) AS n
FROM (VALUES (2,1),(2,2),(3,2)) t(x,n);

-- query 27
SELECT cardinality(make_set_digest(x)) AS n, count(DISTINCT y) AS groups_seen
FROM (VALUES (1,2),(1,3),(2,2)) t(x,y);

-- query 28
SELECT i, cardinality(make_set_digest(x) OVER w) AS elements, hash_counts(make_set_digest(x) OVER w) AS counts
FROM (VALUES (1,7),(2,7),(3,11),(4,3),(5,1)) t(i,x)
WINDOW w AS (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) ORDER BY i;

-- query 29
WITH parts AS (SELECT i, make_set_digest(x) AS d
FROM (VALUES (1,7),(2,7),(3,11),(4,3),(5,1)) t(i,x) GROUP BY i)
SELECT i, cardinality(merge_set_digest(d) OVER w) AS elements, hash_counts(merge_set_digest(d) OVER w) AS counts
FROM parts WINDOW w AS (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) ORDER BY i;

-- query 30
SELECT i, cardinality(make_set_digest(x) OVER (ORDER BY i ROWS 1 PRECEDING EXCLUDE CURRENT ROW)) AS previous_count,
       cardinality(make_set_digest(x) OVER (ORDER BY i ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)) AS rest
FROM (VALUES (1,7),(2,7),(3,CAST(NULL AS INTEGER)),(4,2)) t(i,x) ORDER BY i;

-- query 31
SELECT i, hash_counts(make_set_digest(DISTINCT x) OVER (ORDER BY i ROWS 1 PRECEDING)) AS counts
FROM (VALUES (1,7),(2,7),(3,11)) t(i,x) ORDER BY i;

-- query 32
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT make_set_digest(x) FILTER (WHERE x>0) OVER ()
FROM (VALUES 1) t(x);

-- query 33
-- @expect_trino_error=NULL_TREATMENT_NOT_ALLOWED,USER_ERROR
SELECT make_set_digest(1) RESPECT NULLS OVER ();

-- query 34
-- @expect_trino_error=NULL_TREATMENT_NOT_ALLOWED,USER_ERROR
SELECT make_set_digest(1) IGNORE NULLS OVER ();

-- query 35
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT merge_set_digest(d) FILTER (WHERE d IS NOT NULL) OVER ()
FROM (VALUES CAST(X'0108000000020B01008129E1300020000001000000B28F7F259329E1300100' AS SetDigest)) t(d);

-- query 36
-- @expect_trino_error=NULL_TREATMENT_NOT_ALLOWED,USER_ERROR
SELECT merge_set_digest(d) IGNORE NULLS OVER ()
FROM (VALUES CAST(X'0108000000020B01008129E1300020000001000000B28F7F259329E1300100' AS SetDigest)) t(d);

-- query 37
-- @expect_trino_error=EXPRESSION_NOT_IN_DISTINCT,USER_ERROR
SELECT make_set_digest(DISTINCT x ORDER BY y)
FROM (VALUES (1,2)) t(x,y);

-- query 38
-- @non_trino=Trino refuses the statement with GENERIC_INTERNAL_ERROR.
-- Preserve ADR-0364 grouping checks. Trino 484 fails later in TranslationMap with a null pointer.
-- @expect_trino_error=EXPRESSION_NOT_AGGREGATE,USER_ERROR
SELECT make_set_digest(x ORDER BY y) OVER ()
FROM (VALUES (1,2)) t(x,y) GROUP BY x;

-- query 39
-- @expect_trino_error=FUNCTION_IMPLEMENTATION_MISSING,INTERNAL_ERROR
SELECT make_set_digest(1e0);

-- query 40
-- @expect_trino_error=FUNCTION_IMPLEMENTATION_MISSING,INTERNAL_ERROR
SELECT make_set_digest(true);

-- query 41
-- @expect_trino_error=FUNCTION_IMPLEMENTATION_MISSING,INTERNAL_ERROR
SELECT make_set_digest(ARRAY[1]);

-- query 42
-- @expect_trino_error=FUNCTION_IMPLEMENTATION_MISSING,INTERNAL_ERROR
SELECT make_set_digest(CAST(7 AS DECIMAL(19,0)));

-- query 43
-- @expect_trino_error=FUNCTION_IMPLEMENTATION_MISSING,INTERNAL_ERROR
SELECT make_set_digest(NULL);

-- query 44
-- @expect_trino_error=FUNCTION_IMPLEMENTATION_MISSING,INTERNAL_ERROR
SELECT make_set_digest(CAST(NULL AS DOUBLE)) OVER ();

-- query 45
-- @expect_trino_error=FUNCTION_IMPLEMENTATION_MISSING,INTERNAL_ERROR
SELECT make_set_digest(x)
FROM (VALUES(1e0)) t(x) WHERE false;

-- query 46
-- @expect_trino_error=FUNCTION_IMPLEMENTATION_MISSING,INTERNAL_ERROR
SELECT make_set_digest(INTERVAL '1.1234567' SECOND);

-- query 47
-- @expect_trino_error=FUNCTION_IMPLEMENTATION_MISSING,INTERNAL_ERROR
SELECT make_set_digest(TIMESTAMP '2020-01-01 00:00:00.1234567');

-- query 48
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT make_set_digest(1)=make_set_digest(2);

-- query 49
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT merge_set_digest(DISTINCT d)
FROM (VALUES CAST(X'0108000000020B01008129E1300020000001000000B28F7F259329E1300100' AS SetDigest)) t(d);

-- query 50
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT TRY(CAST(CAST(X'00' AS SetDigest) AS HyperLogLog));

-- query 51
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT TRY(cardinality(CAST(X'0108000000020B01008129E130' AS SetDigest)));

-- query 52
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT hash_counts(CAST(X'0108000000020B01008129E130' AS SetDigest));

-- query 53
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT intersection_cardinality(CAST(X'0108000000020B01008129E130' AS SetDigest),CAST(X'0108000000020B01008129E1300020000001000000B28F7F259329E1300100' AS SetDigest));

-- query 54
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT jaccard_index(CAST(X'0108000000020B01008129E1300020000001000000B28F7F259329E1300100' AS SetDigest),CAST(X'0108000000020B01008129E130' AS SetDigest));

-- query 55
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT merge_set_digest(CAST(X'0108000000020B01008129E130' AS SetDigest));

-- query 56
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT cardinality(CAST(CAST(X'0101000000FE' AS SetDigest) AS HyperLogLog));

-- query 57
SELECT cardinality(merge_set_digest(NULL)) AS empty_count;

-- query 58
SELECT hash_counts(make_set_digest(x)) AS counts
FROM (VALUES (X'01FE')) t(x);

-- query 59
SELECT cardinality(d) AS key_count,hash_counts(d) AS counts FROM (SELECT make_set_digest(x) d
FROM (VALUES 1) t(x) WHERE x<0) src;

-- query 60
-- @skip_result_check=true
CREATE TABLE ${case_db}.trc_set_parts (
    p INTEGER, i BIGINT, x BIGINT, raw VARBINARY
) WITH (format_version = 3, partitioning = ARRAY['p']);
INSERT INTO ${case_db}.trc_set_parts
SELECT p, i, CASE i WHEN 1 THEN 7 WHEN 2 THEN 7 WHEN 3 THEN 11 WHEN 4 THEN 3 ELSE p END,
       IF(i = 2, X'00', X'0108000000020B01008129E1300020000001000000B28F7F259329E1300100')
FROM (VALUES 1,2,3,4,5,6) parts(p)
CROSS JOIN TABLE(sequence(1,2050)) samples(i);

-- query 61
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
-- @explain_contains=HASH AGGREGATE (LOCAL,
-- @explain_contains=HASH AGGREGATE (GLOBAL,
-- @explain_contains=HASH EXCHANGE
SELECT x, cardinality(make_set_digest(p) FILTER (WHERE i > 4)) AS keys_seen,
       cardinality(hash_counts(make_set_digest(p))) AS partitions_seen
FROM ${case_db}.trc_set_parts GROUP BY x ORDER BY x;

-- query 62
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
WITH daily AS (
    SELECT p, make_set_digest(x) FILTER (WHERE i > 4) AS d
    FROM ${case_db}.trc_set_parts GROUP BY p
)
SELECT cardinality(merge_set_digest(d)) AS distinct_values, count(d) AS sketches
FROM daily;

-- query 63
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT cardinality(hash_counts(make_set_digest(p * 2050 + i))) AS samples
FROM ${case_db}.trc_set_parts;

-- query 64
SELECT i, IF(i = 2, NULL, cardinality(CAST(raw AS SetDigest))) AS masked,
       TRY_CAST(CAST(raw AS SetDigest) AS HyperLogLog) AS decoded
FROM ${case_db}.trc_set_parts WHERE p = 1 AND i <= 3 ORDER BY i;

-- query 65
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT cardinality(CAST(raw AS SetDigest)) FROM ${case_db}.trc_set_parts WHERE p = 1 AND i <= 3;

-- query 66
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT TRY(hash_counts(CAST(raw AS SetDigest))) FROM ${case_db}.trc_set_parts WHERE p = 1 AND i <= 3;

-- query 67
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT TRY(CAST(CAST(raw AS SetDigest) AS HyperLogLog)) FROM ${case_db}.trc_set_parts WHERE p = 1 AND i <= 3;

-- query 68
SELECT i, cardinality(make_set_digest(x) OVER w) AS elements, hash_counts(make_set_digest(x) OVER w) AS counts
FROM (SELECT i,x FROM ${case_db}.trc_set_parts WHERE p = 1 AND i <= 5) src
WINDOW w AS (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) ORDER BY i;

-- query 69
WITH parts AS (SELECT i, make_set_digest(x) AS d FROM (SELECT i,x FROM ${case_db}.trc_set_parts WHERE p = 1 AND i <= 5) src GROUP BY i)
SELECT i, cardinality(merge_set_digest(d) OVER w) AS elements, hash_counts(merge_set_digest(d) OVER w) AS counts
FROM parts WINDOW w AS (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) ORDER BY i;

-- query 70
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
CREATE TABLE ${case_db}.invalid_sd (v ARRAY(SetDigest));

-- query 71
-- @explain_contains=HASH AGGREGATE (SINGLE,
-- @explain_not_contains=HASH AGGREGATE (LOCAL,
SELECT p, cardinality(merge_set_digest(CAST(raw AS SetDigest))) AS keys_seen
FROM ${case_db}.trc_set_parts WHERE i <> 2 GROUP BY p ORDER BY p;

-- query 72
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT make_set_digest(1e0) FILTER (WHERE false) OVER ();

-- query 73
-- @expect_trino_error=NULL_TREATMENT_NOT_ALLOWED,USER_ERROR
SELECT make_set_digest(NULL) RESPECT NULLS OVER ();

-- query 74
-- @expect_trino_error=FUNCTION_IMPLEMENTATION_MISSING,INTERNAL_ERROR
SELECT make_set_digest(DISTINCT ARRAY[1]) OVER ();

-- query 75
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT merge_set_digest(DISTINCT NULL);

-- query 76
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT merge_set_digest(DISTINCT NULL) OVER ();

-- query 77
-- @expect_trino_error=EXPRESSION_NOT_IN_DISTINCT,USER_ERROR
SELECT make_set_digest(DISTINCT x ORDER BY y) FROM (VALUES(1e0,1)) t(x,y);

-- query 78
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
SELECT make_set_digest(1e0 ORDER BY missing);

-- query 79
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT make_set_digest(DISTINCT make_set_digest(1));

-- query 80
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT make_set_digest(1e0) FILTER (WHERE 1);

-- query 81
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT make_set_digest(1e0,2) FILTER (WHERE false) OVER ();

-- query 82
SELECT merge_set_digest(NULL) OVER ();

-- query 83
SELECT cardinality(make_set_digest(x ORDER BY y) OVER ()) AS keys_seen FROM (VALUES (1,2)) t(x,y) GROUP BY x,y;

-- query 84
SELECT merge_set_digest(n) FROM (VALUES (NULL)) t(n);

-- query 85
SELECT cardinality(d),cardinality(hash_counts(d)),cardinality(CAST(d AS HyperLogLog)),intersection_cardinality(d,d),jaccard_index(d,d)
FROM (SELECT make_set_digest(x) AS d FROM TABLE(sequence(1,8191)) t(x)) src;

-- query 86
SELECT cardinality(d),cardinality(hash_counts(d)),cardinality(CAST(d AS HyperLogLog)),intersection_cardinality(d,d),jaccard_index(d,d)
FROM (SELECT make_set_digest(x) AS d FROM TABLE(sequence(1,8192)) t(x)) src;

-- query 87
SELECT cardinality(d),cardinality(hash_counts(d)),cardinality(CAST(d AS HyperLogLog)),intersection_cardinality(d,d),jaccard_index(d,d)
FROM (SELECT make_set_digest(x) AS d FROM TABLE(sequence(1,8193)) t(x)) src;

-- query 88
SELECT hash_counts(make_set_digest(7)) FROM TABLE(sequence(1,8192)) t(i) CROSS JOIN TABLE(sequence(1,5)) u(j);

-- query 89
WITH t AS (SELECT make_set_digest(x) AS d FROM TABLE(sequence(1,8193)) u(x)),p AS (SELECT make_set_digest(x) AS e FROM TABLE(sequence(4001,12000)) u(x)) SELECT intersection_cardinality(d,e),jaccard_index(d,e),intersection_cardinality(e,d) FROM t CROSS JOIN p;

-- query 90
WITH x AS (SELECT make_set_digest(i) a, make_set_digest(3136) b FROM TABLE(sequence(1,8193)) t(i)) SELECT jaccard_index(a,b),intersection_cardinality(a,b),intersection_cardinality(b,a) FROM x;
