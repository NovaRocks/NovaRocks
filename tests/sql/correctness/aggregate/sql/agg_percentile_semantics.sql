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
WITH samples(g, x, w) AS (
    VALUES (1, DOUBLE '0', DOUBLE '1.1'), (1, DOUBLE '10', DOUBLE '1.9'),
           (1, DOUBLE '20', DOUBLE '1.1'), (1, DOUBLE '30', DOUBLE '1.9'),
           (2, DOUBLE '2', DOUBLE '1'), (2, DOUBLE '3', DOUBLE '2'),
           (2, DOUBLE '4', DOUBLE '3'), (3, CAST(NULL AS DOUBLE), DOUBLE '1')
)
SELECT g,
       CAST(approx_percentile(x, w, DOUBLE '0.5') AS DECIMAL(9, 3)) AS median,
       approx_percentile(x, w, ARRAY[DOUBLE '0', DOUBLE '1']) AS endpoints
FROM samples GROUP BY g ORDER BY g;

-- query 2
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
-- @statement_stats=nodes=0
SELECT approx_percentile(x, DOUBLE '1', DOUBLE '0.5', DOUBLE '0.01')
FROM (VALUES BIGINT '2') t(x);

-- query 3
-- @statement_stats=nodes>=1
SELECT approx_percentile(x, DOUBLE '1', DOUBLE '0.5') AS median
FROM (VALUES BIGINT '2') t(x);

-- query 4
-- Weights belong to the DISTINCT row.
WITH samples(x, w) AS (
    VALUES (BIGINT '1', DOUBLE '1'), (1, 1), (1, 1), (1, 1), (2, 1), (3, 1), (NULL, 1)
)
SELECT approx_percentile(DISTINCT x, DOUBLE '0.5') AS distinct_median,
       approx_percentile(x, DOUBLE '0.5') AS median,
       approx_percentile(DISTINCT x, w, DOUBLE '0.5') AS weighted_distinct_median,
       approx_percentile(DISTINCT x, ARRAY[DOUBLE '0', DOUBLE '0.5', DOUBLE '1']) AS distinct_points,
       approx_most_frequent(DISTINCT 3, x, 10) AS distinct_counts,
       approx_most_frequent(3, x, 10) AS counts
FROM samples;

-- query 5
WITH sample AS (
    SELECT qdigest_agg(v, w, 0.01e0) AS d
    FROM (VALUES (BIGINT '-9007199254740993', BIGINT '2'),
            (BIGINT '1', BIGINT '3'),
            (BIGINT '9007199254740995', BIGINT '1')) t(v, w)
)
SELECT to_hex(CAST(d AS VARBINARY)) AS wire,
       values_at_quantiles(d, ARRAY[1e0, 0e0, 0.5e0]) AS quantiles,
       quantile_at_value(d, BIGINT '1') AS rank_before
FROM sample;

-- query 6
WITH sample AS (
    SELECT qdigest_agg(v, w, 0.01e0) AS d
    FROM (VALUES (REAL '-7.75', BIGINT '2'),
            (REAL '0.0', BIGINT '3'),
            (REAL '9.25', BIGINT '1')) t(v, w)
)
SELECT to_hex(CAST(d AS VARBINARY)) AS wire,
       values_at_quantiles(d, ARRAY[1e0, 0e0, 0.5e0]) AS quantiles,
       quantile_at_value(d, REAL '0') AS rank_before
FROM sample;

-- query 7
WITH sample AS (
    SELECT qdigest_agg(v, w, 0.01e0) AS d
    FROM (VALUES (DOUBLE '-7.75', BIGINT '2'),
            (DOUBLE '-0.0', BIGINT '3'),
            (DOUBLE '9.25', BIGINT '1')) t(v, w)
)
SELECT to_hex(CAST(d AS VARBINARY)) AS wire,
       values_at_quantiles(d, ARRAY[1e0, 0e0, 0.5e0]) AS quantiles,
       quantile_at_value(d, DOUBLE '-0.0') AS rank_before
FROM sample;

-- query 8
SELECT typeof(qdigest_agg(x)) AS kind, value_at_quantile(qdigest_agg(x), 0.5e0) AS median
FROM (VALUES CAST(NULL AS BIGINT)) t(x);

-- query 9
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT qdigest_agg(v,1,2e0) FROM (VALUES BIGINT '1') t(v);

-- query 10
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT qdigest_agg(v,0) FROM (VALUES BIGINT '1') t(v);

-- query 11
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT qdigest_agg(v,0,2e0) FROM (VALUES BIGINT '1') t(v);

-- query 12
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT value_at_quantile(qdigest_agg(v),2e0) FROM (VALUES BIGINT '1') t(v);

-- query 13
SELECT values_at_quantiles(qdigest_agg(x), ARRAY[1e0, 0e0]) AS endpoints,
       quantile_at_value(qdigest_agg(x), BIGINT '10') AS outside_rank,
       values_at_quantiles(qdigest_agg(x), ARRAY[CAST(NULL AS double)]) AS null_element
FROM (VALUES BIGINT '2', BIGINT '9') t(x);

-- query 14
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
WITH a AS (SELECT p, qdigest_agg(v, 1, a) d FROM (VALUES (1,BIGINT '1',0.1e0), (2,BIGINT '2',0.01e0)) t(p,v,a) GROUP BY p) SELECT value_at_quantile(merge(d),0.5e0) FROM a;

-- query 15
SELECT id, value_at_quantile(qdigest_agg(v) OVER (ORDER BY id ROWS 1 PRECEDING), 1e0) AS maximum,
       value_at_quantile(qdigest_agg(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING), 1e0) AS previous_value
FROM (VALUES (1,7), (2,7), (3,11), (4,3), (5,1)) t(id,v) ORDER BY id;

-- query 16
WITH per_row AS (
    SELECT id, qdigest_agg(v) AS d
    FROM (VALUES (1,7), (2,7), (3,11), (4,3), (5,1)) t(id,v) GROUP BY id
)
SELECT id, value_at_quantile(merge(d) OVER (ORDER BY id ROWS 1 PRECEDING), 1e0) AS maximum
FROM per_row ORDER BY id;

-- query 17
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT qdigest_agg(v) FILTER (WHERE v > 0) OVER () FROM (VALUES BIGINT '1') t(v);

-- query 18
SELECT c1, c2, c3, to_hex(c4) AS c4
FROM (SELECT typeof(CAST(X'01' AS qdigest(bigint))), typeof(CAST(X'01' AS qdigest(real))), typeof(CAST(X'01' AS qdigest(double))), CAST(CAST(X'01' AS qdigest(bigint)) AS varbinary)) AS sample(c1, c2, c3, c4);

-- query 19
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT CAST(X'01' AS qdigest(integer));

-- query 20
SELECT
  (SELECT value_at_quantile(merge(d), 1e0) FROM
      (SELECT CAST(X'007B14AE47E17A843F00000000000000000000000000000000FFFFFFFFFFFFDFFF030000000000200005000000000000000000000040FFFFFFFFFFFFDF7F000000000000000840010000000000008000000000000000F03F0300000000002080D700000000000000000100000000000080FF0000000000000000FFFFFFFFFFFFDF7F' AS qdigest(bigint)) AS d
       UNION ALL SELECT qdigest_agg(BIGINT '21')) AS parts) AS bigint_maximum,
  (SELECT value_at_quantile(merge(d), 1e0) FROM
      (SELECT CAST(X'007B14AE47E17A843F00000000000000000000000000000000FFFF07BFFFFFFFFF000014410000000005000000000000000000000040FFFF07BFFFFFFF7F000000000000000840000000000000008000000000000000F03F00001441000000807B00000000000000000000000000000080FF0000000000000000FFFF07BFFFFFFF7F' AS qdigest(real)) AS d
       UNION ALL SELECT qdigest_agg(REAL '21.25')) AS parts) AS real_maximum,
  (SELECT value_at_quantile(merge(d), 1e0) FROM
      (SELECT CAST(X'007B14AE47E17A843F00000000000000000000000000000000FFFFFFFFFFFFE0BF000000000080224005000000000000000000000040FFFFFFFFFFFFE03F000000000000000840FFFFFFFFFFFFFF7FFB0000000000000000FFFFFFFFFFFFE03F00000000000000F03F00000000008022C0FF0000000000000000FFFFFFFFFFFFE03F' AS qdigest(double)) AS d
       UNION ALL SELECT qdigest_agg(DOUBLE '21.25')) AS parts) AS double_maximum;

-- query 21
WITH imported(d) AS (
    VALUES CAST(X'007B14AE47E17A843FAE47E17A14AEEF3F003665C4FFFFFFFF11000000000000001100000000000000010000000000000000000014401100000000000080' AS qdigest(bigint))
)
SELECT quantile_at_value(d, BIGINT '17') IS NULL AS count_decayed,
       value_at_quantile(d, 1e0) AS upper_value
FROM imported;

-- query 22
WITH imported(d) AS (
    VALUES CAST(X'007B14AE47E17A843FAE47E17A14AEEF3F003665C4FFFFFFFF11000000000000001100000000000000010000000000000000000014401100000000000080' AS qdigest(bigint))
)
SELECT quantile_at_value(merge(d), BIGINT '17') IS NULL AS merged_count_decayed
FROM (SELECT d FROM imported UNION ALL SELECT d FROM imported) AS combined;

-- query 23
SELECT qdigest_agg(BIGINT '7') AS b, qdigest_agg(REAL '7') AS r, qdigest_agg(DOUBLE '7') AS d;

-- query 24
SELECT qdigest_agg(v, w, a) IS NULL AS empty_digest
FROM (VALUES (1, NULL, 2e0), (2, -1, NULL), (NULL, 0, 1e0)) t(v, w, a);

-- query 25
SELECT i, value_at_quantile(qdigest_agg(DISTINCT v) OVER (ORDER BY i), 0.5e0) AS median,
       value_at_quantile(qdigest_agg(v) OVER (ORDER BY i), 0.5e0) AS repeated
FROM (VALUES (1, 2), (2, 2), (3, 9)) t(i,v) ORDER BY i;

-- query 26
WITH a AS (SELECT i, approx_set(v) AS h, qdigest_agg(CAST(v AS REAL)) AS d
FROM (VALUES (1, 2), (2, 9), (3, 7)) t(i,v) GROUP BY i) SELECT cardinality(merge(h)) AS users, value_at_quantile(merge(d ORDER BY CAST(i AS varchar)), 0.5e0) AS median FROM a;

-- query 27
SELECT value_at_quantile(qdigest_agg(DISTINCT v ORDER BY v DESC), 0.5e0) AS median FROM (VALUES 2, 2, 9) t(v);

-- query 28
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT TRY(value_at_quantile(qdigest_agg(v), DOUBLE 'NaN')) FROM (VALUES 1, 2) t(v);

-- query 29
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT TRY(values_at_quantiles(qdigest_agg(v), ARRAY[0e0, 1e0, DOUBLE 'NaN'])) FROM (VALUES 1, 2) t(v);

-- query 30
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT TRY(quantile_at_value(CAST(X'00' AS qdigest(bigint)), BIGINT '2'));

-- query 31
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT values_at_quantiles(CAST(X'00' AS qdigest(real)), CAST(ARRAY[] AS ARRAY(double)));

-- query 32
SELECT value_at_quantile(qdigest_agg(v), NULL) AS absent, values_at_quantiles(qdigest_agg(v), CAST(ARRAY[] AS ARRAY(double))) AS empty_list, values_at_quantiles(qdigest_agg(v), ARRAY[1e0, 0e0, NULL]) AS reverse_list
FROM (VALUES 2, 9) t(v);

-- query 33
SELECT value_at_quantile(qdigest_agg(v, w, a ORDER BY k), 0.5e0) AS median
FROM (VALUES (2, 1, 0.01e0, 'c'), (7, 1, 0.01e0, 'b'), (9, 3, 0.01e0, 'a')) t(v,w,a,k);

-- query 34
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
SELECT i, value_at_quantile(qdigest_agg(DISTINCT v ORDER BY k) OVER (ORDER BY i ROWS 2 PRECEDING), 0.5e0) AS median FROM (VALUES (1,2,'b'),(2,2,'b'),(3,9,'a')) t(i,v,k) ORDER BY i;

-- query 35
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT qdigest_agg(TIME '12:34:56');

-- query 36
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT qdigest_agg(1, REAL '1.0');

-- query 37
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT merge(X'00');

-- query 38
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT CAST(CAST(X'00' AS qdigest(bigint)) AS qdigest(real));

-- query 39
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT TRY(value_at_quantile(qdigest_agg(1), -0.1e0));

-- query 40
SELECT CAST(TRY_CAST(X'00' AS qdigest(double)) AS VARBINARY) AS raw;

-- query 41
SELECT CAST(qdigest_agg(BIGINT '2', BIGINT '1', 0.1e0) AS VARBINARY) AS raw;

-- query 42
SELECT value_at_quantile(qdigest_agg(REAL '1.5',2,0.1),0.5) AS real_median, value_at_quantile(qdigest_agg(DECIMAL '1.25'),0.5) AS decimal_median;

-- query 43
-- @skip_result_check=true
CREATE TABLE ${case_db}.trc_qdigest_parts (
    part_id INTEGER, weight BIGINT, sketch VARBINARY
) WITH (format_version = 3, partitioning = ARRAY['part_id']);
INSERT INTO ${case_db}.trc_qdigest_parts
SELECT p, 1 + mod(i, 3), IF(p = 1, X'00', NULL)
FROM (VALUES 1, 2, 3, 4, 5, 6) parts(p)
CROSS JOIN TABLE(sequence(1, 2050)) samples(i);

-- query 44
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
WITH partials AS (
    SELECT part_id, qdigest_agg(CAST(part_id AS BIGINT), weight) FILTER (WHERE weight > 1) AS d
    FROM ${case_db}.trc_qdigest_parts
    GROUP BY part_id
)
SELECT values_at_quantiles(merge(d), ARRAY[0e0, 1e0]) AS endpoints,
       count(d) AS published_groups
FROM partials;

-- query 45
SELECT to_hex(CAST(CAST(sketch AS qdigest(bigint)) AS VARBINARY)) AS wire,
       IF(sketch IS NULL, quantile_at_value(CAST(sketch AS qdigest(bigint)), BIGINT '1'), 0e0) AS masked
FROM ${case_db}.trc_qdigest_parts WHERE part_id = 1 LIMIT 1;

-- query 46
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT quantile_at_value(CAST(sketch AS qdigest(bigint)), BIGINT '1')
FROM ${case_db}.trc_qdigest_parts WHERE part_id = 1;

-- query 47
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT TRY(quantile_at_value(CAST(sketch AS qdigest(bigint)), BIGINT '1'))
FROM ${case_db}.trc_qdigest_parts WHERE part_id = 1;

-- query 48
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT TRY(values_at_quantiles(CAST(sketch AS qdigest(real)), ARRAY[0.5e0]))
FROM ${case_db}.trc_qdigest_parts WHERE part_id = 1;

-- query 49
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
CREATE TABLE ${case_db}.invalid_qdigest (sketch ARRAY(qdigest(real)));

-- query 50
-- @expect_trino_error=EXPRESSION_NOT_IN_DISTINCT,USER_ERROR
SELECT qdigest_agg(DISTINCT v ORDER BY i) FROM (VALUES (1, 7), (2, 9)) t(i,v);

-- query 51
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
-- A repeated value with two different order keys contributes twice.
SELECT i,
       value_at_quantile(qdigest_agg(DISTINCT v ORDER BY i DESC) OVER (ORDER BY i ROWS UNBOUNDED PRECEDING), 0.5e0) AS by_row,
       value_at_quantile(qdigest_agg(DISTINCT v) OVER (ORDER BY i ROWS UNBOUNDED PRECEDING), 0.5e0) AS by_value
FROM (VALUES (1,2), (2,2), (3,9)) t(i,v) ORDER BY i;

-- query 52
-- @expect_trino_error=AMBIGUOUS_FUNCTION_CALL,USER_ERROR
SELECT merge(NULL);

-- query 53
-- @expect_trino_error=AMBIGUOUS_FUNCTION_CALL,USER_ERROR
SELECT value_at_quantile(NULL, 0.5e0);

-- query 54
-- @expect_trino_error=AMBIGUOUS_FUNCTION_CALL,USER_ERROR
SELECT values_at_quantiles(NULL, ARRAY[0.5e0]);

-- query 55
SELECT quantile_at_value(NULL, BIGINT '7') AS missing_digest,
       quantile_at_value(NULL, NULL) AS missing_both;

-- query 56
SELECT substr(to_hex(CAST(qdigest_agg(v,w,a ORDER BY k ASC NULLS FIRST) AS VARBINARY)),3,16) AS first_accuracy,
       substr(to_hex(CAST(qdigest_agg(v,w,a ORDER BY k ASC NULLS LAST) AS VARBINARY)),3,16) AS last_accuracy
FROM (VALUES (BIGINT '2',BIGINT '1',0.1e0,1e0),(BIGINT '9',BIGINT '1',0.2e0,nan())) t(v,w,a,k);

-- query 57
WITH d AS (
    SELECT i, qdigest_agg(v) AS sketch
    FROM (VALUES (1,BIGINT '2'),(2,BIGINT '9')) t(i,v) GROUP BY i
)
SELECT values_at_quantiles(merge(sketch ORDER BY IF(i=1,1e0,nan()) ASC NULLS FIRST),
                           ARRAY[0e0,1e0]) AS endpoints FROM d;

-- query 58
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT merge(CAST(d AS qdigest(bigint)) ORDER BY k ASC NULLS FIRST)
FROM (VALUES (X'01',nan()),(X'00',1e0)) t(d,k);

-- query 59
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT merge(CAST(d AS qdigest(bigint)) ORDER BY k ASC NULLS LAST)
FROM (VALUES (X'01',nan()),(X'00',1e0)) t(d,k);

-- query 60
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
SELECT substr(to_hex(CAST(qdigest_agg(v,w,a ORDER BY k ASC NULLS FIRST) OVER () AS VARBINARY)),3,16) AS first_accuracy,
       substr(to_hex(CAST(qdigest_agg(v,w,a ORDER BY k ASC NULLS LAST) OVER () AS VARBINARY)),3,16) AS last_accuracy
FROM (VALUES (BIGINT '2',BIGINT '1',0.1e0,1e0),(BIGINT '9',BIGINT '1',0.2e0,nan())) t(v,w,a,k);

-- query 61
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
WITH d AS (
    SELECT i, qdigest_agg(v) AS sketch
    FROM (VALUES (1,BIGINT '2'),(2,BIGINT '9')) t(i,v) GROUP BY i
)
SELECT values_at_quantiles(merge(sketch ORDER BY IF(i=1,1e0,nan()) ASC NULLS FIRST) OVER (),
                           ARRAY[0e0,1e0]) AS endpoints FROM d;

-- query 62
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT merge(CAST(d AS qdigest(bigint)) ORDER BY k ASC NULLS FIRST) OVER ()
FROM (VALUES (X'01',nan()),(X'00',1e0)) t(d,k);

-- query 63
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT merge(CAST(d AS qdigest(bigint)) ORDER BY k ASC NULLS LAST) OVER ()
FROM (VALUES (X'01',nan()),(X'00',1e0)) t(d,k);
