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

-- Migrated from dev/test/sql/test_function/T/test_math
-- Test Objective:
-- 1. Validate cosine_similarity() on ARRAY<FLOAT> columns and literals.
-- 2. Validate euclidean_distance() on ARRAY<FLOAT> columns and literals.
-- 3. Verify vector math functions work correctly with table data and cross joins.
-- 4. Cover ordering by similarity/distance results.

-- query 1
-- Setup: create t1 with array<float> column
-- @skip_result_check=true
USE ${case_db};
CREATE TABLE t1 (id int, data array<REAL>) WITH (format_version = 3);

-- query 2
-- @skip_result_check=true
USE ${case_db};
INSERT INTO t1 VALUES ROW(1, CAST(ARRAY[DECIMAL '0.1', DECIMAL '0.2', DECIMAL '0.3'] AS array(REAL))), ROW(2, CAST(ARRAY[DECIMAL '0.2', DECIMAL '0.1', DECIMAL '0.3'] AS array(REAL))), ROW(3, CAST(ARRAY[DECIMAL '0.3', DECIMAL '0.2', DECIMAL '0.1'] AS array(REAL)));

-- query 3
-- cosine_similarity with literal array vs table column
USE ${case_db};
SELECT round(cosine_similarity(CAST([0.1, 0.2, 0.3] AS array<REAL>), data), 3) AS dist, id FROM t1 ORDER BY dist desc, id;

-- query 4
-- cosine_similarity on two literal arrays
USE ${case_db};
SELECT round(cosine_similarity(CAST([0.1, 0.2, 0.3] AS array<REAL>), CAST([0.1, 0.2, 0.3] AS array<REAL>)), 3) AS dist;

-- query 5
-- euclidean_distance with literal array vs table column
USE ${case_db};
SELECT round(euclidean_distance(CAST([0.1, 0.2, 0.3] AS array<REAL>), data), 3) AS dist, id FROM t1 ORDER BY dist desc, id;

-- query 6
-- euclidean_distance on two literal arrays
USE ${case_db};
SELECT round(euclidean_distance(CAST([0.1, 0.2, 0.3] AS array<REAL>), CAST([0.1, 0.2, 0.3] AS array<REAL>)), 3) AS dist;

-- query 7
-- Setup: create test_vector table for cross join tests
-- @skip_result_check=true
USE ${case_db};
CREATE TABLE test_vector (id int, data array<REAL>) WITH (format_version = 3);

-- query 8
-- @skip_result_check=true
USE ${case_db};
INSERT INTO test_vector VALUES ROW(1, CAST(ARRAY[DECIMAL '0.1', DECIMAL '0.2', DECIMAL '0.3'] AS array(REAL))), ROW(2, CAST(ARRAY[DECIMAL '0.2', DECIMAL '0.1', DECIMAL '0.3'] AS array(REAL)));

-- query 9
-- @skip_result_check=true
USE ${case_db};
INSERT INTO test_vector VALUES ROW(3, CAST(ARRAY[DECIMAL '0.15', DECIMAL '0.25', DECIMAL '0.32'] AS array(REAL))), ROW(4, CAST(ARRAY[DECIMAL '0.12', DECIMAL '0.11', DECIMAL '0.32'] AS array(REAL)));

-- query 10
-- @skip_result_check=true
USE ${case_db};
INSERT INTO test_vector VALUES ROW(5, CAST(ARRAY[DECIMAL '0.25', DECIMAL '0.12', DECIMAL '0.13'] AS array(REAL))), ROW(6, CAST(ARRAY[DECIMAL '0.22', DECIMAL '0.01', DECIMAL '0.39'] AS array(REAL)));

-- query 11
-- cosine_similarity with literal vs table column, ordered by similarity
USE ${case_db};
SELECT id, data, round(cosine_similarity(CAST([0.1, 0.2, 0.3] AS array<REAL>), data), 3) AS sim FROM test_vector ORDER BY sim desc, id;

-- query 12
-- cosine_similarity cross join (first execution)
USE ${case_db};
SELECT a.id, b.id, a.data, b.data, round(cosine_similarity(a.data, b.data), 3) AS sim FROM test_vector AS a CROSS JOIN test_vector AS b ORDER BY sim desc, a.id, b.id;

-- query 13
-- cosine_similarity cross join (repeated for consistency)
USE ${case_db};
SELECT a.id, b.id, a.data, b.data, round(cosine_similarity(a.data, b.data), 3) AS sim FROM test_vector AS a CROSS JOIN test_vector AS b ORDER BY sim desc, a.id, b.id;

-- query 14
-- euclidean_distance with literal vs table column, ordered by distance
USE ${case_db};
SELECT id, data, round(euclidean_distance(CAST([0.1, 0.2, 0.3] AS array<REAL>), data), 3) AS sim FROM test_vector ORDER BY sim desc, id;

-- query 15
-- @skip_result_check=true
USE ${case_db};
CREATE TABLE numeric_text_inputs (
    id INTEGER, n BIGINT, bits BIGINT, radix BIGINT, encoded VARCHAR, size_text VARCHAR, approximate DOUBLE
) WITH (format_version = 3);

-- query 16
-- @skip_result_check=true
USE ${case_db};
INSERT INTO numeric_text_inputs VALUES
    (1, BIGINT '-9223372036854775808', 64, 2, '١٠', '١.٥kB', DOUBLE '1005.99'),
    (2, -7, 4, 16, 'Ｆｆ', '0.9B', DOUBLE '-12345.99'),
    (3, 99, 2, 1, '-', '1kb', DOUBLE '999.999'),
    (4, NULL, NULL, NULL, NULL, NULL, NULL);

-- query 17
USE ${case_db};
SELECT id,
       IF(id = 3, BIGINT '99', bit_count(n, bits)) AS set_bits,
       IF(id = 3, 'safe', CAST(to_base(n, radix) AS VARCHAR)) AS encoded_n,
       TRY(from_base(encoded, radix)) AS decoded,
       TRY(parse_data_size(size_text)) AS bytes,
       TRY(parse_presto_data_size(size_text)) AS alias_bytes,
       format_number(n) AS short_integer,
       format_number(approximate) AS short_double
FROM numeric_text_inputs
ORDER BY id;

-- query 18
USE ${case_db};
SELECT to_base(n, 2) AS converted,
       TRY(to_base(n, 2)) AS tried,
       length(to_base(n, 2)) AS characters,
       from_base(to_base(n, 2), 2) AS round_trip
FROM numeric_text_inputs
WHERE id = 1;

-- query 19
SELECT bit_count(-7, 4) AS set_bits,
       to_base(-31, 16) AS negative_hex,
       to_base(35, 36) AS base36,
       from_base('+1F', 16) AS decoded,
       parse_presto_data_size('1.5kB') AS bytes,
       format_number(12345) AS short_number;

-- query 20
SELECT parse_data_size('99999999999999999999999999999999999999B') AS largest,
       TRY(parse_data_size('100000000000000000000000000000000000000B')) AS precision_overflow,
       TRY(parse_presto_data_size('170141183460469231731687303715884105727B')) AS alias_precision_overflow,
       TRY(from_base('9223372036854775808', 10)) AS integer_overflow,
       TRY(bit_count(-3, 2)) AS width_overflow;

-- query 21
SELECT format_number(-12345) AS negative,
       format_number(1005) AS below_tie,
       format_number(1125) AS exact_tie,
       format_number(999500) AS rounded_without_rescaling,
       format_number(DOUBLE 'NaN') AS not_a_number,
       format_number(DOUBLE 'Infinity') AS positive_infinity,
       format_number(DOUBLE '-Infinity') AS negative_infinity;

-- query 22
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT bit_count(n, bits) FROM ${case_db}.numeric_text_inputs WHERE id = 3;

-- query 23
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT to_base(n, radix) FROM ${case_db}.numeric_text_inputs WHERE id = 3;

-- query 24
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT from_base('𝟙', 10);

-- query 25
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT parse_data_size(size_text) FROM ${case_db}.numeric_text_inputs WHERE id = 3;

-- query 26
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT parse_data_size('100000000000000000000000000000000000000B');

-- query 27
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT parse_presto_data_size('170141183460469231731687303715884105727B');

-- query 28
-- @non_trino=Trino fails the whole statement when the DATE or data size overflows; NovaRocks reports a row error.
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT parse_data_size('170141183460469231731687303715884105728B');

-- query 29
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
SELECT TRY(parse_presto_data_size('170141183460469231731687303715884105728B'));

-- query 30
SELECT id,
       round(atan2(approximate, approximate), 3) AS angle,
       power(CAST(id AS DOUBLE), CAST(bits % 3 AS DOUBLE)) AS powered,
       pow(CAST(id AS DOUBLE), CAST(bits % 3 AS DOUBLE)) AS alias_powered
FROM ${case_db}.numeric_text_inputs
ORDER BY id;

-- query 31
-- @skip_result_check=true
INSERT INTO ${case_db}.numeric_text_inputs VALUES
    (5, NULL, NULL, NULL, NULL, '170141183460469231731687303715884105728B', NULL),
    (6, NULL, NULL, NULL, NULL, '100000000000000000000000000000000000000B', NULL);

-- query 32
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
SELECT id, TRY(parse_data_size(size_text)) AS bytes
FROM ${case_db}.numeric_text_inputs ORDER BY id;

-- query 33
-- @non_trino=Trino fails the whole statement when the DATE or data size overflows; NovaRocks reports a row error.
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT parse_data_size(size_text)
FROM ${case_db}.numeric_text_inputs WHERE id = 5;

-- query 34
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
SELECT id,
       IF(id = 5,
          TRY(parse_data_size('170141183460469231731687303715884105728B')),
          DECIMAL '0') AS bytes
FROM ${case_db}.numeric_text_inputs WHERE id < 5 ORDER BY id;

-- query 35
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
SELECT id,
       IF(id = 5,
          parse_data_size('170141183460469231731687303715884105728B'),
          DECIMAL '0') AS bytes
FROM ${case_db}.numeric_text_inputs WHERE id < 5 ORDER BY id;

-- query 36
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
SELECT id,
       IF(id = 5,
          TRY(parse_data_size('170141183460469231731687303715884105728B')),
          DECIMAL '0') AS bytes
FROM ${case_db}.numeric_text_inputs WHERE id <= 5 ORDER BY id;

-- query 37
-- @non_trino=Trino fails the whole statement when the DATE or data size overflows; NovaRocks reports a row error.
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT id,
       IF(id = 5,
          parse_data_size('170141183460469231731687303715884105728B'),
          DECIMAL '0') AS bytes
FROM ${case_db}.numeric_text_inputs WHERE id <= 5 ORDER BY id;

-- query 38
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
SELECT id, TRY(parse_presto_data_size(size_text)) AS bytes
FROM ${case_db}.numeric_text_inputs ORDER BY id;

-- query 39
-- @non_trino=Trino fails the whole statement when the DATE or data size overflows; NovaRocks reports a row error.
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT parse_presto_data_size(size_text)
FROM ${case_db}.numeric_text_inputs WHERE id = 5;

-- query 40
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
SELECT id,
       IF(id = 5,
          TRY(parse_presto_data_size('170141183460469231731687303715884105728B')),
          DECIMAL '0') AS bytes
FROM ${case_db}.numeric_text_inputs WHERE id < 5 ORDER BY id;

-- query 41
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
SELECT id,
       IF(id = 5,
          parse_presto_data_size('170141183460469231731687303715884105728B'),
          DECIMAL '0') AS bytes
FROM ${case_db}.numeric_text_inputs WHERE id < 5 ORDER BY id;

-- query 42
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
SELECT id,
       IF(id = 5,
          TRY(parse_presto_data_size('170141183460469231731687303715884105728B')),
          DECIMAL '0') AS bytes
FROM ${case_db}.numeric_text_inputs WHERE id <= 5 ORDER BY id;

-- query 43
-- @non_trino=Trino fails the whole statement when the DATE or data size overflows; NovaRocks reports a row error.
-- @expect_trino_error=NUMERIC_VALUE_OUT_OF_RANGE,USER_ERROR
SELECT id,
       IF(id = 5,
          parse_presto_data_size('170141183460469231731687303715884105728B'),
          DECIMAL '0') AS bytes
FROM ${case_db}.numeric_text_inputs WHERE id <= 5 ORDER BY id;

-- query 44
SELECT id, r >= 0 AND r < 99 AS in_range
FROM (SELECT id, rand(n) AS r FROM ${case_db}.numeric_text_inputs) t
WHERE id = 3;

-- query 45
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT id, r >= 0 AND r < 99 AS in_range
FROM (SELECT id, rand(n) AS r FROM ${case_db}.numeric_text_inputs) t
WHERE id = 2;

-- query 46
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT id, greatest(CAST(NULL AS BIGINT), rand(n)) AS result
FROM ${case_db}.numeric_text_inputs WHERE id = 2;

-- query 47
SELECT id, greatest(CAST(NULL AS BIGINT), rand(n)) AS result
FROM ${case_db}.numeric_text_inputs WHERE id = 3;

-- query 48
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT id, least(CAST(NULL AS BIGINT), rand(n)) AS result
FROM ${case_db}.numeric_text_inputs WHERE id = 2;

-- query 49
SELECT id, least(CAST(NULL AS BIGINT), rand(n)) AS result
FROM ${case_db}.numeric_text_inputs WHERE id = 3;

-- query 50
SELECT is_nan(nan()) AS nan_value, is_infinite(infinity()) AS positive,
       is_infinite(REAL '-Infinity') AS negative, is_finite(NUMBER '1e400') AS large_finite,
       is_nan(DECIMAL '1.20') AS decimal_nan, is_finite(CAST(1 AS DECIMAL(38,2))) AS long_finite,
       is_infinite(BIGINT '2') AS integer_infinite, is_nan(TINYINT '1') AS tiny_nan,
       typeof(is_nan(nan())) AS classification_type, typeof(infinity()) AS infinity_type,
       typeof(inverse_beta_cdf(1,1,0.5)) AS quantile_type;

-- query 51
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
SELECT normal_cdf(0,1,0) = 0.5e0 AS center,
       to_ieee754_64(normal_cdf(0,1,-10)) = X'0000000000000000' AS positive_zero,
       inverse_normal_cdf(0,1,power(2e0,-55e0)) = -infinity() AS negative_tail,
       is_nan(TRY(normal_cdf(nan(),1,0))) AS retained_nan,
       wilson_interval_lower(0,4,2) = 0e0 AS all_misses,
       wilson_interval_upper(4,4,2) = 1e0 AS all_hits,
       wilson_interval_lower(2,4,1.96) < wilson_interval_upper(2,4,1.96) AS ordered_bounds,
       IF(false,beta_cdf(infinity(),1,0.5),42e0) AS guarded;

-- query 52
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
-- Reject zero explicitly. The runner's absolute tolerance cannot distinguish this quantile from zero.
SELECT t_cdf(1e100,1e200) = 1e0 AND TRY(t_cdf(1e100,1e200)) = 1e0 AS right_tail,
       to_ieee754_64(beta_cdf(1e200,1,0.5)) = X'0000000000000000'
           AND to_ieee754_64(TRY(beta_cdf(1e200,1,0.5))) = X'0000000000000000' AS underflow,
       beta_cdf(1e20,1e20,0.5) = 0.5e0 AND TRY(beta_cdf(1e20,1e20,0.5)) = 0.5e0 AS symmetry,
       is_finite(v) AND v > 0e0 AND abs(v / 6.931471805599453e-201 - 1e0) <= 1.7763568394002505e-15 AS tiny,
       is_finite(w) AND w > 0e0 AND abs(w / 6.931471805599453e-201 - 1e0) <= 1.7763568394002505e-15 AS tried
FROM (SELECT inverse_beta_cdf(1,1e200,0.5) AS v, TRY(inverse_beta_cdf(1,1e200,0.5)) AS w) t;

-- query 53
-- @skip_result_check=true
CREATE TABLE ${case_db}.probabilities (id INTEGER, p DOUBLE, x DOUBLE, shape DOUBLE)
WITH (format_version = 3);

-- query 54
-- @skip_result_check=true
INSERT INTO ${case_db}.probabilities VALUES
    (1, 0e0, 0e0, 1e200), (2, 0.5e0, 1e100, 1e200),
    (3, 1e0, 0e0, 1e200), (4, NULL, NULL, NULL);

-- query 55
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
-- @order_sensitive=true
SELECT id, TRY(beta_cdf(infinity(),1,p)) AS cdf,
       TRY(inverse_beta_cdf(1,infinity(),p)) AS quantile,
       IF(p=0.5e0,42e0,beta_cdf(infinity(),1,p)) AS guarded_cdf,
       IF(p=0.5e0,42e0,inverse_beta_cdf(1,infinity(),p)) AS guarded_quantile,
       TRY(beta_cdf(infinity(),infinity(),p)) AS both_cdf,
       TRY(inverse_beta_cdf(infinity(),infinity(),p)) AS both_quantile
FROM ${case_db}.probabilities ORDER BY id;

-- query 56
-- @non_trino=Trino fails with GENERIC_INTERNAL_ERROR.
SELECT t_cdf(x,shape) = 1e0 AND TRY(t_cdf(x,shape)) = 1e0 AS right_tail,
       to_ieee754_64(beta_cdf(shape,1,p)) = X'0000000000000000'
           AND to_ieee754_64(TRY(beta_cdf(shape,1,p))) = X'0000000000000000' AS underflow,
       beta_cdf(1e20,1e20,p) = 0.5e0 AND TRY(beta_cdf(1e20,1e20,p)) = 0.5e0 AS symmetry,
       is_finite(v) AND v > 0e0 AND abs(v / 6.931471805599453e-201 - 1e0) <= 1.7763568394002505e-15 AS tiny,
       is_finite(w) AND w > 0e0 AND abs(w / 6.931471805599453e-201 - 1e0) <= 1.7763568394002505e-15 AS tried
FROM (SELECT x,shape,p,inverse_beta_cdf(1,shape,p) AS v,TRY(inverse_beta_cdf(1,shape,p)) AS w
      FROM ${case_db}.probabilities WHERE id = 2) t;

-- query 57
SELECT TRY(inverse_normal_cdf(0,1,0)) AS invalid_probability,
       TRY(t_cdf(0,0)) AS invalid_degrees, TRY(t_pdf(1,0)) AS invalid_density,
       TRY(beta_cdf(0,1,0)) AS invalid_shape, TRY(inverse_beta_cdf(1,0,1)) AS invalid_inverse,
       TRY(wilson_interval_upper(2,1,1)) AS invalid_trials,
       TRY(normal_cdf(0,0,1)) AS invalid_scale;

-- query 58
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT inverse_normal_cdf(0,1,0);

-- query 59
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT t_cdf(0e0,0e0);

-- query 60
-- @non_trino=Trino refuses the statement with GENERIC_INTERNAL_ERROR.
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT beta_cdf(infinity(),1,p) FROM ${case_db}.probabilities WHERE id=2;

-- query 61
-- @non_trino=Trino refuses the statement with GENERIC_INTERNAL_ERROR.
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT inverse_beta_cdf(1,infinity(),p) FROM ${case_db}.probabilities WHERE id=2;

-- query 62
-- @non_trino=Trino refuses the statement with GENERIC_INTERNAL_ERROR.
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT beta_cdf(infinity(),infinity(),0.5);

-- query 63
-- @non_trino=Trino refuses the statement with GENERIC_INTERNAL_ERROR.
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT inverse_beta_cdf(infinity(),infinity(),0.5);

-- query 64
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT wilson_interval_lower(-1,0,-1);

-- query 65
-- @skip_result_check=true
DROP TABLE ${case_db}.probabilities;

-- query 66
SELECT dot_product(ARRAY[1,2], ARRAY[3,4]) AS dot,
       dot_product(ARRAY[1,NULL], ARRAY[3,4]) AS missing,
       dot_product(ARRAY[], ARRAY[]) AS empty_dot,
       is_nan(dot_product(ARRAY[NULL], ARRAY[infinity()])) AS missing_times_inf,
       cosine_distance(ARRAY[REAL '1', REAL '0'], ARRAY[0,1]) AS orthogonal,
       to_ieee754_64(cosine_distance(ARRAY[3,4], ARRAY[4,3])) = X'3FA47AE147AE1480' AS exact_distance,
       cosine_similarity(ARRAY[3,4], ARRAY[6,8]) AS similarity,
       euclidean_distance(ARRAY[3,4], ARRAY[6,8]) AS euclidean;

-- query 67
SELECT dot_product(NULL, ARRAY[1]) AS null_dot,
       cosine_distance(CAST(NULL AS ARRAY(DOUBLE)), ARRAY[0]) AS null_cos,
       cosine_distance(ARRAY[NULL], ARRAY[0]) AS null_coordinate,
       TRY(dot_product(ARRAY[NULL], ARRAY[1,2])) AS bad_dot,
       TRY(cosine_distance(ARRAY[NULL], ARRAY[1,2])) AS bad_length,
       TRY(cosine_distance(ARRAY[], ARRAY[])) AS empty_distance,
       IF(false, cosine_distance(ARRAY[0], ARRAY[1]), 42e0) AS guarded;

-- query 68
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT dot_product(ARRAY[NULL], ARRAY[1,2]);

-- query 69
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT cosine_distance(ARRAY[NULL], ARRAY[1,2]);

-- query 70
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT cosine_distance(ARRAY[0], ARRAY[1]);

-- query 71
SELECT cosine_distance(ARRAY[x], ARRAY[x]) AS large_distance,
       cosine_distance(MAP(ARRAY['k'], ARRAY[x]), MAP(ARRAY['k'], ARRAY[x])) AS large_map,
       is_infinite(d) AND d < 0e0 AS negative_infinity,
       cosine_distance(MAP(ARRAY['k'], ARRAY[y]), MAP(ARRAY['k'], ARRAY[y])) AS small_map,
       TRY(cosine_distance(ARRAY[z], ARRAY[1e0])) AS tiny_distance,
       is_infinite(t) AND t < 0e0 AS tiny_map
FROM (SELECT x, y, z, cosine_distance(ARRAY[y], ARRAY[y]) AS d,
             cosine_distance(MAP(ARRAY['k'], ARRAY[z]), MAP(ARRAY['k'], ARRAY[1e0])) AS t
      FROM (SELECT power(2e0, 300e0) AS x, power(2e0, -300e0) AS y, power(2e0, -600e0) AS z) v) distances;

-- query 72
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT cosine_distance(ARRAY[power(2e0, -600e0)], ARRAY[1e0]);
