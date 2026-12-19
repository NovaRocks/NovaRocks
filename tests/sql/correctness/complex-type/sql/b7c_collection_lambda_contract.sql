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
-- Exercise exact collection lambda overloads on stored parent rows.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.b7c_small (
    id INTEGER,
    a ARRAY(INTEGER),
    groups_input ARRAY(ARRAY(INTEGER)),
    labels ARRAY(VARCHAR),
    cutoff INTEGER
) WITH (format_version = 3);

-- query 2
-- @skip_result_check=true
INSERT INTO ${case_db}.b7c_small VALUES
    ROW(0, ARRAY[0, 1], ARRAY[ARRAY[8, 2, 5], ARRAY[9, 6]], ARRAY['a', 'b'], 4),
    ROW(1, ARRAY[1], ARRAY[ARRAY[4, 3], ARRAY[7]], ARRAY['z'], 2);

-- query 3
SELECT id, transform(a, x -> x + cutoff) AS transformed,
       filter(a, x -> x > 0) AS filtered,
       any_match(a, x -> x = 0) AS has_zero,
       all_match(a, x -> x > 0) AS all_positive,
       array_sort(a, (x, y) -> IF(x = y, 0, IF((x < y) = (id = 0), 1, -1))) AS compared,
       array_sort(a) AS natural_order
FROM ${case_db}.b7c_small ORDER BY id;

-- query 4
WITH input AS (
    SELECT id, MAP(ARRAY[1, 2], ARRAY[cutoff, cutoff + 1]) AS m
    FROM ${case_db}.b7c_small
)
SELECT id, map_filter(m, (k, v) -> k <= id + 1) AS filtered,
       transform_keys(m, (k, v) -> k + id + 10) AS keyed,
       transform_values(m, (k, v) -> IF(k = 1, v + id, CAST(NULL AS INTEGER))) AS valued,
       TRY(transform_keys(m, (k, v) -> IF(id = 0, k, 1))) AS guarded
FROM input ORDER BY id;

-- query 5
SELECT TRY(transform_keys(MAP(ARRAY[1], ARRAY[5]), (k, v) -> CAST(NULL AS INTEGER))) AS null_key,
       TRY(transform_keys(CAST(map() AS MAP(INTEGER, INTEGER)),
                          (k, v) -> CAST(NULL AS INTEGER))) AS empty_map,
       transform_keys(CAST(map() AS MAP(INTEGER, INTEGER)), (k, v) -> NULL) AS unknown_empty,
       cardinality(transform_keys(MAP(ARRAY[1, 2], ARRAY[10, 20]),
                                  (k, v) -> ROW(k, CAST(NULL AS INTEGER)))) AS composite_keys;

-- query 6
SELECT id, any_match(a, x -> any_match(a, y -> y > id)) AS nested_match,
       transform(groups_input, g -> filter(g, x -> x > cutoff AND x < g[1])) AS nested_filter,
       transform(groups_input, g -> transform(g, x -> cardinality(concat(labels, labels)))) AS shared_top,
       transform(groups_input, g -> transform(a, x -> transform(a, y -> y + x + g[1] + cutoff)))
           AS shared_ancestor
FROM ${case_db}.b7c_small ORDER BY id;

-- query 7
SELECT id, filter(a, x -> id = 0 OR 1 / x > 0) AS early_true
FROM ${case_db}.b7c_small ORDER BY id;

-- query 8
-- An error in the demanded first term is retained before the deciding TRUE.
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT id, filter(a, x -> 1 / x > 0 OR id = 0) AS late_true
FROM ${case_db}.b7c_small ORDER BY id;

-- query 9
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT filter(a, x -> 1 / x > 0) FROM ${case_db}.b7c_small;

-- query 10
SELECT id,
       TRY(any_match(a, x -> 1 / x > 0)) AS any_original,
       TRY(any_match(reverse(a), x -> 1 / x > 0)) AS any_reversed,
       TRY(all_match(a, x -> 1 / x < 0)) AS all_original,
       TRY(all_match(reverse(a), x -> 1 / x < 0)) AS all_reversed
FROM ${case_db}.b7c_small ORDER BY id;

-- query 11
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT filter(a, x -> CAST(NULL AS BOOLEAN) AND 1 / x > 0)
FROM ${case_db}.b7c_small WHERE id = 0;

-- query 12
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT map_filter(MAP(a, a), (k, v) -> CAST(NULL AS BOOLEAN) AND 1 / k > 0)
FROM ${case_db}.b7c_small WHERE id = 0;

-- query 13
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT any_match(a, x -> CAST(NULL AS BOOLEAN) AND 1 / x > 0)
FROM ${case_db}.b7c_small WHERE id = 0;

-- query 14
SELECT id, TRY(filter(a, x -> CAST(NULL AS BOOLEAN) AND 1 / x > 0)) AS caught,
       filter(a, x -> FALSE AND 1 / x > 0) AS skipped,
       transform(a, x -> IF(x >= 0, x, 1 / (id - id))) AS guarded
FROM ${case_db}.b7c_small ORDER BY id;

-- query 15
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT transform_keys(MAP(ARRAY[1, 2], ARRAY[10, 20]),
                      (k, v) -> ROW(1, CAST(NULL AS INTEGER)));

-- query 16
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT transform_keys(MAP(ARRAY[1], ARRAY[10]), (k, v) -> NULL);

-- query 17
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT transform_keys(MAP(ARRAY[1, 2, 3], ARRAY[10, 20, 0]),
                      (k, v) -> CASE WHEN k < 3 THEN 1 ELSE 1 / v END);

-- query 18
-- @skip_result_check=true
CREATE TABLE ${case_db}.b7c_wide (
    id INTEGER,
    a ARRAY(INTEGER),
    b ARRAY(INTEGER),
    c ARRAY(INTEGER),
    d ARRAY(INTEGER)
) WITH (format_version = 3);

-- query 19
-- @skip_result_check=true
INSERT INTO ${case_db}.b7c_wide VALUES
    ROW(1, flatten(repeat(ARRAY[1, 2], 10000)),
        concat(ARRAY[1], repeat(-1, 19999)), CAST(NULL AS ARRAY(INTEGER)),
        concat(ARRAY[2], repeat(-1, 19999))),
    ROW(2, flatten(repeat(ARRAY[2, 1], 10000)),
        CAST(NULL AS ARRAY(INTEGER)), concat(ARRAY[2], repeat(-1, 19999)),
        concat(ARRAY[1], repeat(-1, 19999))),
    ROW(3, repeat(1, 20000), concat(ARRAY[1], repeat(2, 19999)),
        concat(ARRAY[-1, 1], repeat(0, 20000)), CAST(NULL AS ARRAY(INTEGER)));

-- query 20
SELECT id, cardinality(filter(a, x -> contains(b, x))) AS retained,
       any_match(c, x -> 1 / x > 0) AS match_before_tail_error
FROM ${case_db}.b7c_wide WHERE id = 3;

-- query 21
WITH filtered_rows AS (
    SELECT id, a, filter(a, x -> contains(COALESCE(IF(x = 1, b, c), d), x)) AS kept
    FROM ${case_db}.b7c_wide WHERE id IN (1, 2)
)
SELECT id, cardinality(kept) AS retained, kept[1] AS first_item, kept[2] AS second_item,
       all_match(zip(a, kept), pair -> pair[1] = pair[2]) AS same_order
FROM filtered_rows ORDER BY id;

-- query 22
WITH sorted_rows AS (
    SELECT array_sort(
        zip(a, concat(repeat(1, 5000), repeat(2, 5000), repeat(3, 5000), repeat(4, 5000))),
        (x, y) -> IF(x[1] < y[1], -1, IF(x[1] = y[1], 0, 1))) AS sorted_items
    FROM ${case_db}.b7c_wide WHERE id = 1
), expected_tags AS (
    SELECT concat(repeat(1, 2500), repeat(2, 2500), repeat(3, 2500), repeat(4, 2500)) AS tags
)
SELECT cardinality(sorted_items) AS sorted_count,
       all_match(
           zip(sorted_items, concat(repeat(1, 10000), repeat(2, 10000)), concat(tags, tags)),
           entry -> entry[1][1] = entry[2] AND entry[1][2] = entry[3]) AS stable_order
FROM sorted_rows CROSS JOIN expected_tags;

-- query 23
SELECT none_match(ARRAY[NULL, 2], x -> x > 2) AS unknown_result,
       none_match(ARRAY[2, 0], x -> 4 / x > 1) AS stopped,
       none_match(CAST(ARRAY[] AS ARRAY(INTEGER)), x -> x > 0) AS empty_result,
       none_match(ARRAY[1, 2], x -> x > 2) AS no_match,
       array_first(ARRAY[NULL, 2]) AS head,
       array_first(ARRAY[NULL, 2], x -> x = 2) AS first_true,
       array_first(ARRAY[NULL, 0], x -> x IS NULL OR 1 / x = 1) AS null_hit,
       zip_with(ARRAY[1], ARRAY[2], (x, y) -> x + y + (3 + 4)) AS folded_body;

-- query 24
SELECT id, array_first(a) AS head, array_first(a, x -> x > id) AS first_above,
       none_match(a, x -> x = id) AS absent,
       zip_with(a, ARRAY[cutoff], (x, y) -> x + coalesce(y, 0) + id) AS padded,
       zip_with(ARRAY[id], a, (x, y) -> coalesce(x, cutoff) + y) AS reversed_pair,
       zip_with(a, labels, (x, y) -> IF(x = id, y, NULL)) AS mixed
FROM ${case_db}.b7c_small ORDER BY id;

-- query 25
SELECT id, map_zip_with(MAP(ARRAY[1,2], ARRAY[cutoff, NULL]),
                        MAP(ARRAY[2,3], ARRAY[cutoff, 1]),
                        (k,l,r) -> k + id + coalesce(l, 0) + coalesce(r, 0)) AS merged,
       map_zip_with(MAP(ARRAY[1], ARRAY[cutoff]),
                    MAP(ARRAY[BIGINT '1'], ARRAY[CAST(NULL AS VARCHAR)]),
                    (k,l,r) -> coalesce(l,0) + coalesce(length(r),0)) AS common_key
FROM ${case_db}.b7c_small ORDER BY id;

-- query 26
-- @skip_result_check=true
CREATE TABLE ${case_db}.b7c_pairs (id INTEGER, a ARRAY(INTEGER), d INTEGER) WITH (format_version = 3);

-- query 27
-- @skip_result_check=true
INSERT INTO ${case_db}.b7c_pairs VALUES
    ROW(1, CAST(NULL AS ARRAY(INTEGER)), 0),
    ROW(2, CAST(ARRAY[] AS ARRAY(INTEGER)), 0),
    ROW(3, ARRAY[1], 1);

-- query 28
SELECT id, TRY(zip_with(a, ARRAY[1 / d], (x,y) -> x + y)) AS zipped,
       TRY(map_zip_with(MAP(a, a), MAP(ARRAY[1], ARRAY[1 / d]), (k,l,r) -> l + r)) AS merged
FROM ${case_db}.b7c_pairs ORDER BY id;

-- query 29
SELECT zip_with(a, ARRAY[1 / d], (x,y) -> x + y) AS zipped,
       map_zip_with(MAP(a, a), MAP(ARRAY[1], ARRAY[1 / d]), (k,l,r) -> l + r) AS merged
FROM ${case_db}.b7c_pairs WHERE id = 1;

-- query 30
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT zip_with(a, ARRAY[1 / d], (x,y) -> x + y) FROM ${case_db}.b7c_pairs WHERE id = 2;

-- query 31
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT map_zip_with(MAP(a, a), MAP(ARRAY[1], ARRAY[1 / d]), (k,l,r) -> l + r) FROM ${case_db}.b7c_pairs WHERE id = 2;

-- query 32
SELECT id, TRY(none_match(a, x -> 1 / x > 0)) AS outer_try,
       none_match(a, x -> TRY(1 / x) > 0) AS inner_try,
       TRY(array_first(a, x -> 1 / x > 0)) AS first_outer,
       array_first(a, x -> TRY(1 / x) > 0) AS first_inner,
       TRY(zip_with(a, a, (x,y) -> y / x)) AS zip_outer,
       zip_with(a, a, (x,y) -> TRY(y / x)) AS zip_inner,
       TRY(map_zip_with(MAP(a,a), MAP(a,a), (k,l,r) -> l / r)) AS map_outer,
       map_zip_with(MAP(a,a), MAP(a,a), (k,l,r) -> TRY(l / r)) AS map_inner
FROM ${case_db}.b7c_small ORDER BY id;

-- query 33
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT map_zip_with(MAP(ARRAY['a'], ARRAY[cutoff]), MAP(ARRAY['b'], ARRAY[id]),
                    (k,l,r) -> IF(k = 'a', l / coalesce(r, 0), CAST(k AS INTEGER)))
FROM ${case_db}.b7c_small;

-- query 34
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT map_zip_with(MAP(ARRAY['a'], ARRAY[cutoff]), MAP(ARRAY['b'], ARRAY[id]),
                    (k,l,r) -> IF(k = 'a', l, CAST(k AS INTEGER)))
FROM ${case_db}.b7c_small;

-- query 35
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
WITH t AS (
    SELECT map_from_entries(ARRAY[ROW(ARRAY[id, NULL], 2)]) AS m,
           map_from_entries(ARRAY[ROW(ARRAY[0], 1), ROW(ARRAY[id, NULL], 2)]) AS two_keys
    FROM ${case_db}.b7c_small WHERE id = 1
)
SELECT cardinality(map_zip_with(m, m, (k,l,r) -> l + r)) FROM t;

-- query 36
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
WITH t AS (
    SELECT map_from_entries(ARRAY[ROW(ARRAY[id, NULL], 2)]) AS m,
           map_from_entries(ARRAY[ROW(ARRAY[0], 1), ROW(ARRAY[id, NULL], 2)]) AS two_keys
    FROM ${case_db}.b7c_small WHERE id = 1
)
SELECT cardinality(TRY(map_zip_with(m, m, (k,l,r) -> l + r))) FROM t;

-- query 37
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
WITH t AS (
    SELECT map_from_entries(ARRAY[ROW(ARRAY[id, NULL], 2)]) AS m,
           map_from_entries(ARRAY[ROW(ARRAY[0], 1), ROW(ARRAY[id, NULL], 2)]) AS two_keys
    FROM ${case_db}.b7c_small WHERE id = 1
)
SELECT cardinality(map_zip_with(two_keys, m, (k,l,r) -> l)) FROM t;

-- query 38
WITH t AS (
    SELECT map_from_entries(ARRAY[ROW(ARRAY[id, NULL], 2)]) AS m,
           map_from_entries(ARRAY[ROW(ARRAY[0], 1), ROW(ARRAY[id, NULL], 2)]) AS two_keys
    FROM ${case_db}.b7c_small WHERE id = 1
)
SELECT map_values(map_zip_with(m, CAST(map() AS MAP(ARRAY(INTEGER), INTEGER)), (k,l,r) -> l)) AS kept,
       TRY(map_values(map_zip_with(two_keys, m, (k,l,r) -> 1 / (l - 1)))) AS stopped FROM t;

-- query 39
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
WITH t AS (
    SELECT map_from_entries(ARRAY[ROW(ARRAY[id, NULL], 2)]) AS m,
           map_from_entries(ARRAY[ROW(ARRAY[0], 1), ROW(ARRAY[id, NULL], 2)]) AS two_keys
    FROM ${case_db}.b7c_small WHERE id = 1
)
SELECT map_values(map_zip_with(two_keys, m, (k,l,r) -> 1 / (l - 1))) FROM t;

-- query 40
WITH input AS (
    SELECT id, CAST(id AS JSON) AS k, CAST(id + 1 AS JSON) AS j
    FROM ${case_db}.b7c_small
), pairs AS (
    SELECT id, k, j,
           map_zip_with(map_from_entries(ARRAY[ROW(k, 2)]), map_from_entries(ARRAY[ROW(k, 3)]), (key,l,r) -> l+r) AS hit,
           map_zip_with(map_from_entries(ARRAY[ROW(k, 2)]), map_from_entries(ARRAY[ROW(j, 3)]), (key,l,r) -> coalesce(l,0)+coalesce(r,0)) AS disjoint
    FROM input
)
SELECT id, hit[k] AS both_values, element_at(disjoint,k) AS left_value, disjoint[j] AS right_value
FROM pairs ORDER BY id;

-- query 41
WITH input AS (
    SELECT id, CAST(id AS VARIANT) AS k, CAST(id + 1 AS VARIANT) AS j
    FROM ${case_db}.b7c_small
), pairs AS (
    SELECT id, k, j,
           map_zip_with(map_from_entries(ARRAY[ROW(k, 2)]), map_from_entries(ARRAY[ROW(k, 3)]), (key,l,r) -> l+r) AS hit,
           map_zip_with(map_from_entries(ARRAY[ROW(k, 2)]), map_from_entries(ARRAY[ROW(j, 3)]), (key,l,r) -> coalesce(l,0)+coalesce(r,0)) AS disjoint
    FROM input
)
SELECT id, hit[k] AS both_values, element_at(disjoint,k) AS left_value, disjoint[j] AS right_value
FROM pairs ORDER BY id;

-- query 42
WITH input AS (
    SELECT id, ARRAY[CAST(id AS JSON)] AS k, ARRAY[CAST(id + 1 AS JSON)] AS j
    FROM ${case_db}.b7c_small
), pairs AS (
    SELECT id, k, j,
           map_zip_with(map_from_entries(ARRAY[ROW(k, 2)]), map_from_entries(ARRAY[ROW(k, 3)]), (key,l,r) -> l+r) AS hit,
           map_zip_with(map_from_entries(ARRAY[ROW(k, 2)]), map_from_entries(ARRAY[ROW(j, 3)]), (key,l,r) -> coalesce(l,0)+coalesce(r,0)) AS disjoint
    FROM input
)
SELECT id, hit[k] AS both_values, element_at(disjoint,k) AS left_value, disjoint[j] AS right_value
FROM pairs ORDER BY id;

-- query 43
WITH input AS (
    SELECT id, ARRAY[CAST(id AS VARIANT)] AS k, ARRAY[CAST(id + 1 AS VARIANT)] AS j
    FROM ${case_db}.b7c_small
), pairs AS (
    SELECT id, k, j,
           map_zip_with(map_from_entries(ARRAY[ROW(k, 2)]), map_from_entries(ARRAY[ROW(k, 3)]), (key,l,r) -> l+r) AS hit,
           map_zip_with(map_from_entries(ARRAY[ROW(k, 2)]), map_from_entries(ARRAY[ROW(j, 3)]), (key,l,r) -> coalesce(l,0)+coalesce(r,0)) AS disjoint
    FROM input
)
SELECT id, hit[k] AS both_values, element_at(disjoint,k) AS left_value, disjoint[j] AS right_value
FROM pairs ORDER BY id;

-- query 44
WITH input AS (
    SELECT id, ROW(CAST(id AS JSON), CAST(id AS VARIANT)) AS k, ROW(CAST(id + 1 AS JSON), CAST(id + 1 AS VARIANT)) AS j
    FROM ${case_db}.b7c_small
), pairs AS (
    SELECT id, k, j,
           map_zip_with(map_from_entries(ARRAY[ROW(k, 2)]), map_from_entries(ARRAY[ROW(k, 3)]), (key,l,r) -> l+r) AS hit,
           map_zip_with(map_from_entries(ARRAY[ROW(k, 2)]), map_from_entries(ARRAY[ROW(j, 3)]), (key,l,r) -> coalesce(l,0)+coalesce(r,0)) AS disjoint
    FROM input
)
SELECT id, hit[k] AS both_values, element_at(disjoint,k) AS left_value, disjoint[j] AS right_value
FROM pairs ORDER BY id;

-- query 45
SELECT id, zip_with(ARRAY[1/d], CAST(NULL AS ARRAY(INTEGER)), (x,y) -> x+y) AS zipped,
       map_zip_with(MAP(ARRAY[1], ARRAY[1/d]), CAST(NULL AS MAP(INTEGER, INTEGER)), (k,l,r) -> l+r) AS merged
FROM ${case_db}.b7c_pairs ORDER BY id;

-- query 46
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT zip_with(ARRAY[1/d], a, (x,y) -> x+y) FROM ${case_db}.b7c_pairs WHERE id = 1;

-- query 47
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT map_zip_with(MAP(ARRAY[1], ARRAY[1/d]), MAP(a,a), (k,l,r) -> l+r) FROM ${case_db}.b7c_pairs WHERE id = 1;

-- query 48
SELECT cardinality(map_zip_with(
    map_from_entries(ARRAY[ROW(ARRAY[id], 2)]),
    map_from_entries(ARRAY[ROW(ARRAY[CAST(NULL AS INTEGER)], 3)]),
    (k,l,r) -> coalesce(l,0) + coalesce(r,0))) AS key_count
FROM ${case_db}.b7c_pairs WHERE id = 1;

-- query 49
SELECT TRY(cardinality(map_zip_with(
    map_from_entries(ARRAY[ROW(ARRAY[id], 2)]),
    map_from_entries(ARRAY[ROW(ARRAY[CAST(NULL AS INTEGER)], 3)]),
    (k,l,r) -> coalesce(l,0) + coalesce(r,0)))) AS key_count
FROM ${case_db}.b7c_pairs WHERE id = 1;

-- query 50
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT cardinality(map_zip_with(
    map_from_entries(ARRAY[ROW(ARRAY[id], 2)]),
    map_from_entries(ARRAY[ROW(ARRAY[CAST(NULL AS INTEGER)], 3)]),
    (k,l,r) -> coalesce(l,0) + coalesce(r,0))) AS key_count
FROM ${case_db}.b7c_pairs WHERE id = 2;

-- query 51
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT TRY(cardinality(map_zip_with(
    map_from_entries(ARRAY[ROW(ARRAY[id], 2)]),
    map_from_entries(ARRAY[ROW(ARRAY[CAST(NULL AS INTEGER)], 3)]),
    (k,l,r) -> coalesce(l,0) + coalesce(r,0)))) AS key_count
FROM ${case_db}.b7c_pairs WHERE id = 2;

-- query 52
SELECT cardinality(map_zip_with(
    map_from_entries(ARRAY[ROW(map_from_entries(ARRAY[ROW(ARRAY[id], 0)]), 2)]),
    map_from_entries(ARRAY[ROW(map_from_entries(ARRAY[ROW(ARRAY[CAST(NULL AS INTEGER)], 0)]), 3)]),
    (k,l,r) -> coalesce(l,0) + coalesce(r,0))) AS key_count
FROM ${case_db}.b7c_pairs WHERE id = 1;

-- query 53
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT cardinality(map_zip_with(
    map_from_entries(ARRAY[ROW(map_from_entries(ARRAY[ROW(ARRAY[id], 0)]), 2)]),
    map_from_entries(ARRAY[ROW(map_from_entries(ARRAY[ROW(ARRAY[CAST(NULL AS INTEGER)], 0)]), 3)]),
    (k,l,r) -> coalesce(l,0) + coalesce(r,0))) AS key_count
FROM ${case_db}.b7c_pairs WHERE id = 2;

-- query 54
SELECT cardinality(map_zip_with(
    map_from_entries(ARRAY[ROW(ARRAY[id,1], 2)]),
    map_from_entries(ARRAY[ROW(ARRAY[CAST(NULL AS INTEGER),0], 3)]),
    (k,l,r) -> coalesce(l,0) + coalesce(r,0))) AS key_count
FROM ${case_db}.b7c_pairs WHERE id = 2;

-- query 55
SELECT map_zip_with(MAP(ARRAY[BIGINT '1'], ARRAY[CAST(NULL AS VARCHAR)]),
                    MAP(ARRAY[1], ARRAY[cutoff]), (k,l,r) -> coalesce(length(l),0) + r) AS reversed_key
FROM ${case_db}.b7c_small WHERE id = 1;

-- query 56
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT cardinality(map_zip_with(
    map_from_entries(ARRAY[ROW(ARRAY[CAST(JSON '1' AS JSON)], 2)]),
    map_from_entries(ARRAY[ROW(ARRAY[CAST(NULL AS JSON)], 3)]),
    (k,l,r) -> l)) AS key_count;

-- query 57
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT cardinality(map_zip_with(
    map_from_entries(ARRAY[ROW(ARRAY[CAST(JSON '2' AS JSON)], 2)]),
    map_from_entries(ARRAY[ROW(ARRAY[CAST(NULL AS JSON)], 3)]),
    (k,l,r) -> l)) AS key_count;

-- query 58
SELECT cardinality(map_zip_with(
    map_from_entries(ARRAY[ROW(ARRAY[CAST(CAST(1 AS VARIANT) AS VARIANT)], 2)]),
    map_from_entries(ARRAY[ROW(ARRAY[CAST(NULL AS VARIANT)], 3)]),
    (k,l,r) -> l)) AS key_count;

-- query 59
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT cardinality(map_zip_with(
    map_from_entries(ARRAY[ROW(ARRAY[CAST(CAST(2 AS VARIANT) AS VARIANT)], 2)]),
    map_from_entries(ARRAY[ROW(ARRAY[CAST(NULL AS VARIANT)], 3)]),
    (k,l,r) -> l)) AS key_count;

-- query 60
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT cardinality(map_zip_with(
    map_from_entries(ARRAY[ROW(ARRAY[CAST(1e0 AS DOUBLE)], 2)]),
    map_from_entries(ARRAY[ROW(ARRAY[CAST(NULL AS DOUBLE)], 3)]),
    (k,l,r) -> l)) AS key_count;

-- query 61
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT cardinality(map_zip_with(
    map_from_entries(ARRAY[ROW(ARRAY[CAST(2e0 AS DOUBLE)], 2)]),
    map_from_entries(ARRAY[ROW(ARRAY[CAST(NULL AS DOUBLE)], 3)]),
    (k,l,r) -> l)) AS key_count;

-- query 62
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT cardinality(map_zip_with(
    map_from_entries(ARRAY[ROW(ARRAY[CAST('a' AS VARCHAR)], 2)]),
    map_from_entries(ARRAY[ROW(ARRAY[CAST(NULL AS VARCHAR)], 3)]),
    (k,l,r) -> l)) AS key_count;

-- query 63
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT cardinality(map_zip_with(
    map_from_entries(ARRAY[ROW(ARRAY[CAST('b' AS VARCHAR)], 2)]),
    map_from_entries(ARRAY[ROW(ARRAY[CAST(NULL AS VARCHAR)], 3)]),
    (k,l,r) -> l)) AS key_count;

-- query 64
SELECT cardinality(map_zip_with(
    map_from_entries(ARRAY[ROW(ARRAY[CAST(1 AS DECIMAL(25,0))], 2)]),
    map_from_entries(ARRAY[ROW(ARRAY[CAST(NULL AS DECIMAL(25,0))], 3)]),
    (k,l,r) -> l)) AS key_count;

-- query 65
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT cardinality(map_zip_with(
    map_from_entries(ARRAY[ROW(ARRAY[CAST(2 AS DECIMAL(25,0))], 2)]),
    map_from_entries(ARRAY[ROW(ARRAY[CAST(NULL AS DECIMAL(25,0))], 3)]),
    (k,l,r) -> l)) AS key_count;

-- query 66
SELECT reduce(ARRAY[1,NULL,2], CAST(NULL AS INTEGER), (s,v) -> coalesce(s,0) + coalesce(v,10), s -> CAST(s AS VARCHAR)) AS text_state,
       reduce(ARRAY['b','a','c'], CAST('' AS VARCHAR), (s,x) -> concat(s,x), s -> s) AS ordered_text,
       reduce(ARRAY[1,2,3], 0, (s,x) -> s*(4+6)+x, s -> s+(1+2)) AS folded_parts;

-- query 67
SELECT reduce(CAST(ARRAY[] AS ARRAY(INTEGER)), CAST(NULL AS INTEGER), (s,x) -> s+x, s -> coalesce(s,7)) AS finalized,
       reduce(CAST(NULL AS ARRAY(INTEGER)), 1/0, (s,x) -> s+x, s -> s) AS skipped,
       reduce(CAST(ARRAY[] AS ARRAY(INTEGER)), 7, (s,x) -> s+(1/0), s -> s) AS unvisited;

-- query 68
SELECT reduce(ARRAY[123456789012345,NULL,54321], 0, (s,x) -> s+coalesce(x,0), s -> s) AS widened,
       reduce(ARRAY[5,6,10,20], CAST(ROW(0.0E0,0) AS ROW(sum DOUBLE, count INTEGER)),
              (s,x) -> CAST(ROW(x+s[1],s[2]+1) AS ROW(sum DOUBLE, count INTEGER)), s -> s[1]/s[2]) AS mean_value,
       reduce(ARRAY[ARRAY[1,2],ARRAY[3,4],ARRAY[5,NULL,7]], CAST(ARRAY[] AS ARRAY(INTEGER)),
              (s,x) -> concat(s,x), s -> s) AS combined;

-- query 69
SELECT id, reduce(a, 0, (s,x) -> s*cutoff+x, s -> s+id) AS captured,
       transform(groups_input, g -> reduce(g, 0, (s,x) -> s+x, s -> s+cardinality(g))) AS nested_values,
       reduce(a, 0, (s,x) -> s+x+cutoff, s -> s+cutoff) AS shared_capture
FROM ${case_db}.b7c_small ORDER BY id;

-- query 70
SELECT id, TRY(reduce(a, 1/d, (s,x) -> s+x, s -> coalesce(s,7))) AS guarded_seed
FROM (VALUES (1, CAST(NULL AS ARRAY(INTEGER)), 0), (2, CAST(ARRAY[] AS ARRAY(INTEGER)), 0),
             (3, ARRAY[2], 1), (4, CAST(ARRAY[] AS ARRAY(INTEGER)), NULL)) AS t(id,a,d)
ORDER BY id;

-- query 71
SELECT TRY(reduce(ARRAY[1,0,2], 1, (s,x) -> s/x, s -> s)) AS failed_update,
       TRY(reduce(CAST(ARRAY[] AS ARRAY(INTEGER)), 1, (s,x) -> s+x, s -> s/0)) AS failed_result,
       reduce(ARRAY[1,0,2], 4, (s,x) -> TRY(coalesce(s,8)/x), s -> s) AS recovered;

-- query 72
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT reduce(CAST(ARRAY[] AS ARRAY(INTEGER)), 1/0, (s,x) -> s+x, s -> s);

-- query 73
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT reduce(ARRAY[1,0,2], 1, (s,x) -> s/x, s -> s);

-- query 74
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT reduce(CAST(ARRAY[] AS ARRAY(INTEGER)), 1, (s,x) -> s+x, s -> s/0);

-- query 75
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT reduce(ARRAY[1,NULL,2], 0, (s,x) -> CAST(s+x AS TINYINT), s -> s);

-- query 76
-- @skip_result_check=true
INSERT INTO ${case_db}.b7c_small VALUES
    ROW(3, ARRAY[1, 2, 3], ARRAY[ARRAY[1, 2]], ARRAY['b', 'a', 'c'], 10);

-- query 77
SELECT reduce(a, 0, (s,x) -> s*(4+6)+x, s -> s+(1+2)) AS folded_column,
       reduce(labels, CAST('' AS VARCHAR), (s,x) -> concat(s,x), s -> s) AS ordered_column,
       reduce(groups_input[1], 0, (s,x) -> s*cutoff+x, s -> s+id) AS same_type_captures
FROM ${case_db}.b7c_small WHERE id=3;

-- query 78
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT reduce(ARRAY[1], 7, (s,v) -> s+(1/0), s -> s);

-- query 79
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.b7c_small;
DROP TABLE IF EXISTS ${case_db}.b7c_wide;
DROP TABLE IF EXISTS ${case_db}.b7c_pairs;
