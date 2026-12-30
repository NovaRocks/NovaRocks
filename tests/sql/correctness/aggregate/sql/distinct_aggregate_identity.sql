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
-- DISTINCT aggregates compare complete values the way GROUP BY does. NULL
-- skips a row only when the whole argument is NULL. Every query filters or
-- mixes its calls so that repeated values reach the aggregates themselves.

-- query 1
SELECT count(DISTINCT (customer, coupon)) AS shorthand,
       count(DISTINCT ROW(customer, coupon)) AS combinations,
       count(DISTINCT ROW(customer, coupon))
           FILTER (WHERE customer IS NOT NULL AND coupon IS NOT NULL) AS complete,
       count(*) AS orders
FROM (VALUES (1, 1), (1, NULL), (NULL, NULL), (1, 1), (2, 1)) t(customer, coupon);

-- query 2
SELECT customer, count(DISTINCT ROW(customer, coupon)) FILTER (WHERE orders > 0) AS combinations,
       cardinality(array_agg(DISTINCT ROW(customer, coupon)) FILTER (WHERE orders > 0)) AS items
FROM (VALUES (1, 1, 1), (1, NULL, 1), (NULL, NULL, 1), (1, 1, 1), (2, 1, 1)) t(customer, coupon, orders)
GROUP BY customer
ORDER BY customer NULLS LAST;

-- query 3
-- One NULL ROW differs from a ROW of NULL fields, and only COUNT skips it.
WITH orders(id, r) AS (
    VALUES (1, ROW(1, 1)), (2, ROW(1, NULL)), (3, ROW(NULL, NULL)),
           (4, ROW(1, 1)), (5, ROW(2, 1)),
           (6, CAST(NULL AS ROW(integer, integer)))
)
SELECT count(DISTINCT r) AS n, cardinality(array_agg(DISTINCT r)) AS items,
       count(DISTINCT r) FILTER (WHERE id IN (1, 4)) AS repeated,
       cardinality(array_agg(DISTINCT r) FILTER (WHERE id IN (1, 4))) AS repeated_items,
       count(DISTINCT r) FILTER (WHERE id = 6) AS absent,
       array_agg(DISTINCT r) FILTER (WHERE id = 6) AS absent_items,
       count(DISTINCT r) FILTER (WHERE id > 6) AS none,
       array_agg(DISTINCT r) FILTER (WHERE id > 6) AS none_items
FROM orders;

-- query 4
WITH orders(id, r) AS (
    VALUES (1, ROW(1, 1)), (2, ROW(1, NULL)), (3, ROW(NULL, NULL)),
           (4, ROW(1, 1)), (5, ROW(2, 1)),
           (6, CAST(NULL AS ROW(integer, integer)))
)
SELECT count(DISTINCT r) AS n, count(DISTINCT ROW(r, id > 0)) AS nested,
       cardinality(array_agg(DISTINCT ROW(r, id > 0))) AS nested_items
FROM orders;

-- query 5
-- The same pairs in another order are one MAP. Swapped prices are not.
WITH prices(id, m) AS (
    VALUES (1, MAP(ARRAY[1, 2], ARRAY[3, 4])),
           (2, MAP(ARRAY[2, 1], ARRAY[4, 3])),
           (3, MAP(ARRAY[1, 2], ARRAY[4, 3]))
)
SELECT count(DISTINCT m) FILTER (WHERE id < 3) AS m1,
       cardinality(array_agg(DISTINCT m) FILTER (WHERE id < 3)) AS m2,
       count(DISTINCT ARRAY[m]) FILTER (WHERE id < 3) AS a1,
       cardinality(array_agg(DISTINCT ARRAY[m]) FILTER (WHERE id < 3)) AS a2,
       count(DISTINCT ROW(m)) FILTER (WHERE id < 3) AS r1,
       cardinality(array_agg(DISTINCT ROW(m)) FILTER (WHERE id < 3)) AS r2,
       count(DISTINCT m) AS all_m1, cardinality(array_agg(DISTINCT m)) AS all_m2,
       count(DISTINCT ARRAY[m]) AS all_a1, cardinality(array_agg(DISTINCT ARRAY[m])) AS all_a2,
       count(DISTINCT ROW(m)) AS all_r1, cardinality(array_agg(DISTINCT ROW(m))) AS all_r2
FROM prices;

-- query 6
-- Constructors and casts follow the same rule as columns.
SELECT count(DISTINCT MAP(ARRAY[k, 3 - k], ARRAY[k, 3 - k])) AS built,
       cardinality(array_agg(DISTINCT MAP(ARRAY[k, 3 - k], ARRAY[k, 3 - k]))) AS built_items,
       count(DISTINCT CAST(MAP(ARRAY[k, 3 - k], ARRAY[k, 3 - k]) AS MAP(BIGINT, VARCHAR))) AS casted,
       cardinality(array_agg(DISTINCT CAST(MAP(ARRAY[k, 3 - k], ARRAY[k, 3 - k]) AS MAP(BIGINT, VARCHAR)))) AS casted_items,
       count(DISTINCT ARRAY[k, 3 - k]) AS arrays,
       cardinality(array_agg(DISTINCT ARRAY[k, 3 - k])) AS array_items
FROM (VALUES 1, 2) t(k);

-- query 7
WITH typed(id, m) AS (
    VALUES (1, MAP(ARRAY[DECIMAL '1.10', DECIMAL '2.20'], ARRAY[nan(), NULL])),
           (2, MAP(ARRAY[DECIMAL '2.20', DECIMAL '1.10'], ARRAY[NULL, nan()])),
           (3, MAP(ARRAY[DECIMAL '1.10', DECIMAL '2.20'], ARRAY[NULL, nan()])),
           (4, MAP()), (5, MAP()), (6, NULL)
)
SELECT count(DISTINCT m) AS n, cardinality(array_agg(DISTINCT m)) AS items,
       count(DISTINCT MAP(ARRAY['x'], ARRAY[m])) AS nested,
       cardinality(array_agg(DISTINCT MAP(ARRAY['x'], ARRAY[m]))) AS nested_items
FROM typed;

-- query 8
-- One instant written in two zones is one key.
SELECT count(DISTINCT MAP(ARRAY[k], ARRAY[1])) AS maps, count(DISTINCT k) AS instants
FROM (VALUES (TIMESTAMP '2026-01-01 08:00:00 +08:00'),
             (TIMESTAMP '2026-01-01 00:00:00 UTC'),
             (TIMESTAMP '2026-01-01 00:00:00 +08:00')) t(k);

-- query 9
SELECT count(DISTINCT x) FILTER (WHERE keep_row) AS doubles,
       cardinality(array_agg(DISTINCT x) FILTER (WHERE keep_row)) AS double_items,
       cardinality(filter(array_agg(DISTINCT x) FILTER (WHERE keep_row), v -> is_nan(v))) AS nans,
       cardinality(filter(array_agg(DISTINCT x) FILTER (WHERE keep_row), v -> v = 0)) AS zeros,
       count(DISTINCT CAST(x AS REAL)) FILTER (WHERE keep_row) AS reals,
       cardinality(array_agg(DISTINCT CAST(x AS REAL)) FILTER (WHERE keep_row)) AS real_items,
       count(DISTINCT ROW(x, ARRAY[x])) FILTER (WHERE keep_row) AS nested,
       cardinality(array_agg(DISTINCT ROW(x, ARRAY[x])) FILTER (WHERE keep_row)) AS nested_items
FROM (VALUES (DOUBLE '0.0', true), (DOUBLE '-0.0', true),
             (nan(), true), (nan(), true), (DOUBLE '1.0', false)) t(x, keep_row);

-- query 10
SELECT array_agg(DISTINCT x ORDER BY x) AS ascending,
       array_agg(DISTINCT x ORDER BY x DESC) AS descending,
       array_agg(DISTINCT x ORDER BY x NULLS FIRST) AS nulls_first,
       array_agg(DISTINCT x ORDER BY x) FILTER (WHERE x > 1) AS filtered
FROM (VALUES DOUBLE '2.0', NULL, DOUBLE '1.0', DOUBLE '2.0', DOUBLE '3.0', NULL, DOUBLE '1.0') t(x);

-- query 11
SELECT count(DISTINCT u) AS n, cardinality(array_agg(DISTINCT u)) AS items,
       count(DISTINCT u) FILTER (WHERE id < 3) AS same,
       array_agg(DISTINCT u) FILTER (WHERE id < 3) AS same_items
FROM (VALUES (1, UUID '80000000-0000-0000-0000-000000000001'),
             (2, UUID '80000000-0000-0000-0000-000000000001'),
             (3, UUID '80000000-0000-0000-0000-000000000002'),
             (4, UUID '01000000-0000-0000-0000-000000000080')) t(id, u);

-- query 12
SELECT count(DISTINCT j) AS documents, cardinality(array_agg(DISTINCT j)) AS items
FROM (VALUES JSON '1', JSON '1.00', JSON 'null', CAST(NULL AS JSON), JSON '1') t(j);

-- query 13
-- CHAR ignores trailing blanks and VARCHAR keeps them.
SELECT count(DISTINCT CAST(x AS CHAR(3))) FILTER (WHERE id > 0) AS padded,
       count(DISTINCT CAST(x AS VARCHAR(3))) FILTER (WHERE id > 1) AS bounded,
       count(DISTINCT x) FILTER (WHERE id > 2) AS plain
FROM (VALUES (1, 'a'), (2, 'a '), (3, 'a'), (4, 'b'), (5, NULL), (6, '')) t(id, x);

-- query 14
-- @expect_trino_error=EXPRESSION_NOT_IN_DISTINCT,USER_ERROR
SELECT array_agg(DISTINCT x ORDER BY y) FROM (VALUES (1, 2), (1, 3)) t(x, y);
