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
-- Filter before ranking. A second quote at 10:05 would otherwise win.
WITH trades(trade_time, symbol) AS (
    VALUES (TIME '10:03:00', 'A'), (TIME '10:07:00', 'A')
), quotes(quote_time, symbol, price) AS (
    VALUES (TIME '10:00:00', 'A', 100), (TIME '10:05:00', 'A', 105),
           (TIME '10:10:00', 'A', 110)
)
SELECT t.trade_time, q.price
FROM trades t
LEFT JOIN NEAREST (
    FROM quotes q
    WHERE q.symbol = t.symbol AND q.price IN (SELECT 100)
    MATCH q.quote_time <= t.trade_time
) ON TRUE
ORDER BY t.trade_time;

-- query 2
-- The local alias hides the candidate inside the subquery.
WITH trades(trade_time, symbol) AS (
    VALUES (TIME '10:03:00', 'A'), (TIME '10:07:00', 'A')
), quotes(quote_time, symbol, price) AS (
    VALUES (TIME '10:00:00', 'A', 100), (TIME '10:05:00', 'A', 105),
           (TIME '10:10:00', 'A', 110)
)
SELECT t.trade_time, q.price
FROM trades t
LEFT JOIN NEAREST (
    FROM quotes q
    WHERE q.symbol = t.symbol AND q.price IN (SELECT q.price FROM (VALUES 100) q(price))
    MATCH q.quote_time <= t.trade_time
) ON TRUE
ORDER BY t.trade_time;

-- query 3
-- @expect_trino_error=UNSUPPORTED_SUBQUERY,USER_ERROR
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE q.k IN (SELECT t.k) MATCH q.k <= t.k) ON TRUE ORDER BY 1;

-- query 4
-- @expect_trino_error=UNSUPPORTED_SUBQUERY,USER_ERROR
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE TRUE MATCH q.k <= (SELECT t.k)) ON TRUE ORDER BY 1;

-- query 5
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE q.k IN (SELECT q.k) MATCH q.k <= t.k) ON TRUE ORDER BY 1;

-- query 6
-- Check captures even in a query that will return no rows.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE q.k IN (SELECT q.k WHERE FALSE) MATCH q.k <= t.k) ON TRUE ORDER BY 1;

-- query 7
-- @skip_trino=Trino 484 accepts this scalar capture. NEAREST here excludes correlated candidate subqueries.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE q.k = (SELECT q.k) MATCH q.k <= t.k) ON TRUE ORDER BY 1;

-- query 8
-- @skip_trino=Trino 484 decorrelates this filter. NEAREST here excludes correlated candidate subqueries.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE q.k IN (SELECT v FROM (VALUES 1,2) y(v) WHERE v=q.k) MATCH q.k <= t.k) ON TRUE ORDER BY 1;

-- query 9
-- @skip_trino=Trino 484 evaluates this correlated scalar in MATCH. NEAREST here accepts independent subqueries.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE TRUE MATCH q.k+(SELECT q.k)<=t.k) ON TRUE ORDER BY 1;

-- query 10
-- The probe reads t.k even though the subquery body is independent.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE TRUE MATCH q.k + IF(t.k IN (SELECT 1),0,1) <= 3) ON TRUE ORDER BY 1;

-- query 11
-- The probe supplies the entire candidate dependency. The keys for quotes 1 and 2 are 2 and 1.
-- @skip_trino=Trino 484 fails internally when planning this IN predicate inside the ranking key.
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE TRUE MATCH IF(q.k IN (SELECT 1),2,1) <= t.k) ON TRUE ORDER BY 1;

-- query 12
-- A false left-side mark cannot remove a trade.
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE t.k IN (SELECT 1) MATCH q.k <= t.k) ON TRUE ORDER BY 1;

-- query 13
-- The constant nested in the probe belongs with the right input.
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE q.k + (SELECT 0) IN (SELECT 1) MATCH q.k <= t.k) ON TRUE ORDER BY 1;

-- query 14
-- The two singletons admit only (1,1). Preserve the trade with no eligible quotes.
-- @skip_trino=Trino 484 fails internally when both side-local predicates occur in this WHERE.
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE t.k IN (SELECT 1) AND q.k IN (SELECT 1) MATCH q.k <= t.k) ON TRUE ORDER BY 1;

-- query 15
-- @skip_trino=Trino 484 fails internally with two independent marks in the same WHERE.
SELECT t.k, q.k FROM (VALUES 1,3) t(k) INNER JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE t.k IN (SELECT 1) AND q.k IN (SELECT 1) MATCH q.k <= t.k) ON TRUE ORDER BY 1;

-- query 16
-- @skip_trino=Trino 484 fails internally on this two-sided probe. An outer join cannot plan a mark requiring both sides.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE t.k + q.k IN (SELECT 2) MATCH q.k <= t.k) ON TRUE ORDER BY 1;

-- query 17
-- Only (1,1) sums to 2. The inner join can check the combined row before ranking.
-- @skip_trino=Trino 484 fails internally when the probe depends on a pair of inputs.
SELECT t.k, q.k FROM (VALUES 1,3) t(k) INNER JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE t.k + q.k IN (SELECT 2) MATCH q.k <= t.k) ON TRUE ORDER BY 1;

-- query 18
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE TRUE MATCH q.k <= (SELECT 1)) ON TRUE ORDER BY 1;

-- query 19
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE TRUE MATCH q.k + (SELECT 1) <= t.k) ON TRUE ORDER BY 1;

-- query 20
-- The ranking limit does not imply a singleton scalar result.
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE TRUE MATCH q.k <= (VALUES 1,2)) ON TRUE ORDER BY 1;

-- query 21
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 5,6) q(k) WHERE TRUE MATCH q.k <= (VALUES 1,2)) ON TRUE ORDER BY 1;

-- query 22
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (SELECT 1 WHERE FALSE) q(k) WHERE TRUE MATCH q.k <= (VALUES 1,2)) ON TRUE ORDER BY 1;

-- query 23
-- The same scalar occurrence supplies both eligibility and ordering.
-- @expect_trino_error=SUBQUERY_MULTIPLE_ROWS,USER_ERROR
SELECT t.k, q.k FROM (VALUES 0) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE TRUE MATCH q.k + (VALUES 1,2) <= t.k) ON TRUE ORDER BY 1;

-- query 24
SELECT t.k, q.k FROM (VALUES 0) t(k) LEFT JOIN NEAREST (FROM (SELECT 1 WHERE FALSE) q(k) WHERE TRUE MATCH q.k + (VALUES 1,2) <= t.k) ON TRUE ORDER BY 1;

-- query 25
-- Padding the right input turns its hidden scalar outputs into NULL. Literals remain unchanged.
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT t.k, q.k FROM (VALUES 0) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE TRUE MATCH coalesce(q.k,1/0) <= t.k) ON TRUE ORDER BY 1;

-- query 26
SELECT t.k, q.k FROM (VALUES 0) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE TRUE MATCH coalesce(q.k,1/(SELECT 0)) <= t.k) ON TRUE ORDER BY 1;

-- query 27
SELECT t.k, q.k FROM (VALUES 0) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE TRUE MATCH coalesce(q.k,1/2) <= t.k) ON TRUE ORDER BY 1;

-- query 28
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT t.k, q.k FROM (VALUES 0) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE TRUE MATCH coalesce(q.k,1/coalesce((SELECT 2),0)) <= t.k) ON TRUE ORDER BY 1;

-- query 29
-- Quantified eligibility excludes 105 before ranking and preserves the unmatched B trade.
WITH trades(ts, symbol) AS (
    VALUES (TIME '10:03:00', 'A'), (TIME '10:07:00', 'A'),
           (TIME '10:08:00', 'B')
), quotes(ts, symbol, price) AS (
    VALUES (TIME '10:00:00', 'A', 100), (TIME '10:05:00', 'A', 105),
           (TIME '10:00:00', 'B', 110)
)
SELECT t.ts, q.ts AS quote_ts, q.price
FROM trades t
LEFT JOIN NEAREST (
    FROM quotes q
    WHERE q.symbol = t.symbol AND q.price <= ALL (SELECT 100)
    MATCH q.ts <= t.ts
) ON TRUE
ORDER BY t.ts;

-- query 30
WITH trades(ts, symbol) AS (
    VALUES (TIME '10:03:00', 'A'), (TIME '10:07:00', 'A'),
           (TIME '10:08:00', 'B')
), quotes(ts, symbol, price) AS (
    VALUES (TIME '10:00:00', 'A', 100), (TIME '10:05:00', 'A', 105),
           (TIME '10:00:00', 'B', 110)
)
SELECT t.ts, q.ts AS quote_ts, q.price
FROM trades t
LEFT JOIN NEAREST (
    FROM quotes q
    WHERE q.symbol = t.symbol AND q.price <= ALL (SELECT 100 WHERE FALSE)
    MATCH q.ts <= t.ts
) ON TRUE
ORDER BY t.ts;

-- query 31
WITH trades(ts, symbol) AS (
    VALUES (TIME '10:03:00', 'A'), (TIME '10:07:00', 'A'),
           (TIME '10:08:00', 'B')
), quotes(ts, symbol, price) AS (
    VALUES (TIME '10:00:00', 'A', 100), (TIME '10:05:00', 'A', 105),
           (TIME '10:00:00', 'B', 110)
)
SELECT t.ts, q.ts AS quote_ts, q.price
FROM trades t
LEFT JOIN NEAREST (
    FROM quotes q
    WHERE q.symbol = t.symbol AND q.price <= ALL (VALUES 100, CAST(NULL AS INTEGER))
    MATCH q.ts <= t.ts
) ON TRUE
ORDER BY t.ts;

-- query 32
WITH trades(symbol, ts) AS (
    VALUES ('A', TIMESTAMP '2020-01-01 00:00:02'), ('A', TIMESTAMP '2020-01-01 00:00:04')
), quotes(symbol, ts, price) AS (
    VALUES ('A', TIMESTAMP '2020-01-01 00:00:01', 10), ('A', TIMESTAMP '2020-01-01 00:00:03', 11)
)
SELECT quotes.price
FROM trades
CROSS JOIN NEAREST (
    FROM quotes
    WHERE quotes.symbol = trades.symbol AND quotes.price <= ALL (SELECT 10)
    MATCH quotes.ts <= trades.ts
);

-- query 33
-- NaN distinguishes a direct filtering semi join rewritten to equality from a retained mark.
SELECT t.k, q.k FROM (VALUES (1,nan()),(2,0e0)) t(k,x) LEFT JOIN NEAREST (FROM (VALUES (1,nan()),(2,0e0)) q(k,x) WHERE q.x IN (SELECT nan()) MATCH q.k<=t.k) ON TRUE ORDER BY 1;

-- query 34
WITH SESSION rewrite_filtering_semi_join_to_inner_join = false SELECT t.k, q.k FROM (VALUES (1,nan()),(2,0e0)) t(k,x) LEFT JOIN NEAREST (FROM (VALUES (1,nan()),(2,0e0)) q(k,x) WHERE q.x IN (SELECT nan()) MATCH q.k<=t.k) ON TRUE ORDER BY 1;

-- query 35
-- OR FALSE safely reduces to the same filter.
SELECT t.k, q.k FROM (VALUES (1,nan()),(2,0e0)) t(k,x) LEFT JOIN NEAREST (FROM (VALUES (1,nan()),(2,0e0)) q(k,x) WHERE q.x IN (SELECT nan()) OR FALSE MATCH q.k<=t.k) ON TRUE ORDER BY 1;

-- query 36
WITH SESSION rewrite_filtering_semi_join_to_inner_join = false SELECT t.k, q.k FROM (VALUES (1,nan()),(2,0e0)) t(k,x) LEFT JOIN NEAREST (FROM (VALUES (1,nan()),(2,0e0)) q(k,x) WHERE q.x IN (SELECT nan()) OR FALSE MATCH q.k<=t.k) ON TRUE ORDER BY 1;

-- query 37
SELECT t.k, q.k FROM (VALUES (1,nan()),(2,0e0)) t(k,x) INNER JOIN NEAREST (FROM (VALUES (1,nan()),(2,0e0)) q(k,x) WHERE q.x IN (SELECT nan()) MATCH q.k <= t.k) ON TRUE ORDER BY 1;

-- query 38
WITH SESSION rewrite_filtering_semi_join_to_inner_join=false SELECT t.k, q.k FROM (VALUES (1,nan()),(2,0e0)) t(k,x) INNER JOIN NEAREST (FROM (VALUES (1,nan()),(2,0e0)) q(k,x) WHERE q.x IN (SELECT nan()) MATCH q.k <= t.k) ON TRUE ORDER BY 1;

-- query 39
SELECT t.k, q.k FROM (VALUES (1,nan()),(2,0e0)) t(k,x) LEFT JOIN NEAREST (FROM (VALUES (1,nan()),(2,0e0)) q(k,x) WHERE t.x IN (SELECT nan()) MATCH q.k <= t.k) ON TRUE ORDER BY 1;

-- query 40
WITH SESSION rewrite_filtering_semi_join_to_inner_join=false SELECT t.k, q.k FROM (VALUES (1,nan()),(2,0e0)) t(k,x) LEFT JOIN NEAREST (FROM (VALUES (1,nan()),(2,0e0)) q(k,x) WHERE t.x IN (SELECT nan()) MATCH q.k <= t.k) ON TRUE ORDER BY 1;

-- query 41
-- This disjunction still consumes the mark.
SELECT t.k, q.k FROM (VALUES (1,nan()),(2,0e0)) t(k,x) LEFT JOIN NEAREST (FROM (VALUES (1,nan()),(2,0e0)) q(k,x) WHERE q.x IN (SELECT nan()) OR q.k=2 MATCH q.k<=t.k) ON TRUE ORDER BY 1;

-- query 42
WITH SESSION rewrite_filtering_semi_join_to_inner_join = false SELECT t.k, q.k FROM (VALUES (1,nan()),(2,0e0)) t(k,x) LEFT JOIN NEAREST (FROM (VALUES (1,nan()),(2,0e0)) q(k,x) WHERE q.x IN (SELECT nan()) OR q.k=2 MATCH q.k<=t.k) ON TRUE ORDER BY 1;

-- query 43
-- The first field decides eligibility. Padding also makes the hidden EXISTS
-- result in the second field nullable before the ROW is built for ordering.
SELECT t.k, q.k
FROM (VALUES 0) t(k)
LEFT JOIN NEAREST (
    FROM (VALUES 1,2) q(k)
    MATCH ROW(q.k, EXISTS (SELECT 1)) <= ROW(t.k, TRUE)
) ON TRUE;

-- query 44
-- The quote key may feed both the filtering conjunction and MATCH.
SELECT t.k, q.k FROM (VALUES 1) t(k)
LEFT JOIN NEAREST (
    FROM (VALUES (1,nan())) q(k,x)
    WHERE (q.x IN (SELECT nan()) AND q.k = 1) OR FALSE
    MATCH q.k <= t.k
) ON TRUE;
