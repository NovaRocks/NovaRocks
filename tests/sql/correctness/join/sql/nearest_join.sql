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
-- Rank the eligible quotes of each trade, including earlier trades for the same stock.
WITH trades(trade_time, symbol) AS (
    VALUES (TIME '10:03:00', 'A'), (TIME '10:07:00', 'A')
), quotes(quote_time, symbol, price) AS (
    VALUES (TIME '10:00:00', 'A', 100), (TIME '10:05:00', 'A', 105),
           (TIME '10:10:00', 'A', 110)
)
SELECT t.trade_time, q.price, typeof(t.trade_time) AS trade_type, typeof(q.price) AS price_type
FROM trades t
LEFT JOIN NEAREST (
    FROM quotes q
    WHERE q.symbol = t.symbol
    MATCH q.quote_time <= t.trade_time
) ON TRUE
ORDER BY t.trade_time;

-- query 2
WITH SESSION optimize_top_n_ranking=false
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
    WHERE q.symbol = t.symbol
    MATCH q.quote_time <= t.trade_time
) ON TRUE
ORDER BY t.trade_time;

-- query 3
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
    WHERE q.symbol = t.symbol
    MATCH t.trade_time >= q.quote_time
) ON TRUE
ORDER BY t.trade_time;

-- query 4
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
    WHERE q.symbol = t.symbol
    MATCH q.quote_time >= t.trade_time
) ON TRUE
ORDER BY t.trade_time;

-- query 5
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
    WHERE q.symbol = t.symbol
    MATCH q.quote_time <= TIME '10:04:00'
) ON TRUE
ORDER BY t.trade_time;

-- query 6
WITH trades(trade_time, symbol) AS (
    VALUES (TIME '10:03:00', 'A'), (TIME '10:05:00', 'A')
), quotes(quote_time, symbol, price) AS (
    VALUES (TIME '10:00:00', 'A', 100), (TIME '10:05:00', 'A', 105),
           (TIME '10:10:00', 'A', 110)
)
SELECT t.trade_time, q.price
FROM trades t
LEFT JOIN NEAREST (
    FROM quotes q
    WHERE q.symbol = t.symbol
    MATCH q.quote_time < t.trade_time
) ON TRUE
ORDER BY t.trade_time;

-- query 7
WITH trades(trade_time, symbol) AS (
    VALUES (TIME '10:03:00', 'A'), (TIME '10:05:00', 'A')
), quotes(quote_time, symbol, price) AS (
    VALUES (TIME '10:00:00', 'A', 100), (TIME '10:05:00', 'A', 105),
           (TIME '10:10:00', 'A', 110)
)
SELECT t.trade_time, q.price
FROM trades t
LEFT JOIN NEAREST (
    FROM quotes q
    WHERE q.symbol = t.symbol
    MATCH q.quote_time <= t.trade_time
) ON TRUE
ORDER BY t.trade_time;

-- query 8
WITH trades(trade_time, symbol) AS (
    VALUES (TIME '10:03:00', 'A'), (TIME '10:05:00', 'A')
), quotes(quote_time, symbol, price) AS (
    VALUES (TIME '10:00:00', 'A', 100), (TIME '10:05:00', 'A', 105),
           (TIME '10:10:00', 'A', 110)
)
SELECT t.trade_time, q.price
FROM trades t
LEFT JOIN NEAREST (
    FROM quotes q
    WHERE q.symbol = t.symbol
    MATCH q.quote_time > t.trade_time
) ON TRUE
ORDER BY t.trade_time;

-- query 9
WITH trades(trade_time, symbol) AS (
    VALUES (TIME '10:03:00', 'A'), (TIME '10:05:00', 'A')
), quotes(quote_time, symbol, price) AS (
    VALUES (TIME '10:00:00', 'A', 100), (TIME '10:05:00', 'A', 105),
           (TIME '10:10:00', 'A', 110)
)
SELECT t.trade_time, q.price
FROM trades t
LEFT JOIN NEAREST (
    FROM quotes q
    WHERE q.symbol = t.symbol
    MATCH q.quote_time >= t.trade_time
) ON TRUE
ORDER BY t.trade_time;

-- query 10
-- Two identical trades are two instances. The unmatched stock survives exactly once.
WITH trades(trade_time, symbol) AS (
    VALUES (TIME '10:03:00', 'A'), (TIME '10:07:00', 'A'), (TIME '10:07:00', 'A'), (TIME '10:08:00','B')
), quotes(quote_time, symbol, price) AS (
    VALUES (TIME '10:00:00', 'A', 100), (TIME '10:05:00', 'A', 105),
           (TIME '10:10:00', 'A', 110)
)
SELECT t.trade_time, q.price
FROM trades t
LEFT JOIN NEAREST (
    FROM quotes q
    WHERE q.symbol = t.symbol
    MATCH q.quote_time <= t.trade_time
) ON TRUE
ORDER BY t.trade_time;

-- query 11
WITH SESSION optimize_top_n_ranking=false
WITH trades(trade_time, symbol) AS (
    VALUES (TIME '10:03:00', 'A'), (TIME '10:07:00', 'A'), (TIME '10:07:00', 'A'), (TIME '10:08:00','B')
), quotes(quote_time, symbol, price) AS (
    VALUES (TIME '10:00:00', 'A', 100), (TIME '10:05:00', 'A', 105),
           (TIME '10:10:00', 'A', 110)
)
SELECT t.trade_time, q.price
FROM trades t
LEFT JOIN NEAREST (
    FROM quotes q
    WHERE q.symbol = t.symbol
    MATCH q.quote_time <= t.trade_time
) ON TRUE
ORDER BY t.trade_time;

-- query 12
-- Either tied quote is valid. Combining fields from different records is not.
SELECT t.id, count(*) AS winners,
       count_if((q.price=105 AND q.src='x') OR (q.price=106 AND q.src='y')) AS whole_rows
FROM (VALUES (1,7),(2,7)) t(id,ts)
LEFT JOIN NEAREST (
    FROM (VALUES (0,100,'z'),(5,105,'x'),(5,106,'y'),(10,110,'w')) q(ts,price,src)
    MATCH q.ts <= t.ts
) ON TRUE
GROUP BY t.id ORDER BY t.id;

-- query 13
WITH SESSION optimize_top_n_ranking=false
SELECT t.id, count(*) AS winners,
       count_if((q.price=105 AND q.src='x') OR (q.price=106 AND q.src='y')) AS whole_rows
FROM (VALUES (1,7),(2,7)) t(id,ts)
LEFT JOIN NEAREST (
    FROM (VALUES (0,100,'z'),(5,105,'x'),(5,106,'y'),(10,110,'w')) q(ts,price,src)
    MATCH q.ts <= t.ts
) ON TRUE
GROUP BY t.id ORDER BY t.id;

-- query 14
SELECT t.k, q.k FROM (VALUES 0,1,3,CAST(NULL AS INTEGER)) t(k), NEAREST (
    FROM (VALUES 1,2,CAST(NULL AS INTEGER)) q(k)
    MATCH q.k <= t.k
) ORDER BY 1;

-- query 15
SELECT t.k, q.k FROM (VALUES 0,1,3,CAST(NULL AS INTEGER)) t(k) CROSS JOIN NEAREST (
    FROM (VALUES 1,2,CAST(NULL AS INTEGER)) q(k)
    MATCH q.k <= t.k
) ORDER BY 1;

-- query 16
SELECT t.k, q.k FROM (VALUES 0,1,3,CAST(NULL AS INTEGER)) t(k) INNER JOIN NEAREST (
    FROM (VALUES 1,2,CAST(NULL AS INTEGER)) q(k)
    MATCH q.k <= t.k
) ON TRUE ORDER BY 1;

-- query 17
SELECT t.k, q.k FROM (VALUES 0,1,3,CAST(NULL AS INTEGER)) t(k) LEFT JOIN NEAREST (
    FROM (VALUES 1,2,CAST(NULL AS INTEGER)) q(k)
    MATCH q.k <= t.k
) ON (TRUE) ORDER BY 1;

-- query 18
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (SELECT 1 WHERE FALSE) q(k) WHERE TRUE MATCH q.k <= t.k) ON TRUE ORDER BY 1;

-- query 19
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE TRUE MATCH q.k <= CAST(NULL AS INTEGER)) ON TRUE ORDER BY 1;

-- query 20
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE NULL MATCH q.k <= t.k) ON TRUE ORDER BY 1;

-- query 21
-- Only visible columns survive the outer join.
SELECT * FROM (VALUES 3) t(trade_key) LEFT JOIN NEAREST (
    FROM (VALUES (CAST(NULL AS INTEGER),1),(CAST(NULL AS INTEGER),2)) q(quote_key,price)
    MATCH q.quote_key <= t.trade_key
) ON TRUE;

-- query 22
WITH trades(trade_time, symbol) AS (
    VALUES (TIME '10:03:00', 'A'), (TIME '10:07:00', 'A')
), quotes(quote_time, symbol, price) AS (
    VALUES (TIME '10:00:00', 'A', 100), (TIME '10:05:00', 'A', 105),
           (TIME '10:10:00', 'A', 110)
)
SELECT t.trade_time, best.px
FROM trades t
LEFT JOIN NEAREST (
    FROM quotes q
    WHERE q.symbol = t.symbol
    MATCH q.quote_time <= t.trade_time
) AS best(ts,sym,px) ON TRUE
ORDER BY t.trade_time;

-- query 23
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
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
    WHERE q.symbol = t.symbol
    MATCH q.quote_time <= t.trade_time
) AS best(ts,sym,px) ON TRUE
ORDER BY t.trade_time;

-- query 24
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (SELECT t.k) q(k) WHERE TRUE MATCH q.k <= t.k) ON TRUE ORDER BY 1;

-- query 25
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE k=1 MATCH q.k <= t.k) ON TRUE ORDER BY 1;

-- query 26
-- The local ROW field t.k shadows the outer qualifier inside NEAREST.
SELECT t.k, q.v FROM (VALUES 5) t(k) LEFT JOIN NEAREST (FROM (VALUES (CAST(ROW(1) AS ROW(k INTEGER)),1),(CAST(ROW(9) AS ROW(k INTEGER)),2)) q(t,v) WHERE t.k=1 MATCH q.v<=2) ON TRUE;

-- query 27
SELECT t.k, q.v FROM (VALUES 5) t(k) LEFT JOIN NEAREST (FROM (VALUES (CAST(ROW(1) AS ROW(k INTEGER)),1),(CAST(ROW(9) AS ROW(k INTEGER)),2)) q(t,v) WHERE TRUE MATCH t.k<=2) ON TRUE;

-- query 28
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT t.k, q.v FROM (VALUES 5) t(k) LEFT JOIN NEAREST (FROM (VALUES (1,1),(9,2)) q(t,v) WHERE t.k=1 MATCH q.v<=2) ON TRUE;

-- query 29
SELECT q.ts, q.v
FROM (VALUES (10,2)) t(ts,v)
LEFT JOIN NEAREST (
    FROM (VALUES (10,1), (10,3)) q(ts,v)
    MATCH ROW(q.ts,q.v) <= ROW(t.ts,t.v)
) ON TRUE;

-- query 30
-- A NULL second field prevents a match only if the first fields tie.
SELECT q.ts, q.v
FROM (VALUES (10,2)) t(ts,v)
LEFT JOIN NEAREST (
    FROM (VALUES (10,CAST(NULL AS INTEGER))) q(ts,v)
    MATCH ROW(q.ts,q.v) <= ROW(t.ts,t.v)
) ON TRUE;

-- query 31
SELECT q.ts, q.v
FROM (VALUES (10,2)) t(ts,v)
LEFT JOIN NEAREST (
    FROM (VALUES (9,CAST(NULL AS INTEGER))) q(ts,v)
    MATCH ROW(q.ts,q.v) <= ROW(t.ts,t.v)
) ON TRUE;

-- query 32
-- Descending order on eligible ROW keys uses the full typed ordering.
SELECT q.ts, q.v
FROM (VALUES (10,2)) t(ts,v)
LEFT JOIN NEAREST (
    FROM (VALUES (10,CAST(NULL AS INTEGER)), (9,CAST(NULL AS INTEGER)), (9,1)) q(ts,v)
    MATCH ROW(q.ts,q.v) <= ROW(t.ts,t.v)
) ON TRUE;

-- query 33
SELECT q.ts, q.v
FROM (VALUES (10,2)) t(ts,v)
LEFT JOIN NEAREST (
    FROM (VALUES (9,1), (9,CAST(NULL AS INTEGER)), (10,CAST(NULL AS INTEGER))) q(ts,v)
    MATCH ROW(q.ts,q.v) <= ROW(t.ts,t.v)
) ON TRUE;

-- query 34
-- The outer comparison promotes both adjacent keys to the same double. Sort the original BIGINT.
SELECT q.k FROM (VALUES DOUBLE '9007199254740994') t(k) LEFT JOIN NEAREST (FROM (VALUES 9007199254740992,9007199254740993) q(k) WHERE TRUE MATCH q.k <= t.k) ON TRUE ORDER BY 1;

-- query 35
-- An unmatched trade still evaluates the ranking expression on the padded row.
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT t.k, q.k
FROM (VALUES 0) t(k)
LEFT JOIN NEAREST (
    FROM (VALUES 1,2,4) q(k)
    MATCH coalesce(q.k, 1 / coalesce(q.k, 0)) <= t.k
) ON TRUE;

-- query 36
SELECT t.k, q.k
FROM (VALUES 4) t(k)
LEFT JOIN NEAREST (
    FROM (VALUES 1,2,4) q(k)
    MATCH coalesce(q.k, 1 / coalesce(q.k, 0)) <= t.k
) ON TRUE;

-- query 37
SELECT q.y
FROM (VALUES CAST('   ' AS CHAR(3))) t(x)
LEFT JOIN NEAREST (
    FROM (VALUES (CAST('  ' AS VARCHAR(2)),1)) q(y,z)
    WHERE t.x = q.y
    MATCH q.z <= 2
) ON TRUE;

-- query 38
-- @skip_trino=Trino 484 supports this legacy setting. NovaRocks keeps the default CHAR to VARCHAR coercion.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SET SESSION legacy_varchar_to_char_coercion = true;

-- query 39
SELECT q.y
FROM (VALUES CAST('   ' AS CHAR(3))) t(x)
LEFT JOIN NEAREST (
    FROM (VALUES (CAST('  ' AS VARCHAR(2)),1)) q(y,z)
    WHERE t.x = q.y
    MATCH q.z <= 2
) ON TRUE;

-- query 40
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
SELECT * FROM (VALUES 1) t(k) CROSS JOIN NEAREST (FROM (VALUES 2) q(k));

-- query 41
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT * FROM NEAREST (FROM (VALUES 1) v(k) MATCH v.k <= 4);

-- query 42
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE TRUE MATCH q.k <= t.k) USING (k) ORDER BY 1;

-- query 43
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT t.k, q.k FROM (VALUES 1,3) t(k) NATURAL LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE 1 MATCH q.k <= t.k)  ORDER BY 1;

-- query 44
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE TRUE MATCH q.k <= t.k) ON 1=1 ORDER BY 1;

-- query 45
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE TRUE MATCH q.k = t.k) ON TRUE ORDER BY 1;

-- query 46
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE TRUE MATCH q.k < q.k) ON TRUE ORDER BY 1;

-- query 47
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE TRUE MATCH q.k+t.k < 10) ON TRUE ORDER BY 1;

-- query 48
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE TRUE MATCH NULL) ON TRUE ORDER BY 1;

-- query 49
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT * FROM (VALUES 1) t(k) INNER JOIN NEAREST (FROM (VALUES 1) q(k) MATCH q.k<=t.k AND q.k>0) ON TRUE;

-- query 50
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT * FROM (VALUES 1) t(k) INNER JOIN NEAREST (FROM (VALUES 1) q(k) MATCH 1) ON TRUE;

-- query 51
-- @expect_trino_error=EXPRESSION_NOT_SCALAR,USER_ERROR
SELECT * FROM (VALUES 1) t(k) INNER JOIN NEAREST (FROM (VALUES 1) q(k) WHERE row_number() OVER () = 1 MATCH q.k<=t.k) ON TRUE;

-- query 52
-- @expect_trino_error=EXPRESSION_NOT_SCALAR,USER_ERROR
SELECT t.k, q.k FROM (VALUES 1,3) t(k) LEFT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE TRUE MATCH max(q.k) <= t.k) ON TRUE ORDER BY 1;

-- query 53
-- WHERE is checked before MATCH, left-side references and the outer join condition.
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT t.k, q.k FROM (VALUES 1,3) t(k) RIGHT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE 1 MATCH NULL) ON 1=1 ORDER BY 1;

-- query 54
-- @expect_trino_error=INVALID_COLUMN_REFERENCE,USER_ERROR
SELECT t.k, q.k FROM (VALUES 1,3) t(k) RIGHT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE TRUE MATCH q.k <= t.k) ON TRUE ORDER BY 1;

-- query 55
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT t.k, q.k FROM (VALUES 1,3) t(k) RIGHT JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE TRUE MATCH q.k <= 3) ON TRUE ORDER BY 1;

-- query 56
-- @expect_trino_error=INVALID_COLUMN_REFERENCE,USER_ERROR
SELECT t.k, q.k FROM (VALUES 1,3) t(k) FULL JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE TRUE MATCH q.k <= t.k) ON TRUE ORDER BY 1;

-- query 57
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT t.k, q.k FROM (VALUES 1,3) t(k) FULL JOIN NEAREST (FROM (VALUES 1,2) q(k) WHERE TRUE MATCH q.k <= 3) ON TRUE ORDER BY 1;
