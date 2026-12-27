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

-- @sequential=true
-- @order_sensitive=true
-- Test Objective (migrated from the portable slice of
-- materialized-view/test_range_predicate_rewrite and test_materialized_view_rewrite2):
-- Interval-containment fine points on a WHERE-scoped SPJ MV
-- (dt >= '2021-08-01' AND dt < '2021-09-01', lexicographic ISO dates):
-- 1. Exact range match -> hit with no extra filter.
-- 2. BETWEEN strictly inside the MV range -> hit with the BETWEEN re-applied
--    as compensation.
-- 3. Boundary inclusivity: BETWEEN whose inclusive upper bound equals the
--    MV's EXCLUSIVE upper bound -> not contained -> miss.
-- 4. Query range extending below the MV's lower bound -> miss.
-- 5. An aggregate query over the SPJ MV combined with range compensation.
--
-- The fixture keeps the August window selective enough that scanning its
-- published MV is cheaper than scanning the base table. The out-of-window
-- dates still exercise both containment boundaries.

-- query 1
-- @skip_result_check=true

-- query 2
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};

-- query 3
-- @skip_result_check=true
CREATE TABLE ice_rest.ns_${uuid0}.events (
  dt VARCHAR,
  region VARCHAR,
  amount BIGINT
) WITH (format_version = 3);

-- query 4
-- dt in {2021-07-25, 2021-08-05, 2021-08-15, 2021-08-25, 2021-09-01}
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.events
SELECT
  CASE n % 100
    WHEN 0 THEN '2021-07-25'
    WHEN 1 THEN '2021-08-05'
    WHEN 2 THEN '2021-08-15'
    WHEN 3 THEN '2021-08-25'
    ELSE '2021-09-01'
  END AS dt,
  CASE WHEN n % 200 < 100 THEN 'east' ELSE 'west' END AS region,
  CAST(n % 100 AS BIGINT) AS amount
FROM TABLE(sequence(1, 24000)) t(n);

-- query 5
-- @skip_result_check=true

-- query 6
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};

-- query 7
-- @skip_result_check=true
CREATE MATERIALIZED VIEW aug_mv AS SELECT dt, region, amount FROM events
WHERE dt >= '2021-08-01' AND dt < '2021-09-01';

-- query 8
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW aug_mv;

-- query 9
-- exact range match
-- @skip_result_check=true
-- @explain_contains=rewritten with mv: aug_mv
SELECT dt, region, amount FROM events WHERE dt >= '2021-08-01' AND dt < '2021-09-01';

-- query 10
SELECT dt, region, COUNT() AS c, SUM(amount) AS s
FROM events WHERE dt >= '2021-08-01' AND dt < '2021-09-01'
GROUP BY dt, region ORDER BY dt, region;

-- query 11
-- BETWEEN strictly inside the MV window -> hit + compensation
-- @skip_result_check=true
-- @explain_contains=rewritten with mv: aug_mv
SELECT dt, amount FROM events WHERE dt BETWEEN '2021-08-05' AND '2021-08-20';

-- query 12
SELECT dt, COUNT() AS c, SUM(amount) AS s
FROM events WHERE dt BETWEEN '2021-08-05' AND '2021-08-20'
GROUP BY dt ORDER BY dt;

-- query 13
-- inclusive upper bound == MV exclusive upper bound -> NOT contained
-- @skip_result_check=true
-- @explain_not_contains=rewritten with mv
SELECT dt, amount FROM events WHERE dt BETWEEN '2021-08-05' AND '2021-09-01';

-- query 14
SELECT dt, COUNT() AS c
FROM events WHERE dt BETWEEN '2021-08-05' AND '2021-09-01'
GROUP BY dt ORDER BY dt;

-- query 15
-- lower bound below the MV window -> miss
-- @skip_result_check=true
-- @explain_not_contains=rewritten with mv
SELECT dt, amount FROM events WHERE dt >= '2021-07-20' AND dt < '2021-09-01';

-- query 16
-- aggregate over the SPJ MV with a tighter range (query agg kept above)
-- @skip_result_check=true
-- @explain_contains=rewritten with mv: aug_mv
SELECT region, SUM(amount) FROM events
WHERE dt >= '2021-08-10' AND dt < '2021-09-01' GROUP BY region;

-- query 17
SELECT region, SUM(amount) AS s FROM events
WHERE dt >= '2021-08-10' AND dt < '2021-09-01' GROUP BY region ORDER BY region;

-- Keep a small annual window inside a much larger base table. The row at
-- id 4 cannot be converted to a timestamp at midnight.
-- query 18
-- @skip_result_check=true
CREATE TABLE calendar_events (id BIGINT, d DATE, amount BIGINT) WITH (format_version = 3);

-- query 19
-- @skip_result_check=true
INSERT INTO calendar_events
SELECT n,
       CASE WHEN n = 4 THEN DATE '+5881580-07-11'
            WHEN n % 100 = 0 THEN DATE '1994-12-31'
            WHEN n % 100 = 1 THEN DATE '1995-01-01'
            WHEN n % 100 = 2 THEN DATE '1995-07-01'
            WHEN n % 100 = 3 THEN DATE '1995-12-31'
            ELSE DATE '1996-01-01'
       END,
       n % 100
FROM TABLE(sequence(1, 24000)) t(n);

-- query 20
-- @skip_result_check=true
CREATE MATERIALIZED VIEW calendar_year_mv AS
SELECT d, amount FROM calendar_events
WHERE d >= DATE '1995-01-01' AND d < DATE '1996-01-01';

-- query 21
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW calendar_year_mv;

-- query 22
-- @explain_contains=rewritten with mv: calendar_year_mv
SELECT d, count(*) AS c, sum(amount) AS s
FROM calendar_events WHERE year(d) = 1995 GROUP BY d ORDER BY d;

-- query 23
-- @explain_contains=rewritten with mv: calendar_year_mv
-- @explain_contains=1995-07-01
SELECT d, count(*) AS c, sum(amount) AS s
FROM calendar_events WHERE year(d) = 1995 AND d >= DATE '1995-07-01'
GROUP BY d ORDER BY d;

-- query 24
-- Including the first day of the following year exceeds the published window.
-- @explain_not_contains=rewritten with mv
SELECT d, count(*) AS c
FROM calendar_events WHERE year(d) = 1995 OR d = DATE '1996-01-01'
GROUP BY d ORDER BY d;

-- query 25
-- @skip_result_check=true
SET SESSION novarocks_disable_optimizer_rules = 'RewriteCalendarPreimage';

-- query 26
-- Store only the guarded expression. The date itself cannot be recovered
-- from that column if a later query needs a different comparison.
-- @skip_result_check=true
CREATE MATERIALIZED VIEW calendar_guard_mv AS
SELECT id, TRY(CAST(d AS TIMESTAMP(0)) > TIMESTAMP '1995-01-01 12:00:00') AS guarded
FROM calendar_events WHERE id = 4;

-- query 27
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW calendar_guard_mv;

-- query 28
SELECT id, guarded FROM calendar_guard_mv;

-- query 29
-- @skip_result_check=true
SET SESSION novarocks_disable_optimizer_rules = '';

-- Match the two group keys against stored outputs. Both queries use the
-- same eligible shape so only the protected expression differs.
-- query 30
-- @explain_contains=rewritten with mv: calendar_guard_mv
SELECT id, TRY(CAST(d AS TIMESTAMP(0)) > TIMESTAMP '1995-01-01 12:00:00') AS guarded
FROM calendar_events WHERE id = 4 GROUP BY id, TRY(CAST(d AS TIMESTAMP(0)) > TIMESTAMP '1995-01-01 12:00:00');

-- query 31
-- @explain_not_contains=rewritten with mv
SELECT id, TRY(d >= DATE '1995-01-02') AS compared
FROM calendar_events WHERE id = 4 GROUP BY id, TRY(d >= DATE '1995-01-02');

-- query 32
-- @skip_result_check=true
SET SESSION novarocks_enable_materialized_view_rewrite = false;

-- query 33
-- @explain_not_contains=rewritten with mv
SELECT id, TRY(CAST(d AS TIMESTAMP(0)) > TIMESTAMP '1995-01-01 12:00:00') AS guarded,
       TRY(d >= DATE '1995-01-02') AS compared
FROM calendar_events WHERE id = 4;

-- query 34
-- @skip_result_check=true
SET SESSION novarocks_enable_materialized_view_rewrite = true;

-- query 35
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS calendar_guard_mv;

-- query 36
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS calendar_year_mv;

-- query 37
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}.calendar_events;

-- query 38
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS aug_mv;

-- query 39
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}.events ;

-- query 40
-- @cleanup=true
-- @skip_result_check=true
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};

-- query 41
-- @cleanup=true
-- @skip_result_check=true
