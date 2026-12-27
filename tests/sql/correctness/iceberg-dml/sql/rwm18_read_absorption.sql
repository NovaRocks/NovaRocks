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
-- The original SELECT negotiates the aligned time predicate and keeps an unaligned residual.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.rwm18_read_time (id BIGINT, ts TIMESTAMP(6))
WITH (partitioning = ARRAY['day(ts)'], format_version = 3);
INSERT INTO ${case_db}.rwm18_read_time VALUES
  ROW(1, TIMESTAMP '1969-12-30 23:59:59.999999'),
  ROW(2, TIMESTAMP '1969-12-31 00:00:00.000000'),
  ROW(3, TIMESTAMP '1969-12-31 12:00:00.000001'),
  ROW(4, TIMESTAMP '1970-01-01 00:00:00.000000'),
  ROW(5, NULL);

-- query 2
-- @skip_result_check=true
-- @result_contains=connector-read={connector=iceberg
-- @result_contains=disposition=exact
-- @result_contains=sql_guarantee=exact
-- @result_not_contains=residual root=
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
SELECT id FROM ${case_db}.rwm18_read_time WHERE ts >= TIMESTAMP '1969-12-31 00:00:00.000000' AND ts < TIMESTAMP '1970-01-01 00:00:00.000000' ORDER BY id;

-- query 3
SELECT id FROM ${case_db}.rwm18_read_time WHERE ts >= TIMESTAMP '1969-12-31 00:00:00.000000' AND ts < TIMESTAMP '1970-01-01 00:00:00.000000' ORDER BY id;

-- query 4
-- @skip_result_check=true
-- @result_contains=connector-read={connector=iceberg
-- @result_contains=residual root=
-- @result_not_contains=sql_guarantee=exact
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
SELECT id FROM ${case_db}.rwm18_read_time WHERE ts >= TIMESTAMP '1969-12-31 12:00:00.000000' AND ts < TIMESTAMP '1970-01-01 00:00:00.000000' ORDER BY id;

-- query 5
SELECT id FROM ${case_db}.rwm18_read_time WHERE ts >= TIMESTAMP '1969-12-31 12:00:00.000000' AND ts < TIMESTAMP '1970-01-01 00:00:00.000000' ORDER BY id;

-- query 6
SELECT id FROM ${case_db}.rwm18_read_time ORDER BY id;

-- query 7
-- @skip_result_check=true
CREATE TABLE ${case_db}.calendar_region (id BIGINT, region VARCHAR, d DATE)
WITH (partitioning = ARRAY['region', 'month(d)'], format_version = 3);
INSERT INTO ${case_db}.calendar_region VALUES
  ROW(1, 'EU', DATE '1994-12-31'), ROW(2, 'EU', DATE '1995-04-11'),
  ROW(3, 'EU', DATE '1996-06-30'), ROW(4, 'EU', DATE '1997-01-01'),
  ROW(5, 'US', DATE '1994-12-31'), ROW(6, 'US', DATE '1995-04-11'),
  ROW(7, 'US', DATE '1996-06-30'), ROW(8, 'US', DATE '1997-01-01');

-- query 8
-- @skip_result_check=true
-- @result_contains=disposition=exact
-- @result_contains=exact_eligible=true sql_guarantee=exact extraction_exact=true
-- @result_not_contains=residual root=
-- @result_not_contains=sql_guarantee=pruning-only
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
SELECT id FROM ${case_db}.calendar_region WHERE region = 'EU' AND year(d) = 1995 ORDER BY id;

-- query 9
SELECT id FROM ${case_db}.calendar_region WHERE region = 'EU' AND year(d) = 1995 ORDER BY id;

-- query 10
-- @skip_result_check=true
-- @result_contains=disposition=exact
-- @result_contains=exact_eligible=true sql_guarantee=exact extraction_exact=true
-- @result_not_contains=residual root=
-- @result_not_contains=sql_guarantee=pruning-only
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
SELECT id FROM ${case_db}.calendar_region WHERE region = 'EU' AND year(d) IN (1995, 1997) ORDER BY id;

-- query 11
SELECT id FROM ${case_db}.calendar_region WHERE region = 'EU' AND year(d) IN (1995, 1997) ORDER BY id;

-- query 12
-- @skip_result_check=true
-- @result_contains=disposition=exact
-- @result_contains=exact_eligible=false sql_guarantee=pruning-only extraction_exact=true
-- @result_contains=residual root=
-- @result_not_contains=sql_guarantee=exact
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
SELECT id FROM ${case_db}.calendar_region WHERE region = 'EU' AND year(d) <> 1995 ORDER BY id;

-- query 13
SELECT id FROM ${case_db}.calendar_region WHERE region = 'EU' AND year(d) <> 1995 ORDER BY id;

-- query 14
-- @skip_result_check=true
SET SESSION novarocks_disable_optimizer_rules = 'RewriteCalendarPreimage';

-- query 15
-- @skip_result_check=true
-- @result_contains=disposition=exact
-- @result_contains=exact_eligible=true sql_guarantee=exact extraction_exact=true
-- @result_not_contains=residual root=
-- @result_not_contains=sql_guarantee=pruning-only
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
SELECT id FROM ${case_db}.calendar_region WHERE region = 'EU' AND year(d) = 1995 ORDER BY id;

-- query 16
SELECT id FROM ${case_db}.calendar_region WHERE region = 'EU' AND year(d) = 1995 ORDER BY id;

-- query 17
-- @skip_result_check=true
-- @result_contains=disposition=exact
-- @result_contains=exact_eligible=true sql_guarantee=exact extraction_exact=true
-- @result_not_contains=residual root=
-- @result_not_contains=sql_guarantee=pruning-only
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
SELECT id FROM ${case_db}.calendar_region WHERE region = 'EU' AND year(d) IN (1995, 1997) ORDER BY id;

-- query 18
SELECT id FROM ${case_db}.calendar_region WHERE region = 'EU' AND year(d) IN (1995, 1997) ORDER BY id;

-- query 19
-- @skip_result_check=true
-- @result_contains=disposition=exact
-- @result_contains=exact_eligible=true sql_guarantee=exact extraction_exact=true
-- @result_not_contains=residual root=
-- @result_not_contains=sql_guarantee=pruning-only
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
SELECT id FROM ${case_db}.calendar_region WHERE region = 'EU' AND year(d) <> 1995 ORDER BY id;

-- query 20
SELECT id FROM ${case_db}.calendar_region WHERE region = 'EU' AND year(d) <> 1995 ORDER BY id;

-- query 21
-- @skip_result_check=true
SET SESSION novarocks_disable_optimizer_rules = '';

-- query 22
-- @skip_result_check=true
-- @result_contains=disposition=exact
-- @result_contains=exact_eligible=false sql_guarantee=pruning-only extraction_exact=false
-- @result_contains=residual root=
-- @result_not_contains=sql_guarantee=exact
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
SELECT id FROM ${case_db}.calendar_region WHERE (region = 'EU' AND year(d) = 1995) OR (region = 'US' AND year(d) = 1997) ORDER BY id;

-- query 23
SELECT id FROM ${case_db}.calendar_region WHERE (region = 'EU' AND year(d) = 1995) OR (region = 'US' AND year(d) = 1997) ORDER BY id;

-- query 24
-- @skip_result_check=true
-- @result_contains=RowLevelDelete
EXPLAIN DELETE FROM ${case_db}.calendar_region WHERE (region = 'EU' AND year(d) = 1995) OR (region = 'US' AND year(d) = 1997);

-- query 25
-- @skip_result_check=true
-- @expect_update_count=2
-- @statement_stats=nodes>=1
DELETE FROM ${case_db}.calendar_region WHERE (region = 'EU' AND year(d) = 1995) OR (region = 'US' AND year(d) = 1997);

-- query 26
SELECT id FROM ${case_db}.calendar_region ORDER BY id;

-- query 27
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.rwm18_read_time;
DROP TABLE IF EXISTS ${case_db}.calendar_region;
