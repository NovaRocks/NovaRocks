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
-- Compare the same exact SQL predicates with the connector offer enabled and disabled.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.trc6c_epoch (id BIGINT, event TIMESTAMP(6))
WITH (format_version = 2, partitioning = ARRAY['event']);
INSERT INTO ${case_db}.trc6c_epoch VALUES ROW(1, TIMESTAMP '1969-12-31 23:59:59.999999');
INSERT INTO ${case_db}.trc6c_epoch VALUES ROW(2, TIMESTAMP '1970-01-01 00:00:00.000000');
INSERT INTO ${case_db}.trc6c_epoch VALUES ROW(3, TIMESTAMP '1970-01-01 00:00:00.000001');
SET SESSION novarocks_enable_connector_static_predicate_pushdown = true;

-- query 2
SELECT id FROM ${case_db}.trc6c_epoch
WHERE event < TIMESTAMP '1970-01-01 00:00:00.0000004'
  AND event > TIMESTAMP '1969-12-31 23:59:59.999998999' ORDER BY id;

-- query 3
SELECT id FROM ${case_db}.trc6c_epoch
WHERE event < TIMESTAMP '1969-12-31 23:59:59.9999996' ORDER BY id;

-- query 4
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=0
SELECT id FROM ${case_db}.trc6c_epoch
WHERE event < TIMESTAMP '1969-12-31 23:59:59.9999989' ORDER BY id;

-- query 5
SET SESSION novarocks_enable_connector_static_predicate_pushdown = false;

-- query 6
SELECT id FROM ${case_db}.trc6c_epoch
WHERE event < TIMESTAMP '1970-01-01 00:00:00.0000004'
  AND event > TIMESTAMP '1969-12-31 23:59:59.999998999' ORDER BY id;

-- query 7
SELECT id FROM ${case_db}.trc6c_epoch
WHERE event < TIMESTAMP '1969-12-31 23:59:59.9999996' ORDER BY id;

-- query 8
-- @statement_stats=processedRows>0
SELECT id FROM ${case_db}.trc6c_epoch
WHERE event < TIMESTAMP '1969-12-31 23:59:59.9999989' ORDER BY id;

-- query 9
-- @skip_result_check=true
SET SESSION novarocks_enable_connector_static_predicate_pushdown = true;
DROP TABLE ${case_db}.trc6c_epoch;

-- Each append writes one identity partition and exactly one data file.
-- Check that layout before comparing reader opens on the same snapshot.

-- query 10
-- @skip_result_check=true
CREATE TABLE ${case_db}.calendar_date (id BIGINT, c DATE)
WITH (format_version = 2, partitioning = ARRAY['c']);
INSERT INTO ${case_db}.calendar_date VALUES ROW(1, DATE '1994-12-31');
INSERT INTO ${case_db}.calendar_date VALUES ROW(2, DATE '1995-01-01');
INSERT INTO ${case_db}.calendar_date VALUES ROW(3, DATE '1995-12-31');
INSERT INTO ${case_db}.calendar_date VALUES ROW(4, DATE '1996-01-01');
INSERT INTO ${case_db}.calendar_date VALUES ROW(5, NULL);

-- query 11
SELECT count(*) AS data_files, min(record_count) AS fewest, max(record_count) AS most
FROM ${case_db}."calendar_date$files" WHERE content = 0;

-- query 12
-- @skip_result_check=true
CREATE TABLE ${case_db}.calendar_micros (id BIGINT, c TIMESTAMP(6))
WITH (format_version = 2, partitioning = ARRAY['c']);
INSERT INTO ${case_db}.calendar_micros VALUES ROW(1, TIMESTAMP '1994-12-31 23:59:59.999999');
INSERT INTO ${case_db}.calendar_micros VALUES ROW(2, TIMESTAMP '1995-01-01 00:00:00.000000');
INSERT INTO ${case_db}.calendar_micros VALUES ROW(3, TIMESTAMP '1995-12-31 23:59:59.999999');
INSERT INTO ${case_db}.calendar_micros VALUES ROW(4, TIMESTAMP '1996-01-01 00:00:00.000000');
INSERT INTO ${case_db}.calendar_micros VALUES ROW(5, NULL);

-- query 13
SELECT count(*) AS data_files, min(record_count) AS fewest, max(record_count) AS most
FROM ${case_db}."calendar_micros$files" WHERE content = 0;

-- query 14
-- @skip_result_check=true
-- Identity on id keeps five separate files. Pruning on c must use
-- nanosecond file statistics independently of the partition transform.
CREATE TABLE ${case_db}.calendar_nanos (id BIGINT, c TIMESTAMP(9))
WITH (format_version = 3, partitioning = ARRAY['id']);
INSERT INTO ${case_db}.calendar_nanos VALUES ROW(1, TIMESTAMP '1994-12-31 23:59:59.999999999');
INSERT INTO ${case_db}.calendar_nanos VALUES ROW(2, TIMESTAMP '1995-01-01 00:00:00.000000000');
INSERT INTO ${case_db}.calendar_nanos VALUES ROW(3, TIMESTAMP '1995-12-31 23:59:59.999999999');
INSERT INTO ${case_db}.calendar_nanos VALUES ROW(4, TIMESTAMP '1996-01-01 00:00:00.000000000');
INSERT INTO ${case_db}.calendar_nanos VALUES ROW(5, NULL);

-- query 15
SELECT count(*) AS data_files, min(record_count) AS fewest, max(record_count) AS most
FROM ${case_db}."calendar_nanos$files" WHERE content = 0;

-- query 16
-- @skip_result_check=true
SET SESSION novarocks_disable_optimizer_rules = 'RewriteCalendarPreimage';
SET SESSION novarocks_enable_connector_static_predicate_pushdown = false;

-- query 17
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=5
-- @explain_contains=disposition=not-offered
-- @explain_not_contains=connector-constraint
-- @explain_contains=year(c) = 1995
SELECT id FROM ${case_db}.calendar_date
WHERE year(c) = 1995 ORDER BY id;

-- query 18
SELECT id FROM ${case_db}.calendar_date
WHERE date_trunc('month', c) = DATE '1995-01-01' ORDER BY id;

-- query 19
SELECT id FROM ${case_db}.calendar_date
WHERE date_trunc('month', c) = DATE '1995-01-15' ORDER BY id;

-- query 20
SELECT id FROM ${case_db}.calendar_date
WHERE NOT (date_trunc('month', c) = DATE '1995-01-15') ORDER BY id;

-- query 21
SELECT id FROM ${case_db}.calendar_date
WHERE year(c) <> 1995 ORDER BY id;

-- query 22
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=5
-- @explain_contains=disposition=not-offered
-- @explain_not_contains=connector-constraint
-- @explain_contains=year(c) = 1995
SELECT id FROM ${case_db}.calendar_micros
WHERE year(c) = 1995 ORDER BY id;

-- query 23
SELECT id FROM ${case_db}.calendar_micros
WHERE date_trunc('month', c) = TIMESTAMP '1995-01-01 00:00:00.000000' ORDER BY id;

-- query 24
SELECT id FROM ${case_db}.calendar_micros
WHERE date_trunc('month', c) = TIMESTAMP '1995-01-15 00:00:00.000000' ORDER BY id;

-- query 25
SELECT id FROM ${case_db}.calendar_micros
WHERE NOT (date_trunc('month', c) = TIMESTAMP '1995-01-15 00:00:00.000000') ORDER BY id;

-- query 26
SELECT id FROM ${case_db}.calendar_micros
WHERE CAST(c AS DATE) = DATE '1995-12-31' ORDER BY id;

-- query 27
SELECT id FROM ${case_db}.calendar_micros
WHERE year(c) <> 1995 ORDER BY id;

-- query 28
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=5
-- @explain_contains=disposition=not-offered
-- @explain_not_contains=connector-constraint
-- @explain_contains=year(c) = 1995
SELECT id FROM ${case_db}.calendar_nanos
WHERE year(c) = 1995 ORDER BY id;

-- query 29
SELECT id FROM ${case_db}.calendar_nanos
WHERE date_trunc('month', c) = TIMESTAMP '1995-01-01 00:00:00.000000000' ORDER BY id;

-- query 30
SELECT id FROM ${case_db}.calendar_nanos
WHERE date_trunc('month', c) = TIMESTAMP '1995-01-15 00:00:00.000000000' ORDER BY id;

-- query 31
SELECT id FROM ${case_db}.calendar_nanos
WHERE NOT (date_trunc('month', c) = TIMESTAMP '1995-01-15 00:00:00.000000000') ORDER BY id;

-- query 32
SELECT id FROM ${case_db}.calendar_nanos
WHERE CAST(c AS DATE) = DATE '1995-12-31' ORDER BY id;

-- query 33
SELECT id FROM ${case_db}.calendar_nanos
WHERE year(c) <> 1995 ORDER BY id;

-- query 34
-- @skip_result_check=true
SET SESSION novarocks_disable_optimizer_rules = '';
SET SESSION novarocks_enable_connector_static_predicate_pushdown = false;

-- query 35
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=5
-- @explain_contains=disposition=not-offered
-- @explain_not_contains=connector-constraint
-- @explain_contains=1995-01-01
-- @explain_contains=<= c AND c < 1996-01-01
-- @explain_not_contains=year(
SELECT id FROM ${case_db}.calendar_date
WHERE year(c) = 1995 ORDER BY id;

-- query 36
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=5
-- @explain_contains=disposition=not-offered
-- @explain_not_contains=connector-constraint
-- @explain_contains=1995-01-01
-- @explain_contains=<= c AND c < 1996-01-01
-- @explain_not_contains=year(
SELECT id FROM ${case_db}.calendar_micros
WHERE year(c) = 1995 ORDER BY id;

-- query 37
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=5
-- @explain_contains=disposition=not-offered
-- @explain_not_contains=connector-constraint
-- VERBOSE prints the long timestamp carrier as bytes. The connector
-- assertions below check both endpoints in the temporal domain.
-- @explain_contains=<= c AND c <
-- @explain_not_contains=year(
SELECT id FROM ${case_db}.calendar_nanos
WHERE year(c) = 1995 ORDER BY id;

-- Scan constraints carry the full picosecond range before storage clipping.
-- query 38
-- @skip_result_check=true
SET SESSION novarocks_disable_optimizer_rules = 'RewriteCalendarPreimage';
SET SESSION novarocks_enable_connector_static_predicate_pushdown = true;

-- query 39
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=2
-- @explain_contains=disposition=exact
-- @explain_contains=column=c ordinal=
-- @explain_contains=values=[1995-01-01,1996-01-01)
-- @explain_contains=null_allowed=false exact_eligible=true sql_guarantee=exact extraction_exact=true
-- @explain_not_contains=predicates:
SELECT id FROM ${case_db}.calendar_date
WHERE year(c) = 1995 ORDER BY id;

-- query 40
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=2
-- @explain_contains=disposition=exact
-- @explain_contains=column=c ordinal=
-- @explain_contains=values=[1995-01-01 00:00:00.000000000000,1996-01-01 00:00:00.000000000000)
-- @explain_contains=null_allowed=false exact_eligible=true sql_guarantee=exact extraction_exact=true
-- @explain_not_contains=predicates:
SELECT id FROM ${case_db}.calendar_micros
WHERE year(c) = 1995 ORDER BY id;

-- query 41
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=2
-- @explain_contains=disposition=pruning-only
-- @explain_contains=column=c ordinal=
-- @explain_contains=values=[1995-01-01 00:00:00.000000000000,1996-01-01 00:00:00.000000000000)
-- @explain_contains=null_allowed=false exact_eligible=true sql_guarantee=pruning-only extraction_exact=true
-- @explain_contains=predicates:
SELECT id FROM ${case_db}.calendar_nanos
WHERE year(c) = 1995 ORDER BY id;

-- query 42
-- @skip_result_check=true
SET SESSION novarocks_disable_optimizer_rules = '';
SET SESSION novarocks_enable_connector_static_predicate_pushdown = true;

-- query 43
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=2
-- @explain_contains=disposition=exact
-- @explain_contains=column=c ordinal=
-- @explain_contains=values=[1995-01-01
-- @explain_contains=,1996-01-01)
-- @explain_contains=null_allowed=false exact_eligible=true sql_guarantee=exact extraction_exact=true
-- @explain_not_contains=predicates:
SELECT id FROM ${case_db}.calendar_date
WHERE year(c) = 1995 ORDER BY id;

-- query 44
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=1
SELECT id FROM ${case_db}.calendar_date
WHERE date_trunc('month', c) = DATE '1995-01-01' ORDER BY id;

-- query 45
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=0
SELECT id FROM ${case_db}.calendar_date
WHERE date_trunc('month', c) = DATE '1995-01-15' ORDER BY id;

-- query 46
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=4
SELECT id FROM ${case_db}.calendar_date
WHERE NOT (date_trunc('month', c) = DATE '1995-01-15') ORDER BY id;

-- query 47
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=2
SELECT id FROM ${case_db}.calendar_date
WHERE year(c) <> 1995 ORDER BY id;

-- query 48
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=2
-- @explain_contains=disposition=exact
-- @explain_contains=values=[1995-01-01
-- @explain_contains=,1996-01-01)
-- @explain_not_contains=predicates:
SELECT id FROM ${case_db}.calendar_date
WHERE c >= DATE '1995-01-01' AND c < DATE '1996-01-01' ORDER BY id;

-- query 49
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=2
-- @explain_contains=disposition=exact
-- @explain_contains=column=c ordinal=
-- @explain_contains=values=[1995-01-01 00:00:00.000000000000
-- @explain_contains=,1996-01-01 00:00:00.000000000000)
-- @explain_contains=null_allowed=false exact_eligible=true sql_guarantee=exact extraction_exact=true
-- @explain_not_contains=predicates:
SELECT id FROM ${case_db}.calendar_micros
WHERE year(c) = 1995 ORDER BY id;

-- query 50
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=1
SELECT id FROM ${case_db}.calendar_micros
WHERE date_trunc('month', c) = TIMESTAMP '1995-01-01 00:00:00.000000' ORDER BY id;

-- query 51
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=0
SELECT id FROM ${case_db}.calendar_micros
WHERE date_trunc('month', c) = TIMESTAMP '1995-01-15 00:00:00.000000' ORDER BY id;

-- query 52
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=4
SELECT id FROM ${case_db}.calendar_micros
WHERE NOT (date_trunc('month', c) = TIMESTAMP '1995-01-15 00:00:00.000000') ORDER BY id;

-- query 53
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=1
SELECT id FROM ${case_db}.calendar_micros
WHERE CAST(c AS DATE) = DATE '1995-12-31' ORDER BY id;

-- query 54
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=2
SELECT id FROM ${case_db}.calendar_micros
WHERE year(c) <> 1995 ORDER BY id;

-- query 55
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=2
-- @explain_contains=disposition=exact
-- @explain_contains=values=[1995-01-01 00:00:00.000000000000
-- @explain_contains=,1996-01-01 00:00:00.000000000000)
-- @explain_not_contains=predicates:
SELECT id FROM ${case_db}.calendar_micros
WHERE c >= TIMESTAMP '1995-01-01 00:00:00.000000' AND c < TIMESTAMP '1996-01-01 00:00:00.000000' ORDER BY id;

-- query 56
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=2
-- @explain_contains=disposition=pruning-only
-- @explain_contains=column=c ordinal=
-- @explain_contains=values=[1995-01-01 00:00:00.000000000000
-- @explain_contains=,1996-01-01 00:00:00.000000000000)
-- @explain_contains=null_allowed=false exact_eligible=true sql_guarantee=pruning-only extraction_exact=true
-- @explain_contains=predicates:
SELECT id FROM ${case_db}.calendar_nanos
WHERE year(c) = 1995 ORDER BY id;

-- query 57
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=1
SELECT id FROM ${case_db}.calendar_nanos
WHERE date_trunc('month', c) = TIMESTAMP '1995-01-01 00:00:00.000000000' ORDER BY id;

-- query 58
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=0
SELECT id FROM ${case_db}.calendar_nanos
WHERE date_trunc('month', c) = TIMESTAMP '1995-01-15 00:00:00.000000000' ORDER BY id;

-- query 59
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=4
SELECT id FROM ${case_db}.calendar_nanos
WHERE NOT (date_trunc('month', c) = TIMESTAMP '1995-01-15 00:00:00.000000000') ORDER BY id;

-- query 60
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=1
SELECT id FROM ${case_db}.calendar_nanos
WHERE CAST(c AS DATE) = DATE '1995-12-31' ORDER BY id;

-- query 61
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=2
SELECT id FROM ${case_db}.calendar_nanos
WHERE year(c) <> 1995 ORDER BY id;

-- query 62
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum=2
-- @explain_contains=disposition=pruning-only
-- @explain_contains=values=[1995-01-01 00:00:00.000000000000
-- @explain_contains=,1996-01-01 00:00:00.000000000000)
-- @explain_contains=predicates:
SELECT id FROM ${case_db}.calendar_nanos
WHERE c >= TIMESTAMP '1995-01-01 00:00:00.000000000' AND c < TIMESTAMP '1996-01-01 00:00:00.000000000' ORDER BY id;

-- query 63
-- @skip_result_check=true
SET SESSION novarocks_disable_optimizer_rules = '';
SET SESSION novarocks_enable_connector_static_predicate_pushdown = true;

-- query 64
-- @skip_result_check=true
-- @cleanup=true
DROP TABLE IF EXISTS ${case_db}.calendar_date;

-- query 65
-- @skip_result_check=true
-- @cleanup=true
DROP TABLE IF EXISTS ${case_db}.calendar_micros;

-- query 66
-- @skip_result_check=true
-- @cleanup=true
DROP TABLE IF EXISTS ${case_db}.calendar_nanos;
