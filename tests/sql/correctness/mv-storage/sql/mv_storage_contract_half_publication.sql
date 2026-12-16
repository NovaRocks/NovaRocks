-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0.
--
-- @sequential=true
-- @order_sensitive=true

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
USE ice_rest.ns_${uuid0};
SET SESSION novarocks_enable_materialized_view_rewrite = true;
CREATE TABLE half_pair_source (amount BIGINT) WITH (format_version = 3);
INSERT INTO half_pair_source
SELECT -number FROM TABLE(sequence(1, 12000)) AS cold(number)
UNION ALL SELECT amount FROM (VALUES BIGINT '10', BIGINT '20') AS hot(amount);
CREATE MATERIALIZED VIEW half_pair_mv GRACE PERIOD INTERVAL '1' DAY AS
SELECT amount FROM half_pair_source WHERE amount > 0;

-- query 2
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.half_pair_mv,publications=1,view=true,full-refreshes=1,source=half_pair_source,logical-rows=2
REFRESH MATERIALIZED VIEW half_pair_mv;

-- query 3
-- The same query shape is eligible while the publication is healthy.
-- @skip_result_check=true
-- @explain_contains=rewritten with mv: half_pair_mv
SELECT SUM(amount) AS total FROM half_pair_source WHERE amount > 0;

-- query 4
-- @skip_result_check=true
INSERT INTO half_pair_source VALUES BIGINT '6';

-- query 5
-- Install standard-only publication evidence above an intact pair.
-- @skip_result_check=true
-- @result_contains=MV_HALF_PAIR_INSTALLED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_half_publication.py" corrupt '${iceberg_rest_uri}' 'ns_${uuid0}' half_pair_mv "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-half-publication/${uuid0}" standard-only 2

-- query 6
-- @retry_count=1
-- @expect_error=MV refresh-state has no matching private publication record
SELECT amount FROM half_pair_mv;

-- query 7
-- The retained positive grace would allow the old source version if S had a valid pair.
-- @explain_not_contains=rewritten with mv: half_pair_mv
SELECT SUM(amount) AS total FROM half_pair_source WHERE amount > 0;

-- query 8
-- @retry_count=1
-- @expect_error=MV refresh-state has no matching private publication record
EXPLAIN REFRESH MATERIALIZED VIEW half_pair_mv;

-- query 9
-- @retry_count=1
-- @expect_error=MV refresh-state has no matching private publication record
REFRESH MATERIALIZED VIEW half_pair_mv;

-- query 10
-- @skip_result_check=true
SET SESSION ice_rest.incremental_refresh_enabled = false;

-- query 11
-- @retry_count=1
-- @expect_error=MV refresh-state has no matching private publication record
EXPLAIN REFRESH MATERIALIZED VIEW half_pair_mv;

-- query 12
-- @retry_count=1
-- @expect_error=DROP MATERIALIZED VIEW and recreate it
REFRESH MATERIALIZED VIEW half_pair_mv;

-- query 13
-- @skip_result_check=true
-- @result_contains=MV_HALF_PAIR_READS_AND_REFRESH_LEFT_LAKE_UNCHANGED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_half_publication.py" unchanged '${iceberg_rest_uri}' 'ns_${uuid0}' half_pair_mv "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-half-publication/${uuid0}" standard-only 2

-- query 14
-- @skip_result_check=true
RESET SESSION ice_rest.incremental_refresh_enabled;
DROP MATERIALIZED VIEW half_pair_mv;
CREATE MATERIALIZED VIEW half_pair_mv GRACE PERIOD INTERVAL '1' DAY AS
SELECT amount FROM half_pair_source WHERE amount > 0;

-- query 15
-- @skip_result_check=true
-- @expect_update_count=3
-- @mv_rest_document_graph=ns_${uuid0}.half_pair_mv,publications=1,view=true,table-commits=2,full-refreshes=1,source=half_pair_source,logical-rows=3
REFRESH MATERIALIZED VIEW half_pair_mv;

-- query 16
-- @skip_result_check=true
-- @result_contains=MV_HALF_PAIR_REBUILT_WITH_PAIRED_RECORDS
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_half_publication.py" rebuilt '${iceberg_rest_uri}' 'ns_${uuid0}' half_pair_mv "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-half-publication/${uuid0}" standard-only 2

-- query 17
SELECT amount FROM half_pair_mv ORDER BY amount;

-- query 18
-- The same query shape is eligible while the publication is healthy.
-- @skip_result_check=true
-- @explain_contains=rewritten with mv: half_pair_mv
SELECT SUM(amount) AS total FROM half_pair_source WHERE amount > 0;

-- query 19
-- @skip_result_check=true
INSERT INTO half_pair_source VALUES BIGINT '7';

-- query 20
-- Install private-only publication evidence above an intact pair.
-- @skip_result_check=true
-- @result_contains=MV_HALF_PAIR_INSTALLED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_half_publication.py" corrupt '${iceberg_rest_uri}' 'ns_${uuid0}' half_pair_mv "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-half-publication/${uuid0}" private-only 3

-- query 21
-- @retry_count=1
-- @expect_error=MV private publication record has no matching refresh-state
SELECT amount FROM half_pair_mv;

-- query 22
-- The retained positive grace would allow the old source version if S had a valid pair.
-- @explain_not_contains=rewritten with mv: half_pair_mv
SELECT SUM(amount) AS total FROM half_pair_source WHERE amount > 0;

-- query 23
-- @retry_count=1
-- @expect_error=MV private publication record has no matching refresh-state
EXPLAIN REFRESH MATERIALIZED VIEW half_pair_mv;

-- query 24
-- @retry_count=1
-- @expect_error=MV private publication record has no matching refresh-state
REFRESH MATERIALIZED VIEW half_pair_mv;

-- query 25
-- @skip_result_check=true
SET SESSION ice_rest.incremental_refresh_enabled = false;

-- query 26
-- @retry_count=1
-- @expect_error=MV private publication record has no matching refresh-state
EXPLAIN REFRESH MATERIALIZED VIEW half_pair_mv;

-- query 27
-- @retry_count=1
-- @expect_error=DROP MATERIALIZED VIEW and recreate it
REFRESH MATERIALIZED VIEW half_pair_mv;

-- query 28
-- @skip_result_check=true
-- @result_contains=MV_HALF_PAIR_READS_AND_REFRESH_LEFT_LAKE_UNCHANGED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_half_publication.py" unchanged '${iceberg_rest_uri}' 'ns_${uuid0}' half_pair_mv "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-half-publication/${uuid0}" private-only 3

-- query 29
-- @skip_result_check=true
RESET SESSION ice_rest.incremental_refresh_enabled;
DROP MATERIALIZED VIEW half_pair_mv;
CREATE MATERIALIZED VIEW half_pair_mv GRACE PERIOD INTERVAL '1' DAY AS
SELECT amount FROM half_pair_source WHERE amount > 0;

-- query 30
-- @skip_result_check=true
-- @expect_update_count=4
-- @mv_rest_document_graph=ns_${uuid0}.half_pair_mv,publications=1,view=true,table-commits=2,full-refreshes=1,source=half_pair_source,logical-rows=4
REFRESH MATERIALIZED VIEW half_pair_mv;

-- query 31
-- @skip_result_check=true
-- @result_contains=MV_HALF_PAIR_REBUILT_WITH_PAIRED_RECORDS
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_half_publication.py" rebuilt '${iceberg_rest_uri}' 'ns_${uuid0}' half_pair_mv "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-half-publication/${uuid0}" private-only 3

-- query 32
SELECT amount FROM half_pair_mv ORDER BY amount;

-- query 33
-- The same query shape is eligible while the publication is healthy.
-- @skip_result_check=true
-- @explain_contains=rewritten with mv: half_pair_mv
SELECT SUM(amount) AS total FROM half_pair_source WHERE amount > 0;

-- query 34
-- @skip_result_check=true
INSERT INTO half_pair_source VALUES BIGINT '8';

-- query 35
-- Install truncated publication evidence above an intact pair.
-- @skip_result_check=true
-- @result_contains=MV_HALF_PAIR_INSTALLED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_half_publication.py" corrupt '${iceberg_rest_uri}' 'ns_${uuid0}' half_pair_mv "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-half-publication/${uuid0}" truncated 4

-- query 36
-- @retry_count=1
-- @expect_error=truncated publication payload
SELECT amount FROM half_pair_mv;

-- query 37
-- The retained positive grace would allow the old source version if S had a valid pair.
-- @explain_not_contains=rewritten with mv: half_pair_mv
SELECT SUM(amount) AS total FROM half_pair_source WHERE amount > 0;

-- query 38
-- @retry_count=1
-- @expect_error=truncated publication payload
EXPLAIN REFRESH MATERIALIZED VIEW half_pair_mv;

-- query 39
-- @retry_count=1
-- @expect_error=truncated publication payload
REFRESH MATERIALIZED VIEW half_pair_mv;

-- query 40
-- @skip_result_check=true
SET SESSION ice_rest.incremental_refresh_enabled = false;

-- query 41
-- @retry_count=1
-- @expect_error=truncated publication payload
EXPLAIN REFRESH MATERIALIZED VIEW half_pair_mv;

-- query 42
-- @retry_count=1
-- @expect_error=DROP MATERIALIZED VIEW and recreate it
REFRESH MATERIALIZED VIEW half_pair_mv;

-- query 43
-- @skip_result_check=true
-- @result_contains=MV_HALF_PAIR_READS_AND_REFRESH_LEFT_LAKE_UNCHANGED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_half_publication.py" unchanged '${iceberg_rest_uri}' 'ns_${uuid0}' half_pair_mv "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-half-publication/${uuid0}" truncated 4

-- query 44
-- @skip_result_check=true
RESET SESSION ice_rest.incremental_refresh_enabled;
DROP MATERIALIZED VIEW half_pair_mv;
CREATE MATERIALIZED VIEW half_pair_mv GRACE PERIOD INTERVAL '1' DAY AS
SELECT amount FROM half_pair_source WHERE amount > 0;

-- query 45
-- @skip_result_check=true
-- @expect_update_count=5
-- @mv_rest_document_graph=ns_${uuid0}.half_pair_mv,publications=1,view=true,table-commits=2,full-refreshes=1,source=half_pair_source,logical-rows=5
REFRESH MATERIALIZED VIEW half_pair_mv;

-- query 46
-- @skip_result_check=true
-- @result_contains=MV_HALF_PAIR_REBUILT_WITH_PAIRED_RECORDS
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_half_publication.py" rebuilt '${iceberg_rest_uri}' 'ns_${uuid0}' half_pair_mv "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-half-publication/${uuid0}" truncated 4

-- query 47
SELECT amount FROM half_pair_mv ORDER BY amount;

-- query 48
-- The same query shape is eligible while the publication is healthy.
-- @skip_result_check=true
-- @explain_contains=rewritten with mv: half_pair_mv
SELECT SUM(amount) AS total FROM half_pair_source WHERE amount > 0;

-- query 49
-- @skip_result_check=true
INSERT INTO half_pair_source VALUES BIGINT '9';

-- query 50
-- Install wrong-source publication evidence above an intact pair.
-- @skip_result_check=true
-- @result_contains=MV_HALF_PAIR_INSTALLED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_half_publication.py" corrupt '${iceberg_rest_uri}' 'ns_${uuid0}' half_pair_mv "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-half-publication/${uuid0}" wrong-source 5

-- query 51
-- @retry_count=1
-- @expect_error=MV refresh-state has no unique source for binding occurrence
SELECT amount FROM half_pair_mv;

-- query 52
-- The retained positive grace would allow the old source version if S had a valid pair.
-- @explain_not_contains=rewritten with mv: half_pair_mv
SELECT SUM(amount) AS total FROM half_pair_source WHERE amount > 0;

-- query 53
-- @retry_count=1
-- @expect_error=MV refresh-state has no unique source for binding occurrence
EXPLAIN REFRESH MATERIALIZED VIEW half_pair_mv;

-- query 54
-- @retry_count=1
-- @expect_error=MV refresh-state has no unique source for binding occurrence
REFRESH MATERIALIZED VIEW half_pair_mv;

-- query 55
-- @skip_result_check=true
SET SESSION ice_rest.incremental_refresh_enabled = false;

-- query 56
-- @retry_count=1
-- @expect_error=MV refresh-state has no unique source for binding occurrence
EXPLAIN REFRESH MATERIALIZED VIEW half_pair_mv;

-- query 57
-- @retry_count=1
-- @expect_error=DROP MATERIALIZED VIEW and recreate it
REFRESH MATERIALIZED VIEW half_pair_mv;

-- query 58
-- @skip_result_check=true
-- @result_contains=MV_HALF_PAIR_READS_AND_REFRESH_LEFT_LAKE_UNCHANGED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_half_publication.py" unchanged '${iceberg_rest_uri}' 'ns_${uuid0}' half_pair_mv "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-half-publication/${uuid0}" wrong-source 5

-- query 59
-- @skip_result_check=true
RESET SESSION ice_rest.incremental_refresh_enabled;
DROP MATERIALIZED VIEW half_pair_mv;
CREATE MATERIALIZED VIEW half_pair_mv GRACE PERIOD INTERVAL '1' DAY AS
SELECT amount FROM half_pair_source WHERE amount > 0;

-- query 60
-- @skip_result_check=true
-- @expect_update_count=6
-- @mv_rest_document_graph=ns_${uuid0}.half_pair_mv,publications=1,view=true,table-commits=2,full-refreshes=1,source=half_pair_source,logical-rows=6
REFRESH MATERIALIZED VIEW half_pair_mv;

-- query 61
-- @skip_result_check=true
-- @result_contains=MV_HALF_PAIR_REBUILT_WITH_PAIRED_RECORDS
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_half_publication.py" rebuilt '${iceberg_rest_uri}' 'ns_${uuid0}' half_pair_mv "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-half-publication/${uuid0}" wrong-source 5

-- query 62
SELECT amount FROM half_pair_mv ORDER BY amount;

-- query 63
-- The same query shape is eligible while the publication is healthy.
-- @skip_result_check=true
-- @explain_contains=rewritten with mv: half_pair_mv
SELECT SUM(amount) AS total FROM half_pair_source WHERE amount > 0;

-- query 64
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ice_rest.ns_${uuid0}.half_pair_mv;
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}.half_pair_source;
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};
