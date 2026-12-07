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
-- @mv_rest_document_graph=ns_${uuid0}.half_pair_mv,publications=1,view=true,full-refreshes=1,source=half_pair_source,logical-rows=2,markers=clear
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
-- A trusted writer advances S.main with the original files and standard record only.
-- @skip_result_check=true
-- @result_contains=MV_HALF_PAIR_INSTALLED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_half_publication.py" corrupt '${iceberg_rest_uri}' 'ns_${uuid0}' half_pair_mv "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-half-publication/${uuid0}"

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
REFRESH MATERIALIZED VIEW half_pair_mv;

-- query 9
-- @skip_result_check=true
-- @result_contains=MV_HALF_PAIR_READS_AND_REFRESH_LEFT_LAKE_UNCHANGED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_half_publication.py" unchanged '${iceberg_rest_uri}' 'ns_${uuid0}' half_pair_mv "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-half-publication/${uuid0}"

-- query 10
-- @skip_result_check=true
ALTER MATERIALIZED VIEW half_pair_mv EXECUTE rebuild;

-- query 11
-- @skip_result_check=true
-- @result_contains=MV_HALF_PAIR_REBUILT_WITH_PAIRED_RECORDS
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/mv_half_publication.py" rebuilt '${iceberg_rest_uri}' 'ns_${uuid0}' half_pair_mv "${NOVAROCKS_WORKSPACE_ROOT:-.}/logs/sql-mv-half-publication/${uuid0}"

-- query 12
SELECT amount FROM half_pair_mv ORDER BY amount;

-- query 13
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ice_rest.ns_${uuid0}.half_pair_mv;
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}.half_pair_source;
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};
