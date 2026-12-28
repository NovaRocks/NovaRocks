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
CREATE TABLE ${case_db}.noncurrent_probe_source (id BIGINT NOT NULL) WITH (format_version = 3);
INSERT INTO ${case_db}.noncurrent_probe_source VALUES (1);
CREATE BRANCH pinned IN TABLE ${case_db}.noncurrent_probe_source;
ALTER TABLE ${case_db}.noncurrent_probe_source EXECUTE create_tag(name => 'saved', replace => false, if_not_exists => false);
CREATE VIEW ${case_db}.noncurrent_probe_view AS SELECT id FROM ${case_db}.noncurrent_probe_source FOR VERSION AS OF 'pinned';

-- query 2
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
CREATE MATERIALIZED VIEW ${case_db}.noncurrent_probe_mv GRACE PERIOD INTERVAL '0' SECOND AS SELECT id FROM ${case_db}.noncurrent_probe_view;

-- query 3
-- @skip_result_check=true
CREATE OR REPLACE VIEW ${case_db}.noncurrent_probe_view AS SELECT id FROM ${case_db}.noncurrent_probe_source FOR VERSION AS OF 'saved';

-- query 4
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
CREATE MATERIALIZED VIEW ${case_db}.noncurrent_probe_mv GRACE PERIOD INTERVAL '0' SECOND AS SELECT id FROM ${case_db}.noncurrent_probe_view;

-- query 5
-- @skip_result_check=true
CREATE OR REPLACE VIEW ${case_db}.noncurrent_probe_view AS SELECT id FROM ${case_db}.noncurrent_probe_source FOR TIMESTAMP AS OF '2999-12-31 00:00:00';

-- query 6
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
CREATE MATERIALIZED VIEW ${case_db}.noncurrent_probe_mv GRACE PERIOD INTERVAL '0' SECOND AS SELECT id FROM ${case_db}.noncurrent_probe_view;

-- query 7
-- @skip_result_check=true
INSERT INTO ${case_db}.noncurrent_probe_source VALUES (2);
CREATE OR REPLACE VIEW ${case_db}.noncurrent_probe_view AS SELECT id FROM ${case_db}.noncurrent_probe_source;
CREATE MATERIALIZED VIEW ${case_db}.noncurrent_probe_mv GRACE PERIOD INTERVAL '0' SECOND AS SELECT id FROM ${case_db}.noncurrent_probe_view;
CREATE MATERIALIZED VIEW ${case_db}.fail_probe GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL AS SELECT id FROM ${case_db}.noncurrent_probe_view;
REFRESH MATERIALIZED VIEW ${case_db}.noncurrent_probe_mv;
REFRESH MATERIALIZED VIEW ${case_db}.fail_probe;
CREATE OR REPLACE VIEW ${case_db}.noncurrent_probe_view AS SELECT id FROM ${case_db}.noncurrent_probe_source FOR VERSION AS OF 'pinned';

-- query 8
-- @skip_result_check=true
-- @result_rows_where=matched=2
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = '${case_db}' AND name IN ('noncurrent_probe_mv', 'fail_probe')
  AND freshness = 'STALE';

-- query 9
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT * FROM ${case_db}.fail_probe;

-- query 10
-- @skip_result_check=true
-- @result_rows_where=n=1
-- @result_rows_expect=last_id=1
-- @result_rows_count=1
SELECT count(*) AS n, max(id) AS last_id FROM ${case_db}.noncurrent_probe_mv;

-- query 11
-- @skip_result_check=true
-- @result_not_contains=rewritten with mv:
EXPLAIN SELECT id FROM ${case_db}.noncurrent_probe_source;

-- query 12
-- @skip_result_check=true
-- @result_contains=Materialized view source scans must read Current
-- @mv_rest_document_graph=${case_db}.noncurrent_probe_mv,publications=1,view=true,full-refreshes=1
EXPLAIN REFRESH MATERIALIZED VIEW ${case_db}.noncurrent_probe_mv;

-- query 13
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
-- @expect_error=[sql.analyze.unsupported_query_shape] Failed analyzing stored view 'ice_rest.${case_db}.noncurrent_probe_mv'
REFRESH MATERIALIZED VIEW ${case_db}.noncurrent_probe_mv;

-- query 14
-- @skip_result_check=true
-- @mv_rest_document_graph=${case_db}.noncurrent_probe_mv,publications=1,view=true,full-refreshes=1
EXPLAIN REFRESH MATERIALIZED VIEW ${case_db}.noncurrent_probe_mv;

-- query 15
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ${case_db}.fail_probe;
DROP MATERIALIZED VIEW IF EXISTS ${case_db}.noncurrent_probe_mv;
DROP VIEW IF EXISTS ${case_db}.noncurrent_probe_view;
DROP TABLE IF EXISTS ${case_db}.noncurrent_probe_source;
