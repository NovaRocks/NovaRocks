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
-- @skip_result_check=true
CREATE MATERIALIZED VIEW ${case_db}.pinned_mv AS SELECT id FROM ${case_db}.noncurrent_probe_view;
REFRESH MATERIALIZED VIEW ${case_db}.pinned_mv;
CREATE MATERIALIZED VIEW ${case_db}.choice_mv AS
SELECT c.id, b.id AS from_branch, t.id AS from_tag, f.id AS from_time
FROM ${case_db}.noncurrent_probe_source c
CROSS JOIN ${case_db}.noncurrent_probe_source FOR VERSION AS OF 'pinned' b
CROSS JOIN ${case_db}.noncurrent_probe_source FOR VERSION AS OF 'saved' t
CROSS JOIN ${case_db}.noncurrent_probe_source FOR TIMESTAMP AS OF (CURRENT_TIMESTAMP - INTERVAL '0.001' SECOND) f;
REFRESH MATERIALIZED VIEW ${case_db}.choice_mv;

-- query 3
-- @expect_error=iceberg time travel: snapshot 42 not found
CREATE MATERIALIZED VIEW ${case_db}.invalid_mv AS SELECT id FROM ${case_db}.noncurrent_probe_source FOR VERSION AS OF 42;

-- query 4
-- @skip_result_check=true
INSERT INTO ${case_db}.noncurrent_probe_source VALUES (2);
REFRESH MATERIALIZED VIEW ${case_db}.choice_mv;

-- query 5
-- @skip_result_check=true
-- @result_rows_where=n=4
-- @result_rows_expect=live=6
-- @result_rows_expect=branch_total=4
-- @result_rows_expect=tag_total=4
-- @result_rows_expect=as_of=6
-- @result_rows_count=1
SELECT count(*) AS n, sum(id) AS live, sum(from_branch) AS branch_total,
       sum(from_tag) AS tag_total, sum(from_time) AS as_of FROM ${case_db}.choice_mv;

-- query 6
-- @skip_result_check=true
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW ${case_db}.pinned_mv;

-- query 7
-- @skip_result_check=true
DROP MATERIALIZED VIEW ${case_db}.pinned_mv;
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
-- @result_contains=MV refresh:
-- @mv_rest_document_graph=${case_db}.noncurrent_probe_mv,publications=1,view=true,full-refreshes=1
EXPLAIN REFRESH MATERIALIZED VIEW ${case_db}.noncurrent_probe_mv;

-- query 13
-- @skip_result_check=true
-- @expect_update_count=1
REFRESH MATERIALIZED VIEW ${case_db}.noncurrent_probe_mv;

-- query 14
-- @skip_result_check=true
-- @result_rows_where=matched=1
-- @result_rows_count=1
-- @mv_rest_document_graph=${case_db}.noncurrent_probe_mv,publications=2,view=true,full-refreshes=2,binding-changes=1,full-refresh-last=true
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = '${case_db}'
  AND name = 'noncurrent_probe_mv' AND freshness = 'FRESH';

-- query 15
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ${case_db}.choice_mv;
DROP MATERIALIZED VIEW IF EXISTS ${case_db}.pinned_mv;
DROP MATERIALIZED VIEW IF EXISTS ${case_db}.invalid_mv;
DROP MATERIALIZED VIEW IF EXISTS ${case_db}.fail_probe;
DROP MATERIALIZED VIEW IF EXISTS ${case_db}.noncurrent_probe_mv;
DROP VIEW IF EXISTS ${case_db}.noncurrent_probe_view;
DROP TABLE IF EXISTS ${case_db}.noncurrent_probe_source;
