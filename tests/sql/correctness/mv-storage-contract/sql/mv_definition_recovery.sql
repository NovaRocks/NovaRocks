-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0.
--
-- @sequential=true
-- @order_sensitive=true
-- @tags=mv,iceberg,storage-contract

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
USE ice_rest.ns_${uuid0};
SET SESSION novarocks_enable_materialized_view_rewrite = false;
CREATE TABLE source_table (id BIGINT NOT NULL, v BIGINT) WITH (format_version = 3);
INSERT INTO source_table VALUES (1, 10);
CREATE MATERIALIZED VIEW target_mv AS SELECT id, v FROM source_table;
ALTER TABLE source_table RENAME COLUMN v TO lost;

-- query 2
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
REFRESH MATERIALIZED VIEW target_mv;

-- query 3
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.target_mv,publications=0,view=true,table-commits=2,markers=invalid-definition-binding
SELECT 1;

-- query 4
-- @skip_result_check=true
ALTER TABLE source_table RENAME COLUMN lost TO v;

-- query 5
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.target_mv,publications=1,view=true,table-commits=4,full-refreshes=1,source=source_table,logical-rows=1,markers=clear
REFRESH MATERIALIZED VIEW target_mv;

-- query 6
SELECT id, v FROM target_mv ORDER BY id;

-- query 7
-- @skip_result_check=true
INSERT INTO source_table VALUES (2, 20);
ALTER TABLE source_table RENAME COLUMN v TO lost;

-- query 8
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
REFRESH MATERIALIZED VIEW target_mv;

-- query 9
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.target_mv,publications=1,view=true,table-commits=5,full-refreshes=1,markers=invalid-definition-publication
SELECT 1;

-- query 10
-- @skip_result_check=true
ALTER TABLE source_table RENAME COLUMN lost TO v;

-- query 11
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.target_mv,publications=2,view=true,table-commits=7,full-refreshes=2,full-refresh-last=true,source=source_table,logical-rows=2,markers=clear
REFRESH MATERIALIZED VIEW target_mv;

-- query 12
SELECT id, v FROM target_mv ORDER BY id;

-- query 13
SELECT id, v FROM source_table ORDER BY id;

-- query 14
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ns_${uuid0}.target_mv;
DROP TABLE IF EXISTS ns_${uuid0}.source_table;
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};
