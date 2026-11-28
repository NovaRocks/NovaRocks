-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0.
--
-- @sequential=true
-- @tags=mv,iceberg,rest,minio,storage-contract,document-retention
-- Two real refreshes share B/D/L while each publication has a distinct P. The runner
-- reads the isolated REST table metadata before cleanup, not a mocked graph.

-- query 1
-- @skip_result_check=true

-- query 2
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};

-- query 3
-- @skip_result_check=true
CREATE TABLE ice_rest.ns_${uuid0}.fact (k VARCHAR, v BIGINT) WITH (format_version = 3);

-- query 4
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.fact VALUES ROW('east', 10);

-- query 5
-- @tags=mv,iceberg,rest,minio,storage-contract,document-retention
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.mv_graph,publications=0,slot-changes=0
USE ice_rest.ns_${uuid0};
CREATE MATERIALIZED VIEW mv_graph WITH (refresh_policy = 'MANUAL') AS SELECT k, v FROM fact;

-- query 6
-- @tags=mv,iceberg,rest,minio,storage-contract,document-retention
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.mv_graph,publications=1,slot-changes=0,full-refreshes=1
REFRESH MATERIALIZED VIEW mv_graph;

-- query 7
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.fact VALUES ROW('east', 20);

-- query 8
-- @result_contains=MV refresh: FullReplace
EXPLAIN REFRESH MATERIALIZED VIEW mv_graph;

-- query 9
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW mv_graph;

-- query 10
-- @mv_rest_document_graph=ns_${uuid0}.mv_graph,publications=2,slot-changes=0,full-refreshes=2,full-refresh-last=true
-- @skip_result_check=true
-- @result_contains=east
-- @result_contains=10
-- @result_contains=20
SELECT k, v FROM mv_graph ORDER BY k, v;

-- query 11
-- @cleanup=true
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
DROP MATERIALIZED VIEW mv_graph;
DROP TABLE ice_rest.ns_${uuid0}.fact ;
DROP SCHEMA ice_rest.ns_${uuid0};
