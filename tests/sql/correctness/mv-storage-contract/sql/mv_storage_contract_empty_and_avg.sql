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
-- @tags=mv,iceberg,rest,minio,storage-contract
-- Test Objective:
-- Two publication shapes the storage contract has to carry on the product
-- topology:
--   1. A view over an empty source. Its first refresh produces nothing and
--      must still publish: the view exists, is readable, and has a
--      publication to be rewritten against. A target left without a snapshot
--      would have no version to report and nothing to refresh from later.
--   2. AVG. Private aggregate state must yield the exact published averages
--      from the visible columns.

-- query 1
-- @skip_result_check=true

-- query 2
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};

-- query 3
-- @skip_result_check=true
CREATE TABLE ice_rest.ns_${uuid0}.readings (
  sensor VARCHAR,
  value BIGINT
) WITH (format_version = 3);
-- A source without any snapshot has no exact read point. Leave a current
-- snapshot whose visible rows are empty, so the first refresh can publish a
-- proven zero-row result rather than skip an unversioned source.
INSERT INTO ice_rest.ns_${uuid0}.readings VALUES ROW('seed', 0);
DELETE FROM ice_rest.ns_${uuid0}.readings WHERE sensor = 'seed';

-- query 4
-- @skip_result_check=true

-- query 5
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};

-- query 6
-- The source is empty at CREATE and still empty at the first refresh.
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.readings_total,publications=0,view=true,slot-changes=0
CREATE MATERIALIZED VIEW readings_total AS SELECT sensor, SUM(value) AS total FROM readings GROUP BY sensor;

-- query 7
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.readings_total,publications=1,view=true,slot-changes=0,full-refreshes=1
REFRESH MATERIALIZED VIEW readings_total;

-- query 8
-- A view over an empty source is a view, not an error.
SELECT sensor, total FROM readings_total ORDER BY sensor;

-- query 9
-- It has a publication, so it is manageable rather than stuck.
-- @skip_result_check=true
-- @result_contains=readings_total
-- @result_contains=MANAGEABLE
SELECT * FROM system.runtime.materialized_view_states WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}';

-- query 10
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.readings VALUES ROW('a', 10), ROW('a', 20), ROW('b', 7);

-- query 11
-- The appended rows are the entire visible source. This small fixture uses
-- an ordinary cost-selected complete refresh for its second publication.
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.readings_total,publications=2,view=true,slot-changes=0,full-refreshes=2,full-refresh-last=true,logical-rows=2,total-records=2
REFRESH MATERIALIZED VIEW readings_total;

-- query 12
SELECT sensor, total FROM readings_total ORDER BY sensor;

-- query 13
-- AVG stores its state and shows its value; the two are not the same columns.
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.readings_avg,publications=0,view=true,slot-changes=0
CREATE MATERIALIZED VIEW readings_avg AS SELECT sensor, AVG(value) AS mean FROM readings GROUP BY sensor;

-- query 14
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.readings_avg,publications=1,view=true,slot-changes=0,full-refreshes=1
REFRESH MATERIALIZED VIEW readings_avg;

-- query 15
SELECT sensor, mean FROM readings_avg ORDER BY sensor;

-- query 16
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.readings VALUES ROW('a', 60), ROW('b', 3);

-- query 17
-- @skip_result_check=true
-- The entire original AVG To remains cheaper than a signed change plus repair.
-- @mv_rest_document_graph=ns_${uuid0}.readings_avg,publications=2,view=true,slot-changes=0,full-refreshes=2,full-refresh-last=true,logical-rows=2,total-records=2
REFRESH MATERIALIZED VIEW readings_avg;

-- query 18
SELECT sensor, mean FROM readings_avg ORDER BY sensor;

-- query 19
-- @cleanup=true
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS readings_avg;
DROP MATERIALIZED VIEW IF EXISTS readings_total;
DROP TABLE ice_rest.ns_${uuid0}.readings ;
DROP SCHEMA ice_rest.ns_${uuid0};

-- query 20
-- @cleanup=true
-- @skip_result_check=true
-- Dropping the attachment matters: two attachments onto one warehouse make the
-- same physical MV discoverable under two catalog names, and its management
-- binds to whichever attachment discovered it first -- so the next case's
-- status query, which names its own catalog, would find nothing.
