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
-- A source without a main snapshot cannot supply a full refresh. A real
-- zero-row snapshot must publish the exact endpoint, and a repeated refresh
-- must do no work. SUM and AVG retain the same independent row oracles.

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
USE ice_rest.ns_${uuid0};
SET SESSION novarocks_enable_materialized_view_rewrite = false;
CREATE MATERIALIZED VIEW readings_projection AS SELECT sensor, value FROM readings;
SET SESSION ice_rest.incremental_refresh_enabled = true;

-- query 4
-- @mv_rest_document_graph=ns_${uuid0}.readings_projection,publications=0,view=true,table-commits=2,full-refreshes=0
-- @skip_result_check=true
-- @result_contains=MV refresh: FirstRefresh
-- @result_contains=Published policy applied: NoPublication
EXPLAIN REFRESH MATERIALIZED VIEW readings_projection;

-- query 5
-- @skip_result_check=true
-- @expect_update_count=0
-- @mv_rest_document_graph=ns_${uuid0}.readings_projection,publications=1,view=true,table-commits=3,full-refreshes=1
REFRESH MATERIALIZED VIEW readings_projection;

-- query 6
-- @skip_result_check=true
SET SESSION ice_rest.incremental_refresh_enabled = false;

-- query 7
-- @skip_result_check=true
-- @result_contains=MV refresh: FullReplace
-- @result_contains=Reason: IncrementalRefreshDisabled
EXPLAIN REFRESH MATERIALIZED VIEW readings_projection;

-- query 8
-- @skip_result_check=true
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW readings_projection;

-- query 9
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.readings_projection,publications=2,view=true,table-commits=4,full-refreshes=2
RESET SESSION ice_rest.incremental_refresh_enabled;

-- query 10
-- @skip_result_check=true
-- @result_contains=SOURCE_MAIN_ABSENT
shell: set -eu
curl --silent --show-error --fail '${iceberg_rest_uri}/v1/namespaces/ns_${uuid0}/tables/readings' | python3 -c '
import json, sys
source = json.load(sys.stdin)["metadata"]
assert source.get("current-snapshot-id") in (None, -1) and "main" not in source.get("refs", {})
print("SOURCE_MAIN_ABSENT")
'

-- query 11
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.readings VALUES ROW('seed', 0);
DELETE FROM ice_rest.ns_${uuid0}.readings WHERE sensor = 'seed';

-- query 12
SELECT sensor, value FROM readings ORDER BY sensor;

-- query 13
-- @mv_rest_document_graph=ns_${uuid0}.readings_projection,publications=2,view=true,table-commits=4,full-refreshes=2
-- @skip_result_check=true
-- @result_contains=MV refresh: FullReplace
-- @result_contains=Reason: ChangeWindowUnavailable
EXPLAIN REFRESH MATERIALIZED VIEW readings_projection;

-- query 14
-- @skip_result_check=true
-- @expect_update_count=0
-- @mv_rest_document_graph=ns_${uuid0}.readings_projection,publications=3,view=true,table-commits=5,full-refreshes=3,source=readings,logical-rows=0,total-records=0
REFRESH MATERIALIZED VIEW readings_projection;

-- query 15
SELECT sensor, value FROM readings_projection ORDER BY sensor;

-- query 16
-- @mv_rest_document_graph=ns_${uuid0}.readings_projection,publications=3,view=true,table-commits=5,full-refreshes=3,source=readings,logical-rows=0,total-records=0
-- @skip_result_check=true
-- @result_contains=MV refresh: NoChange
EXPLAIN REFRESH MATERIALIZED VIEW readings_projection;

-- query 17
-- @skip_result_check=true
-- @expect_update_count=0
-- @mv_rest_document_graph=ns_${uuid0}.readings_projection,publications=3,view=true,table-commits=5,full-refreshes=3,source=readings,logical-rows=0,total-records=0
REFRESH MATERIALIZED VIEW readings_projection;

-- query 18
-- @skip_result_check=true
DROP MATERIALIZED VIEW readings_projection;

-- query 19
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};

-- query 20
-- The source is empty at CREATE and still empty at the first refresh.
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.readings_total,publications=0,view=true,slot-changes=0
CREATE MATERIALIZED VIEW readings_total AS SELECT sensor, SUM(value) AS total FROM readings GROUP BY sensor;

-- query 21
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.readings_total,publications=1,view=true,slot-changes=0,full-refreshes=1
REFRESH MATERIALIZED VIEW readings_total;

-- query 22
-- A view over an empty source is a view, not an error.
SELECT sensor, total FROM readings_total ORDER BY sensor;

-- query 23
-- The zero-row aggregate has a publication and is manageable.
-- @skip_result_check=true
-- @result_contains=readings_total
-- @result_contains=MANAGEABLE
SELECT * FROM system.runtime.materialized_view_states WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}';

-- query 24
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.readings VALUES ROW('a', 10), ROW('a', 20), ROW('b', 7);

-- query 25
-- The appended rows are the entire visible source. This small fixture uses
-- an ordinary cost-selected complete refresh for its second publication.
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.readings_total,publications=2,view=true,slot-changes=0,full-refreshes=2,full-refresh-last=true,logical-rows=2,total-records=2
REFRESH MATERIALIZED VIEW readings_total;

-- query 26
SELECT sensor, total FROM readings_total ORDER BY sensor;

-- query 27
-- AVG stores its state and shows its value; the two are not the same columns.
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.readings_avg,publications=0,view=true,slot-changes=0
CREATE MATERIALIZED VIEW readings_avg AS SELECT sensor, AVG(value) AS mean FROM readings GROUP BY sensor;

-- query 28
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.readings_avg,publications=1,view=true,slot-changes=0,full-refreshes=1
REFRESH MATERIALIZED VIEW readings_avg;

-- query 29
SELECT sensor, mean FROM readings_avg ORDER BY sensor;

-- query 30
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.readings VALUES ROW('a', 60), ROW('b', 3);

-- query 31
-- @skip_result_check=true
-- The entire original AVG To remains cheaper than a signed change plus repair.
-- @mv_rest_document_graph=ns_${uuid0}.readings_avg,publications=2,view=true,slot-changes=0,full-refreshes=2,full-refresh-last=true,logical-rows=2,total-records=2
REFRESH MATERIALIZED VIEW readings_avg;

-- query 32
SELECT sensor, mean FROM readings_avg ORDER BY sensor;

-- query 33
-- @cleanup=true
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS readings_projection;
DROP MATERIALIZED VIEW IF EXISTS readings_avg;
DROP MATERIALIZED VIEW IF EXISTS readings_total;
DROP TABLE ice_rest.ns_${uuid0}.readings ;
DROP SCHEMA ice_rest.ns_${uuid0};
