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
-- Test Objective:
-- Publish two views and restart. Exercise discovery on the statement that
-- explicitly requests a catalog inventory. Its namespace listing fails, and
-- the following named lookup still serves the previously published result.
-- After another restart, a healthy inventory finds both views.

-- query 1
-- @skip_result_check=true

-- query 2
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};

-- query 3
-- @skip_result_check=true
CREATE TABLE ice_rest.ns_${uuid0}.orders (
  region VARCHAR,
  amount BIGINT
) WITH (format_version = 3);

-- query 4
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES ROW('east', 10), ROW('east', 20), ROW('west', 7);

-- query 5
-- @skip_result_check=true

-- query 6
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};

-- query 7
-- @skip_result_check=true
CREATE MATERIALIZED VIEW a_total AS SELECT region, SUM(amount) AS total FROM orders GROUP BY region;

-- query 8
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW a_total;

-- query 9
-- @skip_result_check=true
CREATE MATERIALIZED VIEW z_count AS SELECT region, COUNT(*) AS rows_in FROM orders GROUP BY region;

-- query 10
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW z_count;

-- query 11
-- @skip_result_check=true
-- @result_contains=a_total
-- @result_contains=z_count
USE ice_rest.ns_${uuid0};
SELECT * FROM system.runtime.materialized_view_states WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}';

-- query 12
-- Hold the replacement FE before its first background catalog request.
-- @restart_fe_after_step=true
-- @skip_result_check=true
SELECT 1;

-- query 13
-- @tags=test-capability:mv-index-first-scan-hold
-- The catalog-wide inventory actually requests the namespace listing.
-- @publication_catalog_fault=namespace-list,incomplete-discovery
-- @expect_trino_error=REMOTE_TASK_ERROR,INTERNAL_ERROR
-- @expect_error=[query.execution.dependency] pure compilation failed in its source domain
SELECT name FROM system.runtime.materialized_view_states
WHERE catalog_name = 'ice_rest';

-- query 14
-- The exact named lookup still serves the previously published result.
-- @retry_count=40
-- @retry_interval_ms=250
SELECT region, total
FROM ice_rest.ns_${uuid0}.a_total
ORDER BY region;

-- query 15
-- Repeat the ordinary restart before requesting a healthy inventory.
-- @restart_fe_after_step=true
-- @skip_result_check=true
SELECT 1;

-- query 16
-- The requested inventory reads both views from the healthy catalog.
-- @retry_count=40
-- @retry_interval_ms=250
-- @skip_result_check=true
-- @result_contains=z_count
-- @result_contains=a_total
USE ice_rest.ns_${uuid0};
SELECT * FROM system.runtime.materialized_view_states WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}';

-- query 17
-- Point management status comes from the exact named publication after restart.
-- @skip_result_check=true
-- @result_rows_where=name=a_total
-- @result_rows_count=1
-- @result_rows_expect=data_eligibility=SERVABLE
SELECT name, data_eligibility FROM system.runtime.materialized_view_states
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name = 'a_total';

-- query 18
SELECT region, rows_in
FROM ice_rest.ns_${uuid0}.z_count
ORDER BY region;

-- query 19
-- @mv_rest_document_graph=ns_${uuid0}.a_total,publications=1,view=true,slot-changes=0,full-refreshes=1
-- @expect_update_count=0
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW ice_rest.ns_${uuid0}.a_total;

-- query 20
-- @mv_rest_document_graph=ns_${uuid0}.z_count,publications=1,view=true,slot-changes=0,full-refreshes=1
-- @expect_update_count=0
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW ice_rest.ns_${uuid0}.z_count;

-- query 21
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
DROP MATERIALIZED VIEW z_count;
DROP MATERIALIZED VIEW a_total;
DROP TABLE ice_rest.ns_${uuid0}.orders ;
DROP SCHEMA ice_rest.ns_${uuid0};
-- Dropping the attachment matters: two attachments onto one warehouse make the
-- same physical MV discoverable under two catalog names, and its management
-- binds to whichever attachment discovered it first -- so the next case's
-- status query, which names its own catalog, would find nothing.
