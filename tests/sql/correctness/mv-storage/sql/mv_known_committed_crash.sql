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
-- The runner kills FE after the verified publication and before client completion.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.orders (k1 INT NOT NULL, v1 BIGINT) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES ROW(1, 10), ROW(2, 20);
USE ice_rest.ns_${uuid0};
CREATE MATERIALIZED VIEW orders_mv AS SELECT k1, v1 FROM orders;

-- query 2
-- @kill_fe_after_mv_known_committed=true
-- @expect_error=Trino transport failure
REFRESH MATERIALIZED VIEW ice_rest.ns_${uuid0}.orders_mv;

-- query 3
-- @retry_count=30
-- @retry_interval_ms=500
-- @skip_result_check=true
-- @result_contains=10
SELECT k1, v1 FROM ice_rest.ns_${uuid0}.orders_mv ORDER BY k1;

-- query 4
-- The replacement FE observes the original publication.
-- @skip_result_check=true
-- @retry_count=40
-- @retry_interval_ms=250
-- @result_rows_where=name=orders_mv
-- @result_rows_count=1
-- @result_rows_expect=data_eligibility=SERVABLE
SELECT name, data_eligibility FROM system.runtime.materialized_view_states
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name = 'orders_mv';

-- query 5
-- @skip_result_check=true
-- @result_contains=MV refresh: NoChange
EXPLAIN REFRESH MATERIALIZED VIEW ice_rest.ns_${uuid0}.orders_mv;

-- query 6
-- @mv_rest_document_graph=ns_${uuid0}.orders_mv,publications=1,view=true,slot-changes=0,full-refreshes=1
-- @expect_update_count=0
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW ice_rest.ns_${uuid0}.orders_mv;

-- query 7
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
CREATE TABLE orders_agg (region VARCHAR, amount BIGINT) WITH (format_version = 3);
INSERT INTO orders_agg VALUES ROW('east', 10), ROW('east', 20), ROW('west', 7);
CREATE MATERIALIZED VIEW orders_total AS SELECT region, SUM(amount) AS total FROM orders_agg GROUP BY region;

-- query 8
-- Verify the same crash boundary for a private aggregate target.
-- @kill_fe_after_mv_known_committed=true
-- @expect_error_tier=drift
-- @expect_error=Trino transport failure
REFRESH MATERIALIZED VIEW ice_rest.ns_${uuid0}.orders_total;

-- query 9
-- The published result is there, found from the lake by the next process.
-- @retry_count=40
-- @retry_interval_ms=250
SELECT region, total
FROM ice_rest.ns_${uuid0}.orders_total
ORDER BY region;

-- query 10
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};

-- query 11
-- @retry_count=40
-- @retry_interval_ms=250
-- @skip_result_check=true
-- @result_contains=orders_total
SELECT * FROM system.runtime.materialized_view_states WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}';

-- query 12
-- Refresh the exact named publication through the replacement FE at the same
-- source endpoint. The published data and management remain observable.
-- @mv_rest_document_graph=ns_${uuid0}.orders_total,publications=1,view=true,slot-changes=0,full-refreshes=1
-- @expect_update_count=0
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW ice_rest.ns_${uuid0}.orders_total;

-- query 13
-- @cleanup=true
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
DROP MATERIALIZED VIEW orders_total;
DROP TABLE orders_agg;
DROP MATERIALIZED VIEW orders_mv;
DROP TABLE ice_rest.ns_${uuid0}.orders ;
DROP SCHEMA ice_rest.ns_${uuid0};
