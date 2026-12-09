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

-- @order_sensitive=true
-- Validate Iceberg MV target catalog semantics against REST catalog:
-- - V names its own private Iceberg result table in the selected namespace
-- - CREATE leaves S empty; direct reads expand V until REFRESH publishes
-- - refresh resolves an unqualified raw source with the frozen creation database,
--   not the target namespace
-- - SHOW/REFRESH/DROP use NovaRocks relationship metadata
-- - existing target and non-Iceberg current catalog fail fast

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest_mv.analytics_${uuid0};
CREATE SCHEMA ice_rest_mv.sales_${uuid0};
CREATE TABLE ice_rest_mv.sales_${uuid0}.orders_${uuid0} (
  id INT,
  name VARCHAR
) WITH (format_version = 3);
INSERT INTO ice_rest_mv.sales_${uuid0}.orders_${uuid0}
VALUES ROW(1, 'a'), ROW(2, 'b');
USE ice_rest_mv.sales_${uuid0};

-- query 2
-- @skip_result_check=true
CREATE MATERIALIZED VIEW analytics_${uuid0}.mv_orders_${uuid0} AS SELECT /* effective raw source */ id, name
FROM orders_${uuid0};

-- query 3
SELECT COUNT(*) AS n FROM analytics_${uuid0}.mv_orders_${uuid0};

-- query 4
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW analytics_${uuid0}.mv_orders_${uuid0};

-- query 5
SELECT id, name FROM analytics_${uuid0}.mv_orders_${uuid0} ORDER BY id;

-- query 6
-- @result_contains=mv_orders_
SELECT * FROM system.runtime.materialized_view_states WHERE catalog_name = 'ice_rest_mv';

-- query 7
-- @expect_error=Existing table is not a Materialized View
CREATE TABLE analytics_${uuid0}.mv_conflict_${uuid0} (id INT);
CREATE MATERIALIZED VIEW analytics_${uuid0}.mv_conflict_${uuid0} AS SELECT id FROM orders_${uuid0};

-- query 8
-- @skip_result_check=true
DROP TABLE analytics_${uuid0}.mv_conflict_${uuid0};

-- query 9
-- @expect_error=requires current Iceberg catalog context
USE default_catalog.default;
CREATE MATERIALIZED VIEW mv_bad_${uuid0} AS SELECT id
FROM ice_rest_mv.sales_${uuid0}.orders_${uuid0};

-- query 10
-- @skip_result_check=true
USE ice_rest_mv.sales_${uuid0};
DROP MATERIALIZED VIEW analytics_${uuid0}.mv_orders_${uuid0};

-- query 11
-- @expect_trino_error=TABLE_NOT_FOUND,USER_ERROR
SELECT COUNT(*) FROM analytics_${uuid0}.mv_orders_${uuid0};

-- query 12
-- @cleanup=true
-- @skip_result_check=true
USE ice_rest_mv.analytics_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS analytics_${uuid0}.mv_orders_${uuid0};
DROP TABLE IF EXISTS ice_rest_mv.analytics_${uuid0}.mv_conflict_${uuid0};
DROP TABLE IF EXISTS ice_rest_mv.sales_${uuid0}.orders_${uuid0};
DROP SCHEMA IF EXISTS ice_rest_mv.analytics_${uuid0};
DROP SCHEMA IF EXISTS ice_rest_mv.sales_${uuid0};
