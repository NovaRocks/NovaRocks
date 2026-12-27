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

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
USE ice_rest.ns_${uuid0};
CREATE VIEW default_catalog.default.local_${uuid0} AS SELECT 7 AS v;
CREATE VIEW default_catalog.default.local_${uuid0}_nested AS SELECT v FROM default_catalog.default.local_${uuid0};
CREATE VIEW saved_value AS SELECT 4 AS v;
CREATE MATERIALIZED VIEW visible_value AS SELECT v FROM saved_value;
REFRESH MATERIALIZED VIEW visible_value;

-- query 2
SELECT v FROM default_catalog.default.local_${uuid0}_nested;

-- query 3
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
-- @expect_error=[sql.analyze.unsupported_expression] Materialized view definition cannot reference session view
CREATE MATERIALIZED VIEW rejected_local AS SELECT v FROM default_catalog.default.local_${uuid0};

-- query 4
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
-- @expect_error=[sql.analyze.unsupported_expression] Materialized view definition cannot reference session view
CREATE MATERIALIZED VIEW rejected_nested AS SELECT v FROM (SELECT v FROM default_catalog.default.local_${uuid0}_nested) t;

-- query 5
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
-- @expect_error=[sql.analyze.unsupported_expression] Materialized view definition cannot reference session view
CREATE OR REPLACE MATERIALIZED VIEW visible_value AS SELECT v FROM default_catalog.default.local_${uuid0};

-- query 6
SELECT v FROM visible_value;

-- query 7
SELECT name FROM system.metadata.materialized_views WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' ORDER BY name;

-- query 8
-- @skip_result_check=true
CREATE OR REPLACE VIEW saved_value AS SELECT 9 AS v;

-- query 9
SELECT freshness FROM system.metadata.materialized_views WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name = 'visible_value';

-- query 10
SELECT v FROM visible_value;

-- query 11
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW visible_value;

-- query 12
SELECT v FROM visible_value;

-- query 13
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS visible_value;
DROP MATERIALIZED VIEW IF EXISTS rejected_local;
DROP MATERIALIZED VIEW IF EXISTS rejected_nested;
DROP VIEW IF EXISTS saved_value;
DROP VIEW IF EXISTS default_catalog.default.local_${uuid0}_nested;
DROP VIEW IF EXISTS default_catalog.default.local_${uuid0};
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};
