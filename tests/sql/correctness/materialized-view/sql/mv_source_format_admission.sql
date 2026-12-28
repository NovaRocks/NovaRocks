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
-- Direct and indirect definition sources must use Iceberg v2 or v3.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
-- Default Iceberg format (currently v2, no row-lineage).
CREATE TABLE ice_rest.ns_${uuid0}.orders_v2 (
  order_id INT,
  amount BIGINT
);
INSERT INTO ice_rest.ns_${uuid0}.orders_v2 VALUES ROW(1, 10);
-- Explicit v3 base without any lineage property.
CREATE TABLE ice_rest.ns_${uuid0}.orders_v3_no_lineage (
  order_id INT,
  amount BIGINT
) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.orders_v3_no_lineage VALUES ROW(1, 10);
CREATE TABLE ice_rest.ns_${uuid0}.orders_v1 (
  order_id INT,
  amount BIGINT
) WITH (format_version = 1);
INSERT INTO ice_rest.ns_${uuid0}.orders_v1 VALUES ROW(1, 10);

USE ice_rest.ns_${uuid0};

-- query 2
-- @skip_result_check=true
CREATE MATERIALIZED VIEW mv_over_v2 AS SELECT order_id, amount FROM orders_v2;

-- query 3
-- @skip_result_check=true
CREATE MATERIALIZED VIEW mv_over_v3_no_lineage AS SELECT order_id, amount FROM orders_v3_no_lineage;

-- query 4
-- @expect_sql_code=query.execution.invalid_data
-- @expect_error=Iceberg format-version=2 or 3
CREATE MATERIALIZED VIEW mv_over_v1 AS SELECT order_id, amount FROM orders_v1;

-- query 5
-- @skip_result_check=true
CREATE VIEW through_v1 AS SELECT order_id FROM orders_v1;
REFRESH MATERIALIZED VIEW mv_over_v2;

-- query 6
-- @expect_sql_code=query.execution.invalid_data
-- @expect_error=Iceberg format-version=2 or 3
CREATE MATERIALIZED VIEW indirect_v1 AS SELECT order_id FROM through_v1;

-- query 7
-- @expect_sql_code=query.execution.invalid_data
-- @expect_error=Iceberg format-version=2 or 3
CREATE OR REPLACE MATERIALIZED VIEW mv_over_v2 AS SELECT order_id, amount FROM orders_v1;

-- query 8
SELECT order_id, amount FROM mv_over_v2;

-- query 9
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS indirect_v1;
DROP VIEW IF EXISTS through_v1;
DROP MATERIALIZED VIEW IF EXISTS mv_over_v1;
DROP MATERIALIZED VIEW IF EXISTS mv_over_v2;
DROP MATERIALIZED VIEW IF EXISTS mv_over_v3_no_lineage;
DROP TABLE ice_rest.ns_${uuid0}.orders_v1;
DROP TABLE ice_rest.ns_${uuid0}.orders_v2 ;
DROP TABLE ice_rest.ns_${uuid0}.orders_v3_no_lineage ;
DROP SCHEMA ice_rest.ns_${uuid0};
