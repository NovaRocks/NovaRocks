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
SET SESSION novarocks_enable_materialized_view_rewrite = false;
CREATE TABLE orders (id BIGINT NOT NULL, label VARCHAR) WITH (format_version = 2);
INSERT INTO orders VALUES ROW(1, 'old'), ROW(2, 'keep');
CREATE MATERIALIZED VIEW order_labels AS SELECT label FROM orders;
REFRESH MATERIALIZED VIEW order_labels;

-- query 2
-- @imv_equivalence_check=order_labels
SELECT label FROM order_labels ORDER BY label;

-- query 3
-- @skip_result_check=true
INSERT INTO orders VALUES ROW(3, 'new');
REFRESH MATERIALIZED VIEW order_labels;

-- query 4
-- @imv_equivalence_check=order_labels
SELECT label FROM order_labels ORDER BY label;

-- query 5
-- @skip_result_check=true
CREATE TABLE measures (id BIGINT, amount BIGINT) WITH (format_version = 2);
INSERT INTO measures VALUES (1,100),(2,200);
CREATE MATERIALIZED VIEW totals AS SELECT sum(amount) AS total, count(*) AS n FROM measures;
REFRESH MATERIALIZED VIEW totals;

-- query 6
SELECT total, n FROM totals;

-- query 7
-- @skip_result_check=true
DELETE FROM measures WHERE id = 1;
INSERT INTO measures VALUES (3,50);
REFRESH MATERIALIZED VIEW totals;

-- query 8
SELECT total, n FROM totals;

-- query 9
-- @skip_result_check=true
INSERT INTO measures VALUES (3,50);
REFRESH MATERIALIZED VIEW totals;

-- query 10
SELECT total, n FROM totals;

-- query 11
-- @skip_result_check=true
SET SESSION ice_rest.incremental_refresh_enabled = false;
REFRESH MATERIALIZED VIEW totals;

-- query 12
SELECT total, n FROM totals;

-- query 13
-- @cleanup=true
-- @skip_result_check=true
RESET SESSION ice_rest.incremental_refresh_enabled;
DROP MATERIALIZED VIEW IF EXISTS totals;
DROP TABLE IF EXISTS measures;
DROP MATERIALIZED VIEW IF EXISTS order_labels;
DROP TABLE IF EXISTS orders;
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};
