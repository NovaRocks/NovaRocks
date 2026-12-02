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
-- @tags=mv,iceberg,ivm,hadoop,fail_closed
-- Test Point: a managed MV is refused on a Hadoop catalog, at admission.
-- Method: attach a Hadoop catalog, create an ordinary base table in it, and
--   ask for a storage_engine='iceberg' MV over that base.
-- Scope: managed MV mutations require REST catalog conditional commits for
--   their canonical document and output attachments. Hadoop remains usable
--   for ordinary tables, but it cannot provide this management contract.
--   The refusal must leave no MV target and must not affect the base table.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_hadoop.ns_${uuid0};
CREATE TABLE ice_hadoop.ns_${uuid0}.orders (
  region VARCHAR,
  amount BIGINT
) WITH (format_version = 3);

-- Keep the source logically empty while giving lineage admission a real v3 snapshot.
INSERT INTO ice_hadoop.ns_${uuid0}.orders VALUES ROW('__rwm5_lineage_seed', 0);
DELETE FROM ice_hadoop.ns_${uuid0}.orders WHERE region = '__rwm5_lineage_seed';

-- query 2
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR,2
-- @expect_error=Catalog does not support loading Iceberg views
USE ice_hadoop.ns_${uuid0};
CREATE MATERIALIZED VIEW agg_mv_${uuid0} AS SELECT region, SUM(amount) AS s
FROM ice_hadoop.ns_${uuid0}.orders
GROUP BY region;

-- query 3
-- The refusal is an admission decision, so the base table is untouched.
-- @skip_result_check=true
INSERT INTO ice_hadoop.ns_${uuid0}.orders VALUES ROW('east', 10);

-- query 4
SELECT region, amount FROM ice_hadoop.ns_${uuid0}.orders ORDER BY region;

-- query 5
SELECT name
FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_hadoop'
  AND schema_name = 'ns_${uuid0}' AND name = 'agg_mv_${uuid0}';

-- query 6
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE ice_hadoop.ns_${uuid0}.orders ;
DROP SCHEMA ice_hadoop.ns_${uuid0};
