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
-- Correctness owner: SHOW STATS FOR. Trino 484 E03/E04/X04/X06/X10/F09
-- and plan1.4 independently define these deterministic fixed-width inputs.
-- No candidate output supplies the expected; variable-width byte estimates
-- and renderer edge cases are protected by their P02 owner unit tests.
-- The case drops its tables; the suite owns the private REST fixture lifecycle.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.trc_stats_${uuid0};

-- query 2
-- @skip_trino=statistics_collect_on_write is a NovaRocks table property.
-- @skip_result_check=true
CREATE TABLE ice_rest.trc_stats_${uuid0}.empty_rows (k BIGINT) WITH (statistics_collect_on_write = false);
CREATE TABLE ice_rest.trc_stats_${uuid0}.sample_rows (k BIGINT, only_null BIGINT) WITH (statistics_collect_on_write = false);

-- query 3
-- @only_trino=true
-- @skip_result_check=true
SET SESSION ice_rest.collect_extended_statistics_on_write = false;
CREATE TABLE ice_rest.trc_stats_${uuid0}.empty_rows (k BIGINT);
CREATE TABLE ice_rest.trc_stats_${uuid0}.sample_rows (k BIGINT, only_null BIGINT);

-- query 4
SHOW STATS FOR ice_rest.trc_stats_${uuid0}.empty_rows;

-- query 5
-- @skip_result_check=true
-- Command completion shape is checked by the raw command-completion System scenario.
ANALYZE ice_rest.trc_stats_${uuid0}.empty_rows;

-- query 6
-- @skip_result_check=true
INSERT INTO ice_rest.trc_stats_${uuid0}.sample_rows VALUES
ROW(1, NULL), ROW(2, NULL), ROW(NULL, NULL);

-- query 7
-- Manifest facts are visible even before any NDV file exists.
-- Even an all-NULL column keeps unknown NDV until that column is analyzed.
SHOW STATS FOR ice_rest.trc_stats_${uuid0}.sample_rows;

-- query 8
-- Partial ANALYZE publishes before its rows=NULL completion.
-- @skip_result_check=true
-- Command completion shape is checked by the raw command-completion System scenario.
ANALYZE ice_rest.trc_stats_${uuid0}.sample_rows WITH (columns = ARRAY['k']);

-- query 9
SHOW STATS FOR ice_rest.trc_stats_${uuid0}.sample_rows;

-- query 10
-- @skip_result_check=true
INSERT INTO ice_rest.trc_stats_${uuid0}.sample_rows VALUES ROW(3, NULL);

-- query 11
-- The ancestor NDV stays two; current rows, null fraction and upper bound advance.
SHOW STATS FOR ice_rest.trc_stats_${uuid0}.sample_rows;

-- query 12
-- @expect_trino_error=TABLE_NOT_FOUND,USER_ERROR
SHOW STATS FOR ice_rest.trc_stats_${uuid0}.no_such_table;

-- query 13
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SHOW STATS FOR system.metadata.materialized_views;

-- query 14
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SHOW STATS FOR (SELECT 1);

-- query 15
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest.trc_stats_${uuid0}.empty_rows ;
DROP TABLE IF EXISTS ice_rest.trc_stats_${uuid0}.sample_rows ;
DROP SCHEMA IF EXISTS ice_rest.trc_stats_${uuid0};
