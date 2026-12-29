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

-- This case proves the stable SQL-visible half of same-name replacement: a
-- newly created physical table must not expose the predecessor's artifact.
-- ANALYZE is synchronous, so one runner session cannot deterministically
-- interleave DROP/CREATE between capture and worker rebind. Do not assert
-- STALE/TARGET_REPLACED here; that typed race is covered by frontend tests.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA IF NOT EXISTS ice_rest.nr_replaced_${uuid0};

-- query 2
-- @skip_trino=statistics_collect_on_write is a NovaRocks table property.
-- @skip_result_check=true
CREATE TABLE ice_rest.nr_replaced_${uuid0}.same_name_${uuid0} (
    k BIGINT NOT NULL
) WITH (statistics_collect_on_write = false);

-- query 3
-- @only_trino=true
-- @skip_result_check=true
SET SESSION ice_rest.collect_extended_statistics_on_write = false;
CREATE TABLE ice_rest.nr_replaced_${uuid0}.same_name_${uuid0} (
    k BIGINT NOT NULL
);

-- query 4
-- @skip_result_check=true
INSERT INTO ice_rest.nr_replaced_${uuid0}.same_name_${uuid0} VALUES
    ROW(37);

-- query 5
-- @skip_result_check=true
ANALYZE ice_rest.nr_replaced_${uuid0}.same_name_${uuid0} WITH (columns = ARRAY['k']);

-- query 6
-- The REST ANALYZE has published before the next statement can read NDV.
-- @result_rows_where=column_name=k
-- @result_rows_count=1
-- @result_rows_expect=distinct_values_count=1.0
-- @result_rows_expect=low_value=37
-- @result_rows_expect=high_value=37
-- @skip_result_check=true
SHOW STATS FOR ice_rest.nr_replaced_${uuid0}.same_name_${uuid0};

-- query 7
-- @skip_result_check=true
DROP TABLE ice_rest.nr_replaced_${uuid0}.same_name_${uuid0} ;

-- query 8
-- @skip_trino=statistics_collect_on_write is a NovaRocks table property.
-- @skip_result_check=true
CREATE TABLE ice_rest.nr_replaced_${uuid0}.same_name_${uuid0} (
    k BIGINT NOT NULL
) WITH (statistics_collect_on_write = false);

-- query 9
-- @only_trino=true
-- @skip_result_check=true
CREATE TABLE ice_rest.nr_replaced_${uuid0}.same_name_${uuid0} (
    k BIGINT NOT NULL
);

-- query 10
-- @skip_result_check=true
INSERT INTO ice_rest.nr_replaced_${uuid0}.same_name_${uuid0} VALUES
    ROW(99);

-- query 11
-- The current table has a new physical identity. It must not inherit the
-- predecessor's NDV or bounds for the former value 37.
SHOW STATS FOR ice_rest.nr_replaced_${uuid0}.same_name_${uuid0};

-- query 12
-- @skip_result_check=true
DROP TABLE ice_rest.nr_replaced_${uuid0}.same_name_${uuid0};
