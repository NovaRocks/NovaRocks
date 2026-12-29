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

-- ANALYZE waits for its terminal durable observation before it returns. The
-- following SHOW executes immediately, without runner retry polling, and its
-- golden freezes the seven-column statistics presentation contract.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA IF NOT EXISTS ice_rest.nr_synchronous_${uuid0};

-- query 2
-- @skip_trino=statistics_collect_on_write is a NovaRocks table property.
-- @skip_result_check=true
CREATE TABLE ice_rest.nr_synchronous_${uuid0}.terminal_${uuid0} (
    k BIGINT NOT NULL,
    v BIGINT NOT NULL
) WITH (statistics_collect_on_write = false);

-- query 3
-- @only_trino=true
-- @skip_result_check=true
SET SESSION ice_rest.collect_extended_statistics_on_write = false;
CREATE TABLE ice_rest.nr_synchronous_${uuid0}.terminal_${uuid0} (
    k BIGINT NOT NULL,
    v BIGINT NOT NULL
);

-- query 4
-- @skip_result_check=true
INSERT INTO ice_rest.nr_synchronous_${uuid0}.terminal_${uuid0} VALUES
    ROW(1, 11), ROW(2, 11), ROW(3, 12);

-- query 5
-- @skip_result_check=true
ANALYZE ice_rest.nr_synchronous_${uuid0}.terminal_${uuid0} WITH (columns = ARRAY['v', 'k']);

-- query 6
SHOW STATS FOR ice_rest.nr_synchronous_${uuid0}.terminal_${uuid0};

-- query 7
-- @cleanup=true
-- @skip_result_check=true
DROP SCHEMA IF EXISTS ice_rest.nr_synchronous_${uuid0} CASCADE;
