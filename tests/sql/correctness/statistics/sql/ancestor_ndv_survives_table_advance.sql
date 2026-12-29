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

-- Statistics are published against the snapshot they measured, and the table
-- keeps moving. Previously that made them unreadable the moment a write landed.
-- This case pins the whole shape: the distinct count survives the advance and
-- says which snapshot it came from, while the row count tracks the snapshot
-- actually being queried. Collect-on-write is disabled explicitly so the
-- append advances the table without publishing a replacement current-snapshot
-- sketch; collect-on-write current-snapshot union is covered separately.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA IF NOT EXISTS ice_rest.nr_ancestor_${uuid0};

-- query 2
-- @skip_trino=statistics_collect_on_write is a NovaRocks table property.
-- @skip_result_check=true
CREATE TABLE ice_rest.nr_ancestor_${uuid0}.advance_${uuid0} (
    id BIGINT,
    k BIGINT
) WITH (statistics_collect_on_write = false);

-- query 3
-- @only_trino=true
-- @skip_result_check=true
SET SESSION ice_rest.collect_extended_statistics_on_write = false;
CREATE TABLE ice_rest.nr_ancestor_${uuid0}.advance_${uuid0} (
    id BIGINT,
    k BIGINT
);

-- query 4
-- @skip_result_check=true
INSERT INTO ice_rest.nr_ancestor_${uuid0}.advance_${uuid0} VALUES
    ROW(1, 10), ROW(2, 20), ROW(3, 30), ROW(4, 40);

-- query 5
-- Measure snapshot S.
-- @skip_result_check=true
ANALYZE ice_rest.nr_ancestor_${uuid0}.advance_${uuid0};

-- query 6
-- On S itself the sketch is published against the queried snapshot, so its
-- NDV is four and its manifest row count is four.
SHOW STATS FOR ice_rest.nr_ancestor_${uuid0}.advance_${uuid0};

-- query 7
-- Advance the table to S'. Nothing re-analyzes it.
-- @skip_result_check=true
INSERT INTO ice_rest.nr_ancestor_${uuid0}.advance_${uuid0} VALUES
    ROW(5, 50), ROW(6, 60);

-- query 8
-- The ancestor NDV remains four while current bounds and row count advance.
SHOW STATS FOR ice_rest.nr_ancestor_${uuid0}.advance_${uuid0};

-- query 9
-- The row count is not carried along with it. It comes from the queried
-- snapshot's own manifest, so it reports six rows rather than the four the
-- sketch was measured over.
-- @result_contains=6
SELECT COUNT(*) FROM ice_rest.nr_ancestor_${uuid0}.advance_${uuid0};

-- query 10
-- @skip_result_check=true
DROP TABLE ice_rest.nr_ancestor_${uuid0}.advance_${uuid0};
