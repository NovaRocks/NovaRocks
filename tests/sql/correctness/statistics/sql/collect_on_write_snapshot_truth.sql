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
-- This case reads REST-catalog metadata so it proves the StatisticsFile attachment,
-- not merely a frontend presentation. Each check lists the snapshots in commit order
-- with the distinct counts that their own StatisticsFile registers.

-- @skip_trino=The case checks when NovaRocks writes statistics files for a NovaRocks table property.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA IF NOT EXISTS ice_rest.nr_collect_on_write_${uuid0};

-- query 2
-- Start with maintenance disabled so this nonempty parent deliberately has no
-- Puffin. Enabling it for the second append must not publish an NDV that only
-- describes the second row.
-- @skip_result_check=true
CREATE TABLE ice_rest.nr_collect_on_write_${uuid0}.cow_missing_parent_${uuid0} (
    id BIGINT,
    k BIGINT
) WITH (statistics_collect_on_write = false);

-- query 3
-- @skip_result_check=true
INSERT INTO ice_rest.nr_collect_on_write_${uuid0}.cow_missing_parent_${uuid0} VALUES ROW(1, 10);

-- query 4
-- @skip_result_check=true
ALTER TABLE ice_rest.nr_collect_on_write_${uuid0}.cow_missing_parent_${uuid0} SET PROPERTIES statistics_collect_on_write = true;

-- query 5
-- @skip_result_check=true
INSERT INTO ice_rest.nr_collect_on_write_${uuid0}.cow_missing_parent_${uuid0} VALUES ROW(2, 20);

-- query 6
-- @result_contains=SKETCHES 1:- 2:-
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' 'nr_collect_on_write_${uuid0}' 'cow_missing_parent_${uuid0}' sketches

-- query 7
-- Seed one authoritative parent through the ordinary aggregate ANALYZE path.
-- @skip_result_check=true
ANALYZE ice_rest.nr_collect_on_write_${uuid0}.cow_missing_parent_${uuid0};

-- query 8
-- With a compatible parent sketch, collect-on-write must publish the union for
-- the same newly committed snapshot. Duplicate values exercise Theta union
-- instead of making the expected NDV equal to the number of written rows.
-- @skip_result_check=true
INSERT INTO ice_rest.nr_collect_on_write_${uuid0}.cow_missing_parent_${uuid0}
VALUES ROW(2, 20), ROW(3, 30);

-- query 9
-- @result_contains=SKETCHES 1:- 2:id=2,k=2 3:id=3,k=3
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' 'nr_collect_on_write_${uuid0}' 'cow_missing_parent_${uuid0}' sketches

-- query 10
-- Repair from the full table and then append again. This alternation exercises
-- both producers without changing the published Puffin contract.
-- @skip_result_check=true
ANALYZE ice_rest.nr_collect_on_write_${uuid0}.cow_missing_parent_${uuid0};

-- query 11
-- @skip_result_check=true
INSERT INTO ice_rest.nr_collect_on_write_${uuid0}.cow_missing_parent_${uuid0}
VALUES ROW(4, 40);

-- query 12
-- @result_contains=SKETCHES 1:- 2:id=2,k=2 3:id=3,k=3 4:id=4,k=4
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' 'nr_collect_on_write_${uuid0}' 'cow_missing_parent_${uuid0}' sketches

-- query 13
-- DELETE must not reseat this current StatisticsFile onto its new snapshot.
-- @skip_result_check=true
DELETE FROM ice_rest.nr_collect_on_write_${uuid0}.cow_missing_parent_${uuid0} WHERE id = 1;

-- query 14
-- @result_contains=SKETCHES 1:- 2:id=2,k=2 3:id=3,k=3 4:id=4,k=4 5:-
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' 'nr_collect_on_write_${uuid0}' 'cow_missing_parent_${uuid0}' sketches

-- query 15
-- The next INSERT continues from the sketches before the DELETE. The deleted
-- value stays counted until the ANALYZE below.
-- @skip_result_check=true
INSERT INTO ice_rest.nr_collect_on_write_${uuid0}.cow_missing_parent_${uuid0}
VALUES ROW(5, 50);

-- query 16
-- @result_contains=SKETCHES 1:- 2:id=2,k=2 3:id=3,k=3 4:id=4,k=4 5:- 6:id=5,k=5
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' 'nr_collect_on_write_${uuid0}' 'cow_missing_parent_${uuid0}' sketches

-- query 17
-- A full ANALYZE after an ineligible mutation must restore exact evidence for
-- the mutation snapshot instead of leaving the optimizer on ancestor data.
-- @skip_result_check=true
ANALYZE ice_rest.nr_collect_on_write_${uuid0}.cow_missing_parent_${uuid0};

-- query 18
-- @result_contains=SKETCHES 1:- 2:id=2,k=2 3:id=3,k=3 4:id=4,k=4 5:- 6:id=4,k=4
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' 'nr_collect_on_write_${uuid0}' 'cow_missing_parent_${uuid0}' sketches

-- query 19
-- @skip_result_check=true
DROP TABLE ice_rest.nr_collect_on_write_${uuid0}.cow_missing_parent_${uuid0} ;
