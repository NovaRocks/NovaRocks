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
-- @tags=mv,iceberg,ivm,row_lineage,join,logical_plan
-- Test Point: Join projection/filter IMV refresh uses logical apply-key plans for both full and incremental refresh.
-- Method: Refresh an Iceberg-backed two-base join MV, mutate both bases, refresh again, and compare target rows.
-- Scope: Iceberg v3 row-lineage, inner equi-join, projection/filter shape, full refresh, coalescing delta refresh.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.w9_left_${uuid0} (
  id BIGINT,
  region VARCHAR,
  amount BIGINT
) WITH (format_version = 3);
CREATE TABLE ice_rest.ns_${uuid0}.w9_right_${uuid0} (
  id BIGINT NOT NULL,
  category VARCHAR
) WITH (format_version = 3);
USE ice_rest.ns_${uuid0};

-- query 2
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.w9_left_${uuid0} VALUES
  ROW(1, 'east', 10),
  ROW(2, 'west', 20);
INSERT INTO ice_rest.ns_${uuid0}.w9_right_${uuid0} VALUES
  ROW(1, 'book'),
  ROW(2, 'toy');

-- query 3
-- @skip_result_check=true
CREATE MATERIALIZED VIEW mv_w9_join_refresh_logical_${uuid0} AS SELECT l.id AS id, l.region AS region, r.category AS category, l.amount AS amount
FROM ice_rest.ns_${uuid0}.w9_left_${uuid0} AS l
JOIN ice_rest.ns_${uuid0}.w9_right_${uuid0} AS r ON l.id = r.id
WHERE l.amount > 0;
REFRESH MATERIALIZED VIEW mv_w9_join_refresh_logical_${uuid0};

-- query 4
SELECT id, region, category, amount
FROM mv_w9_join_refresh_logical_${uuid0}
ORDER BY id;

-- query 5
-- @skip_result_check=true
DELETE FROM ice_rest.ns_${uuid0}.w9_left_${uuid0} WHERE id = 1;
INSERT INTO ice_rest.ns_${uuid0}.w9_left_${uuid0} VALUES
  ROW(3, 'north', 30);
INSERT INTO ice_rest.ns_${uuid0}.w9_right_${uuid0} VALUES
  ROW(3, 'game');

-- query 6
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW mv_w9_join_refresh_logical_${uuid0};

-- query 7
SELECT id, region, category, amount
FROM mv_w9_join_refresh_logical_${uuid0}
ORDER BY id;

-- query 8
SELECT l.id AS id, l.region AS region, r.category AS category, l.amount AS amount
FROM ice_rest.ns_${uuid0}.w9_left_${uuid0} AS l
JOIN ice_rest.ns_${uuid0}.w9_right_${uuid0} AS r ON l.id = r.id
WHERE l.amount > 0
ORDER BY id;

-- query 9
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW mv_w9_join_refresh_logical_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.w9_left_${uuid0} ;
DROP TABLE ice_rest.ns_${uuid0}.w9_right_${uuid0} ;
DROP SCHEMA ice_rest.ns_${uuid0};
