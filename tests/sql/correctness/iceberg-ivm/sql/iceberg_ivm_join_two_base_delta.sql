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
-- @tags=mv,iceberg,ivm,row_lineage,join,two_base_delta
-- Test Point: Iceberg-backed join IMV supports two-table inner equi-join with both bases changing in one refresh.
-- Method: Create two Iceberg v3 row-lineage base tables, create join MV, mutate both bases, refresh, and compare MV result with base join.
-- Scope: Iceberg v3 row-lineage, two-table inner equi-join, telescoping delta, composite join row key.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.join_left_${uuid0} (
  id BIGINT NOT NULL,
  rid BIGINT,
  amount INT
) WITH (format_version = 3);
CREATE TABLE ice_rest.ns_${uuid0}.join_right_${uuid0} (
  rid BIGINT NOT NULL,
  label VARCHAR
) WITH (format_version = 3);
USE ice_rest.ns_${uuid0};

-- query 2
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.join_left_${uuid0} VALUES
  ROW(1, 10, 100),
  ROW(2, 20, 200);
INSERT INTO ice_rest.ns_${uuid0}.join_right_${uuid0} VALUES
  ROW(10, 'old-a'),
  ROW(20, 'old-b');

-- query 3
-- @skip_result_check=true
CREATE MATERIALIZED VIEW join_mv_${uuid0} AS SELECT l.id, l.amount, r.label
FROM ice_rest.ns_${uuid0}.join_left_${uuid0} AS l
JOIN ice_rest.ns_${uuid0}.join_right_${uuid0} AS r ON l.rid = r.rid
WHERE l.amount >= 100;
REFRESH MATERIALIZED VIEW join_mv_${uuid0};

-- query 4
SELECT id, amount, label
FROM join_mv_${uuid0}
ORDER BY id, label;

-- query 5
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.join_left_${uuid0} VALUES ROW(3, 30, 300);
INSERT INTO ice_rest.ns_${uuid0}.join_right_${uuid0} VALUES ROW(30, 'new-c');
DELETE FROM ice_rest.ns_${uuid0}.join_left_${uuid0} WHERE id = 1;
UPDATE ice_rest.ns_${uuid0}.join_right_${uuid0}
SET label = 'new-b'
WHERE rid = 20;

-- query 6
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW join_mv_${uuid0};

-- query 7
SELECT id, amount, label
FROM join_mv_${uuid0}
ORDER BY id, label;

-- query 8
SELECT l.id, l.amount, r.label
FROM ice_rest.ns_${uuid0}.join_left_${uuid0} AS l
JOIN ice_rest.ns_${uuid0}.join_right_${uuid0} AS r ON l.rid = r.rid
WHERE l.amount >= 100
ORDER BY l.id, r.label;

-- query 9
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW join_mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.join_left_${uuid0} ;
DROP TABLE ice_rest.ns_${uuid0}.join_right_${uuid0} ;
DROP SCHEMA ice_rest.ns_${uuid0};
