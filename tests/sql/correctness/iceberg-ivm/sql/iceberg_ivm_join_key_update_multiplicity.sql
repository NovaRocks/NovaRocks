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
-- @tags=mv,iceberg,ivm,row_lineage,join,multiplicity,key_update
-- Test Point: Join IMV preserves multiplicity across join-key updates and both-side changes.
-- Method: Refresh a two-base join MV after one-to-many and many-to-many changes on both bases.
-- Scope: Iceberg v3 row-lineage, inner equi-join, composite join row key, left/right delta windows.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.join_left_${uuid0} (
  order_id BIGINT NOT NULL,
  rid BIGINT,
  amount INT
) WITH (format_version = 3);
CREATE TABLE ice_rest.ns_${uuid0}.join_right_${uuid0} (
  dim_id BIGINT NOT NULL,
  rid BIGINT,
  label VARCHAR
) WITH (format_version = 3);
USE ice_rest.ns_${uuid0};

-- query 2
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.join_left_${uuid0} VALUES
  ROW(1, 10, 100),
  ROW(2, 20, 200),
  ROW(3, 20, 300);
INSERT INTO ice_rest.ns_${uuid0}.join_right_${uuid0} VALUES
  ROW(101, 10, 'A1'),
  ROW(201, 20, 'B1'),
  ROW(202, 20, 'B2');

-- query 3
-- @skip_result_check=true
CREATE MATERIALIZED VIEW join_mv_${uuid0} AS SELECT l.order_id, l.amount, r.dim_id, r.label
FROM ice_rest.ns_${uuid0}.join_left_${uuid0} AS l
JOIN ice_rest.ns_${uuid0}.join_right_${uuid0} AS r ON l.rid = r.rid
WHERE l.amount >= 50;
REFRESH MATERIALIZED VIEW join_mv_${uuid0};

-- query 4
SELECT order_id, amount, dim_id, label
FROM join_mv_${uuid0}
ORDER BY order_id, dim_id, label;

-- query 5
-- @skip_result_check=true
UPDATE ice_rest.ns_${uuid0}.join_left_${uuid0}
SET rid = 20
WHERE order_id = 1;
UPDATE ice_rest.ns_${uuid0}.join_right_${uuid0}
SET label = 'B2x'
WHERE dim_id = 202;
DELETE FROM ice_rest.ns_${uuid0}.join_right_${uuid0}
WHERE dim_id = 201;
INSERT INTO ice_rest.ns_${uuid0}.join_right_${uuid0} VALUES
  ROW(203, 20, 'B3');

-- query 6
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW join_mv_${uuid0};

-- query 7
SELECT order_id, amount, dim_id, label
FROM join_mv_${uuid0}
ORDER BY order_id, dim_id, label;

-- query 8
SELECT l.order_id, l.amount, r.dim_id, r.label
FROM ice_rest.ns_${uuid0}.join_left_${uuid0} AS l
JOIN ice_rest.ns_${uuid0}.join_right_${uuid0} AS r ON l.rid = r.rid
WHERE l.amount >= 50
ORDER BY l.order_id, r.dim_id, r.label;

-- query 9
-- @skip_result_check=true
DELETE FROM ice_rest.ns_${uuid0}.join_left_${uuid0}
WHERE order_id = 2;
UPDATE ice_rest.ns_${uuid0}.join_left_${uuid0}
SET amount = 90
WHERE order_id = 3;
UPDATE ice_rest.ns_${uuid0}.join_right_${uuid0}
SET rid = 30
WHERE dim_id = 203;
INSERT INTO ice_rest.ns_${uuid0}.join_left_${uuid0} VALUES
  ROW(4, 30, 400);

-- query 10
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW join_mv_${uuid0};

-- query 11
SELECT order_id, amount, dim_id, label
FROM join_mv_${uuid0}
ORDER BY order_id, dim_id, label;

-- query 12
SELECT l.order_id, l.amount, r.dim_id, r.label
FROM ice_rest.ns_${uuid0}.join_left_${uuid0} AS l
JOIN ice_rest.ns_${uuid0}.join_right_${uuid0} AS r ON l.rid = r.rid
WHERE l.amount >= 50
ORDER BY l.order_id, r.dim_id, r.label;

-- query 13
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW join_mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.join_left_${uuid0} ;
DROP TABLE ice_rest.ns_${uuid0}.join_right_${uuid0} ;
DROP SCHEMA ice_rest.ns_${uuid0};
