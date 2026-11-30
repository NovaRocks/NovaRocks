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
-- @tags=mv,iceberg,ivm,join,incremental_delete,target_apply
-- Test Point: a two-base join MV preserves its visible bag across base deletions and inserts.
-- Explain the eligible strategy before refreshing and verify the published rows after it.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.fact_${uuid0} (
  id BIGINT NOT NULL,
  dim_id BIGINT,
  amount INT
) WITH (format_version = 3);
CREATE TABLE ice_rest.ns_${uuid0}.dim_${uuid0} (
  id BIGINT NOT NULL,
  label VARCHAR
) WITH (format_version = 3);
USE ice_rest.ns_${uuid0};

-- query 2
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.dim_${uuid0} VALUES
  ROW(10, 'old-a'),
  ROW(20, 'old-b');
INSERT INTO ice_rest.ns_${uuid0}.fact_${uuid0} VALUES
  ROW(1, 10, 100),
  ROW(2, 20, 200);
CREATE MATERIALIZED VIEW join_apply_mv_${uuid0} AS SELECT f.id, f.amount, d.label
FROM fact_${uuid0} AS f
JOIN dim_${uuid0} AS d ON f.dim_id = d.id
WHERE f.amount >= 100;
REFRESH MATERIALIZED VIEW join_apply_mv_${uuid0};

-- query 3
SELECT id, amount, label
FROM join_apply_mv_${uuid0}
ORDER BY id, label;

-- query 4
-- @skip_result_check=true
DELETE FROM ice_rest.ns_${uuid0}.fact_${uuid0} WHERE id = 1;
UPDATE ice_rest.ns_${uuid0}.dim_${uuid0}
SET label = 'new-b'
WHERE id = 20;
INSERT INTO ice_rest.ns_${uuid0}.dim_${uuid0} VALUES
  ROW(30, 'new-c');
INSERT INTO ice_rest.ns_${uuid0}.fact_${uuid0} VALUES
  ROW(3, 30, 300);

-- query 5
-- @skip_result_check=true
-- @result_contains_any=MV refresh: ContentLocate
-- @result_contains_any=MV refresh: FullReplace
EXPLAIN REFRESH MATERIALIZED VIEW join_apply_mv_${uuid0};
REFRESH MATERIALIZED VIEW join_apply_mv_${uuid0};

-- query 6
SELECT id, amount, label
FROM join_apply_mv_${uuid0}
ORDER BY id, label;

-- query 7
SELECT f.id, f.amount, d.label
FROM ice_rest.ns_${uuid0}.fact_${uuid0} AS f
JOIN ice_rest.ns_${uuid0}.dim_${uuid0} AS d ON f.dim_id = d.id
WHERE f.amount >= 100
ORDER BY f.id, d.label;

-- query 8
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.dim_${uuid0}
SELECT id, concat('bulk-', cast(id as varchar))
FROM TABLE(sequence(1000, 3499)) AS gs(id);
INSERT INTO ice_rest.ns_${uuid0}.fact_${uuid0}
SELECT id, id, id * 10
FROM TABLE(sequence(1000, 3499)) AS gs(id);
REFRESH MATERIALIZED VIEW join_apply_mv_${uuid0};

-- query 9
SELECT COUNT(*) AS c, SUM(id) AS sum_id, SUM(amount) AS sum_amount
FROM join_apply_mv_${uuid0};

-- query 10
-- @skip_result_check=true
DELETE FROM ice_rest.ns_${uuid0}.fact_${uuid0}
WHERE id >= 1000 AND id <= 2999;
UPDATE ice_rest.ns_${uuid0}.dim_${uuid0}
SET label = concat('bulk-new-', cast(id as varchar))
WHERE id >= 3000 AND id <= 3499;
INSERT INTO ice_rest.ns_${uuid0}.dim_${uuid0}
SELECT id, concat('bulk-', cast(id as varchar))
FROM TABLE(sequence(3500, 3999)) AS gs(id);
INSERT INTO ice_rest.ns_${uuid0}.fact_${uuid0}
SELECT id, id, id * 10
FROM TABLE(sequence(3500, 3999)) AS gs(id);

-- query 11
-- @skip_result_check=true
-- @result_contains_any=MV refresh: ContentLocate
-- @result_contains_any=MV refresh: FullReplace
EXPLAIN REFRESH MATERIALIZED VIEW join_apply_mv_${uuid0};
REFRESH MATERIALIZED VIEW join_apply_mv_${uuid0};

-- query 12
SELECT COUNT(*) AS c, SUM(id) AS sum_id, SUM(amount) AS sum_amount
FROM join_apply_mv_${uuid0};

-- query 13
SELECT id, amount, label
FROM join_apply_mv_${uuid0}
WHERE id IN (2, 3, 3000, 3499, 3500, 3999)
ORDER BY id;

-- query 14
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW join_apply_mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.fact_${uuid0} ;
DROP TABLE ice_rest.ns_${uuid0}.dim_${uuid0} ;
DROP SCHEMA ice_rest.ns_${uuid0};
