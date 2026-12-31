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

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.t1 (
  id BIGINT NOT NULL,
  region VARCHAR,
  amount BIGINT
) WITH (format_version = 3);
CREATE TABLE ice_rest.ns_${uuid0}.t2 (
  id BIGINT NOT NULL,
  region VARCHAR,
  amount BIGINT
) WITH (format_version = 3);
CREATE TABLE ice_rest.ns_${uuid0}.t3 (
  id BIGINT NOT NULL,
  region VARCHAR,
  amount BIGINT
) WITH (format_version = 3);
-- Give every source a real v3 snapshot before testing unrelated UNION shape admission.
INSERT INTO ice_rest.ns_${uuid0}.t1 VALUES ROW(1, 'seed', 1);
INSERT INTO ice_rest.ns_${uuid0}.t2 VALUES ROW(1, 'seed', 1);
INSERT INTO ice_rest.ns_${uuid0}.t3 VALUES ROW(1, 'seed', 1);
USE ice_rest.ns_${uuid0};

-- query 2
-- @skip_result_check=true
CREATE MATERIALIZED VIEW union_distinct_mv_${uuid0} AS SELECT id, region
FROM ice_rest.ns_${uuid0}.t1
UNION
SELECT id, region
FROM ice_rest.ns_${uuid0}.t2;
REFRESH MATERIALIZED VIEW union_distinct_mv_${uuid0};

-- query 3
-- @skip_result_check=true
CREATE MATERIALIZED VIEW union_mixed_mv_${uuid0} AS SELECT region, amount
FROM ice_rest.ns_${uuid0}.t1
UNION ALL
SELECT region, SUM(amount) AS amount
FROM ice_rest.ns_${uuid0}.t2
GROUP BY region;
REFRESH MATERIALIZED VIEW union_mixed_mv_${uuid0};

-- query 4
-- @skip_result_check=true
CREATE MATERIALIZED VIEW union_incompatible_agg_mv_${uuid0} AS SELECT region, COUNT(*) AS c, SUM(amount) AS s
FROM ice_rest.ns_${uuid0}.t1
GROUP BY region
UNION ALL
SELECT region, amount, COUNT(*) AS c
FROM ice_rest.ns_${uuid0}.t2
GROUP BY region, amount;
REFRESH MATERIALIZED VIEW union_incompatible_agg_mv_${uuid0};

-- query 5
-- @skip_result_check=true
CREATE MATERIALIZED VIEW union_duplicate_base_mv_${uuid0} AS SELECT region, COUNT(*) AS c
FROM ice_rest.ns_${uuid0}.t1
GROUP BY region
UNION ALL
SELECT region, COUNT(*) AS c
FROM ice_rest.ns_${uuid0}.t1
GROUP BY region;
REFRESH MATERIALIZED VIEW union_duplicate_base_mv_${uuid0};

-- query 6
-- @skip_result_check=true
CREATE MATERIALIZED VIEW union_reserved_branch_id_mv_${uuid0} AS SELECT id AS __branch_id__, region
FROM ice_rest.ns_${uuid0}.t1
UNION ALL
SELECT id AS __branch_id__, region
FROM ice_rest.ns_${uuid0}.t2;
REFRESH MATERIALIZED VIEW union_reserved_branch_id_mv_${uuid0};

-- query 7
-- @skip_result_check=true
CREATE MATERIALIZED VIEW union_hetero_composed_join_agg_mv_${uuid0} AS SELECT t1.region, COUNT(*) AS c, SUM(t2.amount) AS s
FROM ice_rest.ns_${uuid0}.t1 t1
JOIN ice_rest.ns_${uuid0}.t2 t2 ON t1.id = t2.id
GROUP BY t1.region
UNION ALL
SELECT t1.region, COUNT(*) AS c, SUM(t3.amount) AS s
FROM ice_rest.ns_${uuid0}.t1 t1
JOIN ice_rest.ns_${uuid0}.t3 t3 ON t1.id = t3.id
GROUP BY t1.region;
REFRESH MATERIALIZED VIEW union_hetero_composed_join_agg_mv_${uuid0};

-- query 8
-- @skip_result_check=true
CREATE MATERIALIZED VIEW union_join_of_aggregate_${uuid0} AS SELECT d.region, SUM(g.sv) AS total
FROM (
    SELECT id, SUM(amount) AS sv
    FROM ice_rest.ns_${uuid0}.t1
    GROUP BY id
) AS g
JOIN ice_rest.ns_${uuid0}.t2 AS d ON g.id = d.id
GROUP BY d.region;
REFRESH MATERIALIZED VIEW union_join_of_aggregate_${uuid0};

-- query 9
SELECT __branch_id__, region FROM union_reserved_branch_id_mv_${uuid0}
ORDER BY __branch_id__, region;

-- query 10
-- @skip_result_check=true
CREATE MATERIALIZED VIEW union_aggregate_reserved_branch_id_mv_${uuid0} AS
SELECT region, COUNT(*) AS __branch_id__ FROM t1 GROUP BY region
UNION ALL
SELECT region, COUNT(*) AS __branch_id__ FROM t1 GROUP BY region;
REFRESH MATERIALIZED VIEW union_aggregate_reserved_branch_id_mv_${uuid0};

-- query 11
SELECT region, __branch_id__ FROM union_aggregate_reserved_branch_id_mv_${uuid0}
ORDER BY region, __branch_id__;

-- query 12
SELECT id, region FROM union_distinct_mv_${uuid0} ORDER BY id, region;

-- query 13
SELECT region, amount FROM union_mixed_mv_${uuid0} ORDER BY region, amount;

-- query 14
SELECT region, c, s FROM union_incompatible_agg_mv_${uuid0} ORDER BY region, c, s;

-- query 15
SELECT region, c, s FROM union_hetero_composed_join_agg_mv_${uuid0} ORDER BY region, c, s;

-- query 16
SELECT region, total FROM union_join_of_aggregate_${uuid0} ORDER BY region, total;

-- query 17
-- @skip_result_check=true
INSERT INTO t1 VALUES (2,'new',2);
REFRESH MATERIALIZED VIEW union_duplicate_base_mv_${uuid0};
REFRESH MATERIALIZED VIEW union_distinct_mv_${uuid0};
REFRESH MATERIALIZED VIEW union_mixed_mv_${uuid0};
REFRESH MATERIALIZED VIEW union_incompatible_agg_mv_${uuid0};
REFRESH MATERIALIZED VIEW union_hetero_composed_join_agg_mv_${uuid0};
REFRESH MATERIALIZED VIEW union_join_of_aggregate_${uuid0};

-- query 18
SELECT id, region FROM union_distinct_mv_${uuid0} ORDER BY id, region;

-- query 19
SELECT region, amount FROM union_mixed_mv_${uuid0} ORDER BY region, amount;

-- query 20
SELECT region, c, s FROM union_incompatible_agg_mv_${uuid0} ORDER BY region, c, s;

-- query 21
SELECT region, c, s FROM union_hetero_composed_join_agg_mv_${uuid0} ORDER BY region, c, s;

-- query 22
SELECT region, total FROM union_join_of_aggregate_${uuid0} ORDER BY region, total;

-- query 23
SELECT region, c FROM union_duplicate_base_mv_${uuid0} ORDER BY region, c;

-- query 24
-- @skip_result_check=true
-- The two sides list the same columns in opposite order. id and amount have the
-- same type, so a pairing by position would only show in the values.
INSERT INTO t1 VALUES (10, 'left', 100);
INSERT INTO t2 VALUES (20, 'right', 200);
CREATE MATERIALIZED VIEW union_by_name_mv_${uuid0} AS
SELECT id, region, amount FROM t1
UNION ALL CORRESPONDING
SELECT amount, region, id FROM t2;
CREATE MATERIALIZED VIEW union_by_name_aggregate_mv_${uuid0} AS
SELECT region, COUNT(*) AS c, SUM(amount) AS s
FROM (
    SELECT id, region, amount FROM t1
    UNION ALL CORRESPONDING
    SELECT amount, region, id FROM t2
) AS u
GROUP BY region;
CREATE VIEW union_by_name_view_${uuid0} AS
SELECT id, region, amount FROM t1
UNION ALL CORRESPONDING
SELECT amount, region, id FROM t2;
CREATE MATERIALIZED VIEW union_by_name_over_view_mv_${uuid0} AS
SELECT id, region, amount FROM union_by_name_view_${uuid0};
REFRESH MATERIALIZED VIEW union_by_name_mv_${uuid0};
REFRESH MATERIALIZED VIEW union_by_name_aggregate_mv_${uuid0};
REFRESH MATERIALIZED VIEW union_by_name_over_view_mv_${uuid0};

-- query 25
SELECT id, region, amount FROM union_by_name_mv_${uuid0} ORDER BY id, region, amount;

-- query 26
SELECT region, c, s FROM union_by_name_aggregate_mv_${uuid0} ORDER BY region;

-- query 27
SELECT id, region, amount FROM union_by_name_over_view_mv_${uuid0} ORDER BY id, region, amount;

-- query 28
-- @skip_result_check=true
INSERT INTO t1 VALUES (11, 'left', 110);
INSERT INTO t2 VALUES (21, 'right', 210);

-- query 29
-- @skip_result_check=true
-- @result_contains=MV refresh: FullReplace
-- @result_contains=Reason: UnsupportedShape
EXPLAIN REFRESH MATERIALIZED VIEW union_by_name_mv_${uuid0};

-- query 30
-- @skip_result_check=true
-- @result_contains=MV refresh: FullReplace
EXPLAIN REFRESH MATERIALIZED VIEW union_by_name_aggregate_mv_${uuid0};

-- query 31
-- @skip_result_check=true
-- @result_contains=MV refresh: FullReplace
-- @result_contains=Reason: UnsupportedShape
EXPLAIN REFRESH MATERIALIZED VIEW union_by_name_over_view_mv_${uuid0};

-- query 32
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW union_by_name_mv_${uuid0};
REFRESH MATERIALIZED VIEW union_by_name_aggregate_mv_${uuid0};
REFRESH MATERIALIZED VIEW union_by_name_over_view_mv_${uuid0};

-- query 33
SELECT id, region, amount FROM union_by_name_mv_${uuid0} ORDER BY id, region, amount;

-- query 34
SELECT region, c, s FROM union_by_name_aggregate_mv_${uuid0} ORDER BY region;

-- query 35
SELECT id, region, amount FROM union_by_name_over_view_mv_${uuid0} ORDER BY id, region, amount;

-- query 36
-- @cleanup=true
DROP MATERIALIZED VIEW IF EXISTS union_by_name_over_view_mv_${uuid0};
DROP VIEW IF EXISTS union_by_name_view_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS union_by_name_aggregate_mv_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS union_by_name_mv_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS union_distinct_mv_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS union_mixed_mv_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS union_incompatible_agg_mv_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS union_hetero_composed_join_agg_mv_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS union_join_of_aggregate_${uuid0};
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS union_aggregate_reserved_branch_id_mv_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS union_reserved_branch_id_mv_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS union_duplicate_base_mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.t1 ;
DROP TABLE ice_rest.ns_${uuid0}.t2 ;
DROP TABLE ice_rest.ns_${uuid0}.t3 ;
DROP SCHEMA ice_rest.ns_${uuid0};
