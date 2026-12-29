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
-- Test Point:
--   Iceberg V3 row-lineage uniqueness invariants under realistic mutation
--   sequences, including multiple OPTIMIZE rewrites:
--     I1 (intra-snapshot): count(*) = count(DISTINCT _row_id)
--     I2 (cross-snapshot): for each logical row identity (id), the set of
--                          _row_id values across history has size <= 1.
-- Method:
--   Mutate the table through INSERT / DELETE / UPDATE / OPTIMIZE / INSERT /
--   OPTIMIZE while tagging each "interesting" snapshot, then assert both
--   invariants by joining over the tags.
-- Scope:
--   Phase C cross-snapshot _row_id uniqueness — the invariant the IVM
--   row-lineage pairing relies on.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.uniq (id INT, v INT) WITH (format_version = 3);

-- query 2
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.uniq VALUES ROW(1, 10), ROW(2, 20), ROW(3, 30), ROW(4, 40), ROW(5, 50);

-- query 3
-- @skip_trino=Trino cannot create Iceberg tags.
-- @skip_result_check=true
ALTER TABLE ice_rest.ns_${uuid0}.uniq EXECUTE create_tag(name => 't1', replace => false, if_not_exists => false);

-- query 4
-- @skip_result_check=true
DELETE FROM ice_rest.ns_${uuid0}.uniq WHERE id = 4;

-- query 5
-- @skip_trino=Trino cannot create Iceberg tags.
-- @skip_result_check=true
ALTER TABLE ice_rest.ns_${uuid0}.uniq EXECUTE create_tag(name => 't2', replace => false, if_not_exists => false);

-- query 6
-- @skip_result_check=true
UPDATE ice_rest.ns_${uuid0}.uniq SET v = v + 1 WHERE id = 1;

-- query 7
-- @skip_trino=Trino cannot create Iceberg tags.
-- @skip_result_check=true
ALTER TABLE ice_rest.ns_${uuid0}.uniq EXECUTE create_tag(name => 't3', replace => false, if_not_exists => false);

-- query 8
-- @db=ice_rest.ns_${uuid0}
ALTER TABLE uniq EXECUTE optimize;

-- query 9
-- @skip_trino=Trino cannot create Iceberg tags.
-- @skip_result_check=true
ALTER TABLE ice_rest.ns_${uuid0}.uniq EXECUTE create_tag(name => 't4', replace => false, if_not_exists => false);

-- query 10
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.uniq VALUES ROW(10, 100), ROW(20, 200);

-- query 11
-- @skip_trino=Trino cannot create Iceberg tags.
-- @skip_result_check=true
ALTER TABLE ice_rest.ns_${uuid0}.uniq EXECUTE create_tag(name => 't5', replace => false, if_not_exists => false);

-- query 12
-- @db=ice_rest.ns_${uuid0}
ALTER TABLE uniq EXECUTE optimize;

-- query 13
-- @skip_trino=Trino cannot create Iceberg tags.
-- @skip_result_check=true
ALTER TABLE ice_rest.ns_${uuid0}.uniq EXECUTE create_tag(name => 't6', replace => false, if_not_exists => false);

-- query 14
-- @skip_trino=The statement reads a NovaRocks metadata column.
-- I1 — current snapshot intra-snapshot uniqueness.
-- @db=ice_rest.ns_${uuid0}
SELECT count() - count(DISTINCT _row_id) AS row_id_collisions FROM uniq;

-- query 15
-- @skip_trino=The branch or tag exists only in NovaRocks.
-- I1 — same invariant on each historical tag.
-- @db=ice_rest.ns_${uuid0}
SELECT
  (SELECT count() - count(DISTINCT _row_id) FROM uniq FOR VERSION AS OF 't1') AS t1_collisions,
  (SELECT count() - count(DISTINCT _row_id) FROM uniq FOR VERSION AS OF 't2') AS t2_collisions,
  (SELECT count() - count(DISTINCT _row_id) FROM uniq FOR VERSION AS OF 't3') AS t3_collisions,
  (SELECT count() - count(DISTINCT _row_id) FROM uniq FOR VERSION AS OF 't4') AS t4_collisions,
  (SELECT count() - count(DISTINCT _row_id) FROM uniq FOR VERSION AS OF 't5') AS t5_collisions,
  (SELECT count() - count(DISTINCT _row_id) FROM uniq FOR VERSION AS OF 't6') AS t6_collisions;

-- query 16
-- @skip_trino=The branch or tag exists only in NovaRocks.
-- I2 — cross-snapshot row-id uniqueness per logical id.
-- For every id observed across all tags, the set of _row_id values must
-- have size 1 (id keeps the same row-lineage identity through its life).
-- @db=ice_rest.ns_${uuid0}
SELECT max(distinct_row_ids) AS max_row_ids_per_id
  FROM (
    SELECT id, count(DISTINCT _row_id) AS distinct_row_ids
      FROM (
        SELECT id, _row_id FROM uniq FOR VERSION AS OF 't1'
        UNION ALL
        SELECT id, _row_id FROM uniq FOR VERSION AS OF 't2'
        UNION ALL
        SELECT id, _row_id FROM uniq FOR VERSION AS OF 't3'
        UNION ALL
        SELECT id, _row_id FROM uniq FOR VERSION AS OF 't4'
        UNION ALL
        SELECT id, _row_id FROM uniq FOR VERSION AS OF 't5'
        UNION ALL
        SELECT id, _row_id FROM uniq FOR VERSION AS OF 't6'
      ) hist
      GROUP BY id
  ) per_id;

-- query 17
-- @skip_trino=Trino cannot create Iceberg tags.
-- @skip_result_check=true
ALTER TABLE ice_rest.ns_${uuid0}.uniq EXECUTE drop_tag(name => 't1', if_exists => false);
ALTER TABLE ice_rest.ns_${uuid0}.uniq EXECUTE drop_tag(name => 't2', if_exists => false);
ALTER TABLE ice_rest.ns_${uuid0}.uniq EXECUTE drop_tag(name => 't3', if_exists => false);
ALTER TABLE ice_rest.ns_${uuid0}.uniq EXECUTE drop_tag(name => 't4', if_exists => false);
ALTER TABLE ice_rest.ns_${uuid0}.uniq EXECUTE drop_tag(name => 't5', if_exists => false);
ALTER TABLE ice_rest.ns_${uuid0}.uniq EXECUTE drop_tag(name => 't6', if_exists => false);

-- query 18
-- @skip_result_check=true
DROP TABLE ice_rest.ns_${uuid0}.uniq ;
DROP SCHEMA ice_rest.ns_${uuid0};

