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
-- @tags=pir8,optimizer,iceberg,mv,refresh,plan_shape
-- PIR-8 M3 guard: EXPLAIN REFRESH must still expose the IMV change-stream
-- rewrite shape after planner physical vocabulary is separated from optimizer
-- execution semantics.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest_mv.ns_${uuid0};
CREATE TABLE ice_rest_mv.ns_${uuid0}.orders (
  k1 INT,
  v2 BIGINT,
  unused_payload VARCHAR
) WITH (format_version = 3);
INSERT INTO ice_rest_mv.ns_${uuid0}.orders
SELECT -id, 0, to_hex(sha256(to_utf8(CAST(id AS VARCHAR))))
FROM TABLE(sequence(1, 4096)) AS cold(id);
INSERT INTO ice_rest_mv.ns_${uuid0}.orders (k1, v2) VALUES
  ROW(1, 10),
  ROW(1, 20),
  ROW(2, 40),
  ROW(3, 5);
USE ice_rest_mv.ns_${uuid0};
CREATE MATERIALIZED VIEW pir8_pf_mv_${uuid0} AS SELECT k1, v2 FROM orders WHERE v2 > 0;

-- query 2
-- Build the previous snapshot required by incremental refresh planning.
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW pir8_pf_mv_${uuid0};

-- query 3
-- Create both delete and insert deltas before inspecting refresh-time shape.
-- @skip_result_check=true
DELETE FROM ice_rest_mv.ns_${uuid0}.orders WHERE k1 = 2;
INSERT INTO ice_rest_mv.ns_${uuid0}.orders (k1, v2) VALUES ROW(4, 7);

-- query 4
-- @skip_result_check=true
-- @result_contains=CONTENT APPLY
-- @result_contains=predicate: CAST(0 AS Int64) < v2
-- @result_not_contains=LEFT OUTER JOIN
-- @result_not_contains=__nova_base_row_id
-- @result_contains=source: IcebergDeltaTable
-- @result_contains=source: IcebergMvContentTarget
SET SESSION novarocks_explain_detail = 'VERBOSE'
;
EXPLAIN  REFRESH MATERIALIZED VIEW pir8_pf_mv_${uuid0}
;
RESET SESSION novarocks_explain_detail;

-- query 5
SELECT 'pir8_mv_refresh_shape_ok' AS status;

-- query 6
-- @cleanup=true
-- @skip_result_check=true
USE ice_rest_mv.ns_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS ns_${uuid0}.pir8_pf_mv_${uuid0};
DROP TABLE IF EXISTS ice_rest_mv.ns_${uuid0}.orders ;
DROP SCHEMA IF EXISTS ice_rest_mv.ns_${uuid0};
