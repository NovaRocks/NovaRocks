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
-- @tags=mv,iceberg,ivm,aggregate,optimize,replace_snapshot
-- Test Point: an incremental aggregate MV crosses an Iceberg OPTIMIZE replace
-- snapshot and still accounts for the append before and after the rewrite.
-- Method: initial REFRESH, append a second batch, OPTIMIZE the base table,
-- append a third batch, then REFRESH and compare with the base aggregate.
-- Scope: native FE/BE writer, DML, OPTIMIZE and IMV refresh lifecycle.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.fact (
  id BIGINT NOT NULL,
  region VARCHAR,
  amount BIGINT
) WITH (format_version = 3);
USE ice_rest.ns_${uuid0};
INSERT INTO fact VALUES ROW(1, 'east', 10);
CREATE MATERIALIZED VIEW fact_mv_${uuid0} AS SELECT region, COUNT(*) AS c, SUM(amount) AS s
FROM fact
GROUP BY region;
REFRESH MATERIALIZED VIEW fact_mv_${uuid0};

-- query 2
-- @skip_result_check=true
INSERT INTO fact VALUES ROW(2, 'west', 5);

-- query 3
ALTER TABLE fact EXECUTE optimize;

-- query 4
-- @skip_result_check=true
INSERT INTO fact VALUES ROW(3, 'east', 7);
REFRESH MATERIALIZED VIEW fact_mv_${uuid0};

-- query 5
-- @imv_equivalence_check=fact_mv_${uuid0}
SELECT region, c, s
FROM fact_mv_${uuid0}
ORDER BY region;

-- query 6
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW fact_mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.fact ;
DROP SCHEMA ice_rest.ns_${uuid0};
