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
-- Validate REST view replacement: every CREATE OR REPLACE VIEW adds a new
-- current version. Unchanged columns reference the existing view schema
-- (the reference server refuses a version on schema -1 when the commit added
-- none), changed columns add a schema, and replacing with an identical
-- definition still succeeds.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.iceberg_rest_vr_db_${uuid0};

-- query 2
-- @skip_result_check=true
CREATE TABLE ice_rest.iceberg_rest_vr_db_${uuid0}.t_vr_${uuid0} (id INT, name VARCHAR);

-- query 3
-- @skip_result_check=true
INSERT INTO ice_rest.iceberg_rest_vr_db_${uuid0}.t_vr_${uuid0} VALUES ROW(1, 'a'), ROW(2, 'b');

-- query 4
-- @skip_result_check=true
CREATE VIEW ice_rest.iceberg_rest_vr_db_${uuid0}.v_vr_${uuid0} AS
  SELECT id, name FROM ice_rest.iceberg_rest_vr_db_${uuid0}.t_vr_${uuid0} WHERE id = 1;

-- query 5
-- @skip_result_check=true
-- Only the SQL changes; the columns stay id, name.
CREATE OR REPLACE VIEW ice_rest.iceberg_rest_vr_db_${uuid0}.v_vr_${uuid0} AS
  SELECT id, name FROM ice_rest.iceberg_rest_vr_db_${uuid0}.t_vr_${uuid0} WHERE id = 2;

-- query 6
SELECT id, name FROM ice_rest.iceberg_rest_vr_db_${uuid0}.v_vr_${uuid0} ORDER BY id;

-- query 7
-- @skip_result_check=true
-- The columns change.
CREATE OR REPLACE VIEW ice_rest.iceberg_rest_vr_db_${uuid0}.v_vr_${uuid0} AS
  SELECT id FROM ice_rest.iceberg_rest_vr_db_${uuid0}.t_vr_${uuid0};

-- query 8
SELECT * FROM ice_rest.iceberg_rest_vr_db_${uuid0}.v_vr_${uuid0} ORDER BY id;

-- query 9
-- @skip_result_check=true
-- The identical definition again, twice.
CREATE OR REPLACE VIEW ice_rest.iceberg_rest_vr_db_${uuid0}.v_vr_${uuid0} AS
  SELECT id FROM ice_rest.iceberg_rest_vr_db_${uuid0}.t_vr_${uuid0};

-- query 10
-- @skip_result_check=true
CREATE OR REPLACE VIEW ice_rest.iceberg_rest_vr_db_${uuid0}.v_vr_${uuid0} AS
  SELECT id FROM ice_rest.iceberg_rest_vr_db_${uuid0}.t_vr_${uuid0};

-- query 11
SELECT * FROM ice_rest.iceberg_rest_vr_db_${uuid0}.v_vr_${uuid0} ORDER BY id;

-- query 12
-- @skip_result_check=true
CREATE VIEW ice_rest.iceberg_rest_vr_db_${uuid0}.moments_${uuid0} AS SELECT covar_samp(DISTINCT y,x) OVER () AS narrow_pair,
       covar_samp(DISTINCT CAST(y AS DOUBLE),CAST(x AS DOUBLE)) OVER () AS wide_pair
FROM (VALUES (16777216,0),(16777217,0)) t(y,x);

-- query 13
SELECT narrow_pair,wide_pair FROM ice_rest.iceberg_rest_vr_db_${uuid0}.moments_${uuid0};

-- query 14
-- @skip_result_check=true
CREATE OR REPLACE VIEW ice_rest.iceberg_rest_vr_db_${uuid0}.moments_${uuid0} AS SELECT covar_samp(DISTINCT CAST(y AS REAL),x) OVER () AS narrow_pair,
       covar_samp(DISTINCT CAST(y AS DOUBLE),CAST(x AS DOUBLE)) OVER () AS wide_pair
FROM (VALUES (16777216,0),(16777217,0)) t(y,x);

-- query 15
SELECT narrow_pair,wide_pair FROM ice_rest.iceberg_rest_vr_db_${uuid0}.moments_${uuid0};

-- query 16
-- @skip_result_check=true
DROP VIEW ice_rest.iceberg_rest_vr_db_${uuid0}.moments_${uuid0};

-- query 17
-- @skip_result_check=true
CREATE OR REPLACE VIEW ice_rest.iceberg_rest_vr_db_${uuid0}.v_vr_${uuid0} AS
  SELECT avg(DISTINCT CAST(id AS DECIMAL(10,2))) OVER () AS mean_id,
         avg(DISTINCT CAST(id AS REAL)) OVER () AS real_mean,
         sum(DISTINCT CAST(id AS DECIMAL(10,2))) OVER () AS total_id
  FROM ice_rest.iceberg_rest_vr_db_${uuid0}.t_vr_${uuid0} WHERE id <= 2;

-- query 18
SELECT * FROM ice_rest.iceberg_rest_vr_db_${uuid0}.v_vr_${uuid0};

-- query 19
-- @skip_result_check=true
CREATE OR REPLACE VIEW ice_rest.iceberg_rest_vr_db_${uuid0}.v_vr_${uuid0} AS
  SELECT avg(DISTINCT CAST(id AS DECIMAL(16,8))) OVER () AS mean_id,
         avg(DISTINCT CAST(id AS REAL)) OVER () AS real_mean,
         sum(DISTINCT CAST(id AS DECIMAL(10,2))) OVER () AS total_id
  FROM ice_rest.iceberg_rest_vr_db_${uuid0}.t_vr_${uuid0} WHERE id <= 2;

-- query 20
SELECT * FROM ice_rest.iceberg_rest_vr_db_${uuid0}.v_vr_${uuid0};

-- query 21
-- @skip_result_check=true
CREATE VIEW ice_rest.iceberg_rest_vr_db_${uuid0}.checks_${uuid0} AS SELECT i, every(DISTINCT ok) OVER w AS all_ok, bool_and(DISTINCT ok) OVER w AS also_all,
       max_by(DISTINCT device, score) OVER w AS best
FROM (VALUES (1,TRUE,7,9),(2,FALSE,NULL,10)) t(i,ok,device,score)
WINDOW w AS (ORDER BY i ROWS UNBOUNDED PRECEDING);

-- query 22
SELECT i, all_ok, also_all, best FROM ice_rest.iceberg_rest_vr_db_${uuid0}.checks_${uuid0} ORDER BY i;

-- query 23
-- @skip_result_check=true
DROP VIEW ice_rest.iceberg_rest_vr_db_${uuid0}.checks_${uuid0};

-- query 24
-- @skip_result_check=true
DROP VIEW ice_rest.iceberg_rest_vr_db_${uuid0}.v_vr_${uuid0};

-- query 25
-- @skip_result_check=true
DROP TABLE ice_rest.iceberg_rest_vr_db_${uuid0}.t_vr_${uuid0};

-- query 26
-- @skip_result_check=true
DROP SCHEMA ice_rest.iceberg_rest_vr_db_${uuid0};
