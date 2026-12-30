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
-- Standard Iceberg REST CTAS has one staged-create publication frontier. The
-- target becomes readable only after that single catalog publication commits.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ctas_db_${uuid0};

-- query 2
-- @skip_result_check=true
CREATE TABLE ice_rest.ctas_db_${uuid0}.src_${uuid0} (
  id INT,
  name VARCHAR
);

-- query 3
-- @skip_result_check=true
INSERT INTO ice_rest.ctas_db_${uuid0}.src_${uuid0}
VALUES ROW(1, 'alice'), ROW(2, 'bob');

-- query 4
-- @skip_result_check=true
CREATE TABLE ice_rest.ctas_db_${uuid0}.dst_${uuid0} AS SELECT id, UPPER(name) AS uname
FROM ice_rest.ctas_db_${uuid0}.src_${uuid0};

-- query 5
SELECT id, uname
FROM ice_rest.ctas_db_${uuid0}.dst_${uuid0}
ORDER BY id;

-- query 6
-- @skip_result_check=true
CREATE TABLE ice_rest.ctas_db_${uuid0}.moments_${uuid0} AS SELECT covar_samp(DISTINCT y,x) OVER () AS narrow_pair,
       covar_samp(DISTINCT CAST(y AS DOUBLE),CAST(x AS DOUBLE)) OVER () AS wide_pair
FROM (VALUES (16777216,0),(16777217,0)) t(y,x);

-- query 7
SELECT narrow_pair,wide_pair FROM ice_rest.ctas_db_${uuid0}.moments_${uuid0};

-- query 8
-- @skip_result_check=true
DROP TABLE ice_rest.ctas_db_${uuid0}.moments_${uuid0};

-- query 9
-- @skip_result_check=true
CREATE TABLE ice_rest.ctas_db_${uuid0}.numeric_${uuid0} AS
  SELECT avg(DISTINCT CAST(id AS DECIMAL(10,2))) OVER () AS mean_id,
         avg(DISTINCT CAST(id AS REAL)) OVER () AS real_mean,
         sum(DISTINCT CAST(id AS DECIMAL(10,2))) OVER () AS total_id
  FROM ice_rest.ctas_db_${uuid0}.src_${uuid0} WHERE id <= 2;

-- query 10
SELECT * FROM ice_rest.ctas_db_${uuid0}.numeric_${uuid0};

-- query 11
-- @skip_result_check=true
DROP TABLE ice_rest.ctas_db_${uuid0}.numeric_${uuid0};

-- query 12
-- @skip_result_check=true
CREATE TABLE ice_rest.ctas_db_${uuid0}.checks_${uuid0} AS SELECT i, every(DISTINCT ok) OVER w AS all_ok, bool_and(DISTINCT ok) OVER w AS also_all,
       max_by(DISTINCT device, score) OVER w AS best
FROM (VALUES (1,TRUE,7,9),(2,FALSE,NULL,10)) t(i,ok,device,score)
WINDOW w AS (ORDER BY i ROWS UNBOUNDED PRECEDING);

-- query 13
SELECT i, all_ok, also_all, best FROM ice_rest.ctas_db_${uuid0}.checks_${uuid0} ORDER BY i;

-- query 14
-- @skip_result_check=true
DROP TABLE ice_rest.ctas_db_${uuid0}.checks_${uuid0};

-- query 15
-- A table keeps no order. The source order only decides which rows a count keeps.
-- @expect_update_count=4
CREATE TABLE ice_rest.ctas_db_${uuid0}.ordered_${uuid0} AS SELECT x FROM (VALUES 3, 1, 2, 1) t(x) ORDER BY x;

-- query 16
SELECT x, count(*) AS n FROM ice_rest.ctas_db_${uuid0}.ordered_${uuid0} GROUP BY x ORDER BY x;

-- query 17
-- @expect_update_count=2
CREATE TABLE ice_rest.ctas_db_${uuid0}.first_${uuid0} AS SELECT x FROM (VALUES 3, 1, 2) t(x) ORDER BY x LIMIT 2;

-- query 18
SELECT x FROM ice_rest.ctas_db_${uuid0}.first_${uuid0} ORDER BY x;

-- query 19
-- @skip_result_check=true
DROP TABLE ice_rest.ctas_db_${uuid0}.ordered_${uuid0};

-- query 20
-- @skip_result_check=true
DROP TABLE ice_rest.ctas_db_${uuid0}.first_${uuid0};

-- query 21
-- @skip_result_check=true
DROP TABLE ice_rest.ctas_db_${uuid0}.dst_${uuid0};

-- query 22
-- @skip_result_check=true
DROP TABLE ice_rest.ctas_db_${uuid0}.src_${uuid0};

-- query 23
-- @skip_result_check=true
DROP SCHEMA ice_rest.ctas_db_${uuid0};
