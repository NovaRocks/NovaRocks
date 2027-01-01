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
-- After a column type is widened, INSERT merges its new values into the old
-- sketch. The values are far apart, so the range of the column does not cap the count.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ndv_widen_${uuid0};

-- query 2
-- ANALYZE measures the values as BIGINT, so later values are compared with them.
-- @skip_result_check=true
CREATE TABLE ice_rest.ndv_widen_${uuid0}.integers_analyzed_new (v INTEGER);
INSERT INTO ice_rest.ndv_widen_${uuid0}.integers_analyzed_new VALUES (10), (1000), (100000);
ALTER TABLE ice_rest.ndv_widen_${uuid0}.integers_analyzed_new ALTER COLUMN v SET DATA TYPE BIGINT;
ANALYZE ice_rest.ndv_widen_${uuid0}.integers_analyzed_new;
INSERT INTO ice_rest.ndv_widen_${uuid0}.integers_analyzed_new VALUES (20), (2000);

-- query 3
SHOW STATS FOR ice_rest.ndv_widen_${uuid0}.integers_analyzed_new;

-- query 4
-- @skip_result_check=true
CREATE TABLE ice_rest.ndv_widen_${uuid0}.integers_analyzed_same (v INTEGER);
INSERT INTO ice_rest.ndv_widen_${uuid0}.integers_analyzed_same VALUES (10), (1000), (100000);
ALTER TABLE ice_rest.ndv_widen_${uuid0}.integers_analyzed_same ALTER COLUMN v SET DATA TYPE BIGINT;
ANALYZE ice_rest.ndv_widen_${uuid0}.integers_analyzed_same;
INSERT INTO ice_rest.ndv_widen_${uuid0}.integers_analyzed_same VALUES (10), (1000), (100000);

-- query 5
SHOW STATS FOR ice_rest.ndv_widen_${uuid0}.integers_analyzed_same;

-- query 6
-- @skip_result_check=true
CREATE TABLE ice_rest.ndv_widen_${uuid0}.integers_direct_new (v INTEGER);
INSERT INTO ice_rest.ndv_widen_${uuid0}.integers_direct_new VALUES (10), (1000), (100000);
ALTER TABLE ice_rest.ndv_widen_${uuid0}.integers_direct_new ALTER COLUMN v SET DATA TYPE BIGINT;
INSERT INTO ice_rest.ndv_widen_${uuid0}.integers_direct_new VALUES (20), (2000);

-- query 7
SHOW STATS FOR ice_rest.ndv_widen_${uuid0}.integers_direct_new;

-- query 8
-- Without that ANALYZE the sketch holds INTEGER values. The same numbers written
-- as BIGINT count again.
-- @skip_result_check=true
CREATE TABLE ice_rest.ndv_widen_${uuid0}.integers_direct_same (v INTEGER);
INSERT INTO ice_rest.ndv_widen_${uuid0}.integers_direct_same VALUES (10), (1000), (100000);
ALTER TABLE ice_rest.ndv_widen_${uuid0}.integers_direct_same ALTER COLUMN v SET DATA TYPE BIGINT;
INSERT INTO ice_rest.ndv_widen_${uuid0}.integers_direct_same VALUES (10), (1000), (100000);

-- query 9
SHOW STATS FOR ice_rest.ndv_widen_${uuid0}.integers_direct_same;

-- query 10
-- A new ANALYZE counts them once.
-- @skip_result_check=true
ANALYZE ice_rest.ndv_widen_${uuid0}.integers_direct_same;

-- query 11
SHOW STATS FOR ice_rest.ndv_widen_${uuid0}.integers_direct_same;

-- query 12
-- @skip_result_check=true
CREATE TABLE ice_rest.ndv_widen_${uuid0}.reals_direct_new (v REAL);
INSERT INTO ice_rest.ndv_widen_${uuid0}.reals_direct_new VALUES (REAL '10.5'), (REAL '1000.5'), (REAL '100000.5');
ALTER TABLE ice_rest.ndv_widen_${uuid0}.reals_direct_new ALTER COLUMN v SET DATA TYPE DOUBLE;
INSERT INTO ice_rest.ndv_widen_${uuid0}.reals_direct_new VALUES (DOUBLE '20.5'), (DOUBLE '2000.5');

-- query 13
SHOW STATS FOR ice_rest.ndv_widen_${uuid0}.reals_direct_new;

-- query 14
-- @skip_result_check=true
CREATE TABLE ice_rest.ndv_widen_${uuid0}.reals_direct_same (v REAL);
INSERT INTO ice_rest.ndv_widen_${uuid0}.reals_direct_same VALUES (REAL '10.5'), (REAL '1000.5'), (REAL '100000.5');
ALTER TABLE ice_rest.ndv_widen_${uuid0}.reals_direct_same ALTER COLUMN v SET DATA TYPE DOUBLE;
INSERT INTO ice_rest.ndv_widen_${uuid0}.reals_direct_same VALUES (REAL '10.5'), (REAL '1000.5'), (REAL '100000.5');

-- query 15
SHOW STATS FOR ice_rest.ndv_widen_${uuid0}.reals_direct_same;

-- query 16
-- @skip_result_check=true
CREATE TABLE ice_rest.ndv_widen_${uuid0}.decimals_direct_new (v DECIMAL(9, 2));
INSERT INTO ice_rest.ndv_widen_${uuid0}.decimals_direct_new VALUES (DECIMAL '10.25'), (DECIMAL '1000.25'), (DECIMAL '100000.25');
ALTER TABLE ice_rest.ndv_widen_${uuid0}.decimals_direct_new ALTER COLUMN v SET DATA TYPE DECIMAL(18, 2);
INSERT INTO ice_rest.ndv_widen_${uuid0}.decimals_direct_new VALUES (DECIMAL '20.25'), (DECIMAL '2000.25');

-- query 17
SHOW STATS FOR ice_rest.ndv_widen_${uuid0}.decimals_direct_new;

-- query 18
-- A wider precision keeps the same value, and the numbers count once.
-- @skip_result_check=true
CREATE TABLE ice_rest.ndv_widen_${uuid0}.decimals_direct_same (v DECIMAL(9, 2));
INSERT INTO ice_rest.ndv_widen_${uuid0}.decimals_direct_same VALUES (DECIMAL '10.25'), (DECIMAL '1000.25'), (DECIMAL '100000.25');
ALTER TABLE ice_rest.ndv_widen_${uuid0}.decimals_direct_same ALTER COLUMN v SET DATA TYPE DECIMAL(18, 2);
INSERT INTO ice_rest.ndv_widen_${uuid0}.decimals_direct_same VALUES (DECIMAL '10.25'), (DECIMAL '1000.25'), (DECIMAL '100000.25');

-- query 19
SHOW STATS FOR ice_rest.ndv_widen_${uuid0}.decimals_direct_same;

-- query 20
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest.ndv_widen_${uuid0}.integers_analyzed_new;
DROP TABLE IF EXISTS ice_rest.ndv_widen_${uuid0}.integers_analyzed_same;
DROP TABLE IF EXISTS ice_rest.ndv_widen_${uuid0}.integers_direct_new;
DROP TABLE IF EXISTS ice_rest.ndv_widen_${uuid0}.integers_direct_same;
DROP TABLE IF EXISTS ice_rest.ndv_widen_${uuid0}.reals_direct_new;
DROP TABLE IF EXISTS ice_rest.ndv_widen_${uuid0}.reals_direct_same;
DROP TABLE IF EXISTS ice_rest.ndv_widen_${uuid0}.decimals_direct_new;
DROP TABLE IF EXISTS ice_rest.ndv_widen_${uuid0}.decimals_direct_same;
DROP SCHEMA IF EXISTS ice_rest.ndv_widen_${uuid0};
