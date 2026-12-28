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
-- Correctness owner: Iceberg optimize. A schema change commits no snapshot, so
-- optimize must read the existing files through the current schema: a column
-- added since they were written is NULL, or its default in v3.
-- Expected rows follow from the literal INSERT values.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.opt_schema_${uuid0};
USE ice_rest.opt_schema_${uuid0};
CREATE TABLE added_v2 (region VARCHAR, amount BIGINT) WITH (format_version = 2);
INSERT INTO added_v2 VALUES ('east', 10);
INSERT INTO added_v2 VALUES ('west', 20);
ALTER TABLE added_v2 ADD COLUMN note INT;
CREATE TABLE changed_v3 (id INT, dropped VARCHAR, amount INT) WITH (format_version = 3);
INSERT INTO changed_v3 VALUES (1, 'x', 10), (2, 'y', 20);
INSERT INTO changed_v3 VALUES (3, 'z', 30);
DELETE FROM changed_v3 WHERE id = 2;
ALTER TABLE changed_v3 DROP COLUMN dropped;
ALTER TABLE changed_v3 ADD COLUMN dropped VARCHAR;
ALTER TABLE changed_v3 ADD COLUMN grade INT DEFAULT 42;
ALTER TABLE changed_v3 ALTER COLUMN amount SET DATA TYPE BIGINT;

-- query 2
ALTER TABLE added_v2 EXECUTE optimize;

-- query 3
SELECT region, amount, note FROM added_v2 ORDER BY region;

-- query 4
ALTER TABLE changed_v3 EXECUTE optimize;

-- query 5
SELECT id, amount, dropped, grade FROM changed_v3 ORDER BY id;

-- query 6
-- @cleanup=true
-- @skip_result_check=true
DROP SCHEMA IF EXISTS ice_rest.opt_schema_${uuid0} CASCADE;
