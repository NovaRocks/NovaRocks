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

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.j_left (
  id BIGINT NOT NULL,
  rid BIGINT
) WITH (format_version = 3);
CREATE TABLE ice_rest.ns_${uuid0}.j_right (
  id BIGINT NOT NULL,
  rid BIGINT
) WITH (format_version = 3);
CREATE TABLE ice_rest.ns_${uuid0}.j_extra (
  id BIGINT NOT NULL,
  rid BIGINT
) WITH (format_version = 3);
USE ice_rest.ns_${uuid0};

INSERT INTO j_left VALUES (1,10),(2,20);
INSERT INTO j_right VALUES (10,10);
INSERT INTO j_extra VALUES (11,10);

-- query 2
-- @skip_result_check=true
CREATE MATERIALIZED VIEW j_outer AS SELECT l.id
FROM ice_rest.ns_${uuid0}.j_left AS l
LEFT JOIN ice_rest.ns_${uuid0}.j_right AS r ON l.rid = r.rid;
REFRESH MATERIALIZED VIEW j_outer;

-- query 3
-- @skip_result_check=true
CREATE MATERIALIZED VIEW j_nonequi AS SELECT l.id
FROM ice_rest.ns_${uuid0}.j_left AS l
JOIN ice_rest.ns_${uuid0}.j_right AS r ON l.rid > r.rid;
REFRESH MATERIALIZED VIEW j_nonequi;

-- query 4
-- @skip_result_check=true
CREATE MATERIALIZED VIEW j_cross_projection AS SELECT l.id
FROM ice_rest.ns_${uuid0}.j_left AS l
CROSS JOIN ice_rest.ns_${uuid0}.j_right AS r;
REFRESH MATERIALIZED VIEW j_cross_projection;

-- query 5
-- @skip_result_check=true
CREATE MATERIALIZED VIEW j_three AS SELECT l.id
FROM ice_rest.ns_${uuid0}.j_left AS l
JOIN ice_rest.ns_${uuid0}.j_right AS r ON l.rid = r.rid
JOIN ice_rest.ns_${uuid0}.j_extra AS x ON x.rid = r.rid;
REFRESH MATERIALIZED VIEW j_three;

-- query 6
SELECT id FROM j_outer ORDER BY id;

-- query 7
SELECT id FROM j_nonequi ORDER BY id;

-- query 8
SELECT id FROM j_cross_projection ORDER BY id;

-- query 9
SELECT id FROM j_three ORDER BY id;

-- query 10
-- @skip_result_check=true
INSERT INTO j_right VALUES (20,20);
INSERT INTO j_extra VALUES (21,20);
REFRESH MATERIALIZED VIEW j_outer;
REFRESH MATERIALIZED VIEW j_nonequi;
REFRESH MATERIALIZED VIEW j_cross_projection;
REFRESH MATERIALIZED VIEW j_three;

-- query 11
SELECT id FROM j_outer ORDER BY id;

-- query 12
SELECT id FROM j_nonequi ORDER BY id;

-- query 13
SELECT id FROM j_cross_projection ORDER BY id;

-- query 14
SELECT id FROM j_three ORDER BY id;

-- query 15
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS j_outer;
DROP MATERIALIZED VIEW IF EXISTS j_nonequi;
DROP MATERIALIZED VIEW IF EXISTS j_cross_projection;
DROP MATERIALIZED VIEW IF EXISTS j_three;
DROP TABLE ice_rest.ns_${uuid0}.j_left ;
DROP TABLE ice_rest.ns_${uuid0}.j_right ;
DROP TABLE ice_rest.ns_${uuid0}.j_extra ;
DROP SCHEMA ice_rest.ns_${uuid0};
