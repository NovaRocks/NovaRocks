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

-- query 1
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.orders (
  k1 INT,
  v2 BIGINT
) WITH (format_version = 3);
-- Establish a real v3 source snapshot before testing MV policy metadata.
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES ROW(1, 1);
USE ice_rest.ns_${uuid0};
CREATE MATERIALIZED VIEW orders_policy_mv_${uuid0} WITH (gc_enabled = true) AS SELECT k1, v2 FROM orders;

-- query 2
-- @expect_trino_error=INVALID_MATERIALIZED_VIEW_PROPERTY,USER_ERROR
CREATE MATERIALIZED VIEW unexpected_view WITH (refresh_policy = 'MANUAL') AS SELECT k1, v2 FROM orders;

-- query 3
-- @expect_trino_error=INVALID_MATERIALIZED_VIEW_PROPERTY,USER_ERROR
CREATE MATERIALIZED VIEW unexpected_view WITH (refresh_paused = false) AS SELECT k1, v2 FROM orders;

-- query 4
-- @expect_trino_error=INVALID_MATERIALIZED_VIEW_PROPERTY,USER_ERROR
CREATE MATERIALIZED VIEW unexpected_view WITH (refresh_interval = '1s') AS SELECT k1, v2 FROM orders;

-- query 5
-- @expect_trino_error=INVALID_MATERIALIZED_VIEW_PROPERTY,USER_ERROR
CREATE MATERIALIZED VIEW unexpected_view WITH (refresh_owner = 'owner') AS SELECT k1, v2 FROM orders;

-- query 6
-- @expect_trino_error=INVALID_MATERIALIZED_VIEW_PROPERTY,USER_ERROR
CREATE MATERIALIZED VIEW unexpected_view WITH (refresh_deployment = 'deployment') AS SELECT k1, v2 FROM orders;

-- query 7
-- @expect_trino_error=INVALID_MATERIALIZED_VIEW_PROPERTY,USER_ERROR
ALTER MATERIALIZED VIEW orders_policy_mv_${uuid0} SET PROPERTIES gc_enabled = false, refresh_policy = 'MANUAL';

-- query 8
-- @expect_trino_error=INVALID_MATERIALIZED_VIEW_PROPERTY,USER_ERROR
ALTER MATERIALIZED VIEW orders_policy_mv_${uuid0} SET PROPERTIES gc_enabled = false, refresh_paused = false;

-- query 9
-- @expect_trino_error=INVALID_MATERIALIZED_VIEW_PROPERTY,USER_ERROR
ALTER MATERIALIZED VIEW orders_policy_mv_${uuid0} SET PROPERTIES gc_enabled = false, refresh_interval = '1s';

-- query 10
-- @expect_trino_error=INVALID_MATERIALIZED_VIEW_PROPERTY,USER_ERROR
ALTER MATERIALIZED VIEW orders_policy_mv_${uuid0} SET PROPERTIES gc_enabled = false, refresh_owner = 'owner';

-- query 11
-- @expect_trino_error=INVALID_MATERIALIZED_VIEW_PROPERTY,USER_ERROR
ALTER MATERIALIZED VIEW orders_policy_mv_${uuid0} SET PROPERTIES gc_enabled = false, refresh_deployment = 'deployment';

-- query 12
-- @expect_trino_error=INVALID_MATERIALIZED_VIEW_PROPERTY,USER_ERROR
ALTER MATERIALIZED VIEW orders_policy_mv_${uuid0} SET PROPERTIES gc_enabled = false, primary_key = DEFAULT;

-- query 13
-- The rejected statements must leave the supported GC setting intact.
-- @result_contains=gc_enabled = TRUE
SHOW CREATE MATERIALIZED VIEW orders_policy_mv_${uuid0};

-- query 14
-- @skip_result_check=true
ALTER MATERIALIZED VIEW orders_policy_mv_${uuid0} SET PROPERTIES gc_enabled = false;
REFRESH MATERIALIZED VIEW orders_policy_mv_${uuid0};

-- query 15
-- @result_contains=gc_enabled = FALSE
SHOW CREATE MATERIALIZED VIEW orders_policy_mv_${uuid0};

-- query 16
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS unexpected_view;
DROP MATERIALIZED VIEW orders_policy_mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.orders;
DROP SCHEMA ice_rest.ns_${uuid0};
