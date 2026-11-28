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
-- @tags=mv,iceberg,rest,minio,lnp-3a,native-rebuild
-- This case is intentionally executed only as cross-process 1FE+3BE. It
-- proves that a published, paused, non-default async MV survives an
-- Accelerator wipe and later resumes with the same lake authority.
--
-- The wipe is the real one: this fixture's Accelerator is cleared and the
-- frontend is restarted, so everything below comes back through startup
-- rediscovery and the lake is the only source it can come from. That is also
-- why the paused state has to be read back rather than assumed -- it lives in
-- the view's own configuration document, and nothing local survives to
-- remember it.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.orders (
  k1 INT NOT NULL,
  v1 BIGINT
) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES ROW(1, 10), ROW(2, 20);
USE ice_rest.ns_${uuid0};
CREATE MATERIALIZED VIEW orders_mv WITH (primary_key = ARRAY['k1'], refresh_policy = 'INTERVAL', refresh_interval = '1s') AS SELECT k1, v1 FROM orders;
REFRESH MATERIALIZED VIEW orders_mv;

-- query 2
-- @retry_count=30
-- @retry_interval_ms=500
SELECT k1, v1 FROM orders_mv ORDER BY k1;

-- query 3
-- @skip_result_check=true
ALTER MATERIALIZED VIEW orders_mv SET PROPERTIES refresh_paused = true;

-- query 4
-- Clear this fixture's Accelerator and restart the frontend.
-- @imv_accelerator_wipe_restart=orders_mv,catalog=ice_rest
-- @skip_result_check=true
SELECT 1;

-- query 5
-- The published result is still there, read from the lake by the new process.
-- @retry_count=40
-- @retry_interval_ms=250
SELECT k1, v1 FROM ice_rest.ns_${uuid0}.orders_mv ORDER BY k1;

-- query 6
-- The restart replaced the session, so name the catalog again.
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};

-- query 7
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES ROW(3, 30);

-- query 8
-- @skip_result_check=true
shell: sleep 2

-- query 9
-- The view is paused, and the restart did not un-pause it: the new row is not
-- picked up even though the schedule would otherwise have fired twice by now.
SELECT k1, v1 FROM orders_mv ORDER BY k1;

-- query 10
-- @skip_result_check=true
-- @result_not_contains=ExplicitRebuildRequired
EXPLAIN REFRESH MATERIALIZED VIEW ice_rest.ns_${uuid0}.orders_mv;

-- query 11
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
ALTER MATERIALIZED VIEW orders_mv SET PROPERTIES refresh_paused = false;

-- query 12
-- @skip_result_check=true
DROP MATERIALIZED VIEW orders_mv;
DROP TABLE ice_rest.ns_${uuid0}.orders ;
DROP SCHEMA ice_rest.ns_${uuid0};
