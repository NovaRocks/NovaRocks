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
USE ice_rest.ns_${uuid0};
SET SESSION novarocks_enable_materialized_view_rewrite = false;
CREATE TABLE edges (
  id BIGINT NOT NULL, k BIGINT, next_key BIGINT, label VARCHAR, unused_payload VARCHAR
)
WITH (format_version = 3);
-- Locating content needs one more exchange than a full replacement. The cold
-- rows make the base scans that it avoids cost more than that exchange.
INSERT INTO edges
SELECT -id, 100 + id, -id, 'irrelevant', to_hex(sha256(to_utf8(CAST(id AS VARCHAR))))
FROM TABLE(sequence(1, 65536)) AS cold(id);
INSERT INTO edges (id, k, next_key, label) VALUES ROW(1, 10, 20, 'left'), ROW(2, 10, 20, 'left'),
  ROW(3, 20, 30, 'old'), ROW(4, 20, 30, 'old'), ROW(5, 99, 98, 'unmatched');
ANALYZE edges WITH (columns = ARRAY['next_key', 'k']);
CREATE MATERIALIZED VIEW paths AS
SELECT a.label AS start_label, b.label AS end_label
FROM edges a JOIN edges b ON a.next_key = b.k WHERE b.k < 50;
REFRESH MATERIALIZED VIEW paths;

-- query 2
-- @imv_equivalence_check=paths
SELECT start_label, end_label, count(*) AS multiplicity
FROM paths GROUP BY start_label, end_label ORDER BY start_label, end_label;

-- query 3
-- @skip_result_check=true
-- @result_contains=MV refresh: ContentLocate
-- The same source window removes both a left occurrence and a right occurrence.
DELETE FROM edges WHERE id IN (1, 3);
INSERT INTO edges (id, k, next_key, label) VALUES ROW(6, 20, 30, 'new');
ANALYZE edges WITH (columns = ARRAY['next_key', 'k']);
EXPLAIN REFRESH MATERIALIZED VIEW paths;
REFRESH MATERIALIZED VIEW paths;

-- query 4
-- @imv_equivalence_check=paths
SELECT start_label, end_label, count(*) AS multiplicity
FROM paths GROUP BY start_label, end_label ORDER BY start_label, end_label;

-- query 5
-- @skip_result_check=true
DELETE FROM edges WHERE k < 50;
REFRESH MATERIALIZED VIEW paths;

-- query 6
-- @imv_equivalence_check=paths
SELECT count(*) AS rows_visible FROM paths;

-- query 7
-- @skip_result_check=true
SET SESSION ice_rest.incremental_refresh_enabled = false;
REFRESH MATERIALIZED VIEW paths;
RESET SESSION ice_rest.incremental_refresh_enabled;

-- query 8
-- @imv_equivalence_check=paths
SELECT count(*) AS rows_visible FROM paths;

-- query 9
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS paths;
DROP TABLE IF EXISTS edges;
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};
