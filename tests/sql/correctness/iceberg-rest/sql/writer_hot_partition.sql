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
-- One partition, about 469 MiB of row-specific payload, within the default
-- 1 GiB target. Distinct padded prefixes prevent a folded constant from sharing
-- the same Arrow backing across rows. Multiple files exercise writer spread.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.rwm13_hot_${uuid0};
CREATE TABLE ice_rest.rwm13_hot_${uuid0}.t (p BIGINT, id BIGINT, payload VARCHAR) WITH (partitioning = ARRAY['p']);
INSERT INTO ice_rest.rwm13_hot_${uuid0}.t
SELECT CAST(11 AS BIGINT), generate_series, rpad(CAST(generate_series AS VARCHAR), 2048, 'x')
FROM TABLE(sequence(1, 240000)) AS generate_series(generate_series);

-- query 2
SELECT count(*) > 1 AS spread, sum(record_count) AS rows_in_files
FROM ice_rest.rwm13_hot_${uuid0}."t$files" WHERE content = 0;

-- query 3
SELECT count(*) AS n, sum(id) AS id_sum, sum(length(payload)) AS payload_chars
FROM ice_rest.rwm13_hot_${uuid0}.t;

-- query 4
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest.rwm13_hot_${uuid0}.t ;
DROP SCHEMA IF EXISTS ice_rest.rwm13_hot_${uuid0};
