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
-- @sequential=true

-- query 1
-- @skip_result_check=true
CREATE SCHEMA IF NOT EXISTS ice_rest_add_files.${case_db};
CREATE TABLE ice_rest_add_files.${case_db}.rwm13_wide_source_${uuid0} (id BIGINT, payload VARCHAR) WITH (format_version = 3);
INSERT INTO ice_rest_add_files.${case_db}.rwm13_wide_source_${uuid0} VALUES ROW(1, rpad('x', 17825639, 'x'));

-- query 2
-- @skip_result_check=true
CREATE TABLE ice_rest_add_files.${case_db}.rwm13_wide_${uuid0}
    (id BIGINT, payload VARCHAR);
INSERT INTO ice_rest_add_files.${case_db}.rwm13_wide_${uuid0}
SELECT id, payload FROM ice_rest_add_files.${case_db}.rwm13_wide_source_${uuid0};

-- query 3
SELECT count(*) AS n_rows, max(id) AS max_id, max(length(payload)) AS max_length,
       max(sha256(to_utf8(payload))) = max(sha256(to_utf8(rpad('x', 17825639, 'x')))) AS same_content
FROM ice_rest_add_files.${case_db}.rwm13_wide_${uuid0};

-- query 4
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest_add_files.${case_db}.rwm13_wide_${uuid0} ;
DROP TABLE IF EXISTS ice_rest_add_files.${case_db}.rwm13_wide_source_${uuid0};
