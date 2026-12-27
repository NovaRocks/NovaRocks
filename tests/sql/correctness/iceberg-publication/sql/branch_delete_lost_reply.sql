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
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.branch_rows (id BIGINT) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.branch_rows VALUES (37);
CREATE BRANCH dev IN TABLE ice_rest.ns_${uuid0}.branch_rows;

-- query 2
SELECT count(*) AS snapshots FROM ice_rest.ns_${uuid0}."branch_rows$snapshots";

-- query 3
-- @publication_catalog_fault=table-commit,after-commit-before-response
-- @skip_result_check=true
DELETE FROM ice_rest.ns_${uuid0}.branch_rows @dev;

-- query 4
SELECT count(*) AS remaining FROM ice_rest.ns_${uuid0}.branch_rows FOR VERSION AS OF 'dev';

-- query 5
SELECT id FROM ice_rest.ns_${uuid0}.branch_rows FOR VERSION AS OF 'main';

-- query 6
SELECT count(*) AS snapshots FROM ice_rest.ns_${uuid0}."branch_rows$snapshots";

-- query 7
-- @cleanup=true
-- @skip_result_check=true
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0} CASCADE;
