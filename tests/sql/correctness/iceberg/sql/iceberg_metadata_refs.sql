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
-- Validate SELECT * FROM <tbl>$refs surfaces branches and tags.
-- Tests Phase A (metadata table SQL routing) — refs flavour.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.iceberg_meta_db_${uuid0};

-- query 2
-- @skip_result_check=true
CREATE TABLE ice_rest.iceberg_meta_db_${uuid0}.metaref_${uuid0} (id INT) WITH (format_version = 3);

-- query 3
-- @skip_result_check=true
INSERT INTO ice_rest.iceberg_meta_db_${uuid0}.metaref_${uuid0} VALUES ROW(1);

-- query 4
-- @skip_trino=Trino cannot create Iceberg branches.
-- @skip_result_check=true
CREATE BRANCH dev IN TABLE ice_rest.iceberg_meta_db_${uuid0}.metaref_${uuid0};

-- query 5
-- @skip_trino=Trino cannot create Iceberg tags.
-- @skip_result_check=true
ALTER TABLE ice_rest.iceberg_meta_db_${uuid0}.metaref_${uuid0} EXECUTE create_tag(name => 'v1', replace => false, if_not_exists => false);

-- query 6
-- @skip_trino=The branch or tag exists only in NovaRocks.
-- 3 refs total: dev (BRANCH), main (BRANCH), v1 (TAG). Names are tab-stable.
SELECT name, type
  FROM ice_rest.iceberg_meta_db_${uuid0}."metaref_${uuid0}$refs"
  ORDER BY name;

-- query 7
SELECT * FROM ice_rest.iceberg_meta_db_${uuid0}."metaref_${uuid0}$refs" LIMIT 0;

-- query 8
-- @skip_trino=Trino cannot create Iceberg tags.
-- @skip_result_check=true
ALTER TABLE ice_rest.iceberg_meta_db_${uuid0}.metaref_${uuid0} EXECUTE drop_tag(name => 'v1', if_exists => false);

-- query 9
-- @skip_trino=Trino cannot create Iceberg branches.
-- @skip_result_check=true
DROP BRANCH dev IN TABLE ice_rest.iceberg_meta_db_${uuid0}.metaref_${uuid0};

-- query 10
-- @skip_result_check=true
DROP TABLE ice_rest.iceberg_meta_db_${uuid0}.metaref_${uuid0};

-- query 11
-- @skip_result_check=true
DROP SCHEMA ice_rest.iceberg_meta_db_${uuid0};
