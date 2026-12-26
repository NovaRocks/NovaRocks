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
-- A same-name replacement with the same output declaration is rebuilt from the new table.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.base_${uuid0} (
  id INT NOT NULL,
  amount BIGINT
) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.base_${uuid0} VALUES
  ROW(1, 100),
  ROW(2, 50);

-- query 2
-- @skip_result_check=true
USE ice_rest.ns_${uuid0};
CREATE MATERIALIZED VIEW mv_${uuid0} AS SELECT id, amount FROM base_${uuid0};

-- query 3
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW mv_${uuid0};
CREATE MATERIALIZED VIEW source_sum AS SELECT sum(amount) AS total FROM base_${uuid0};
REFRESH MATERIALIZED VIEW source_sum;

-- query 4
-- Initial MV state.
SELECT id, amount FROM mv_${uuid0} ORDER BY id;

-- query 5
-- Another engine drops the base table and creates one with the same name and a new UUID.
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' 'ns_${uuid0}' 'base_${uuid0}' drop
python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' 'ns_${uuid0}' 'base_${uuid0}' create id int! amount long --property format-version=3 --property write.row-lineage=true

-- query 6
-- @skip_result_check=true
INSERT INTO ice_rest.ns_${uuid0}.base_${uuid0} VALUES ROW(10, 999);

-- query 7
-- @skip_result_check=true
SET SESSION novarocks_enable_materialized_view_rewrite = false;
REFRESH MATERIALIZED VIEW mv_${uuid0};

-- query 8
SELECT id, amount FROM mv_${uuid0} ORDER BY id;

-- query 9
SELECT id, amount FROM base_${uuid0} ORDER BY id;

-- query 10
-- @skip_result_check=true
-- @result_rows_where=matched=1
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name IN ('source_sum')
  AND freshness = 'STALE';

-- query 11
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.source_sum,publications=2,view=true,full-refreshes=2,binding-changes=1,full-refresh-last=true
REFRESH MATERIALIZED VIEW source_sum;

-- query 12
-- @skip_result_check=true
-- @result_rows_where=total=999
-- @result_rows_count=1
SELECT total FROM source_sum;

-- query 13
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.source_sum,publications=2,view=true,full-refreshes=2,binding-changes=1
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW source_sum;

-- query 14
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS source_sum;
DROP MATERIALIZED VIEW mv_${uuid0};
DROP TABLE ice_rest.ns_${uuid0}.base_${uuid0} ;
DROP SCHEMA ice_rest.ns_${uuid0};
