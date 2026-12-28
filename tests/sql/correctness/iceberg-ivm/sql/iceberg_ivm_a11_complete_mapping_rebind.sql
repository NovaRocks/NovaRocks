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

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
USE ice_rest.ns_${uuid0};
CREATE TABLE source_rows (id BIGINT, unused VARCHAR) WITH (format_version = 3);
INSERT INTO source_rows VALUES (1, 'east'), (2, 'west');

-- query 2
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
table_tool="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py"
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_${uuid0}' source_rows set-properties 'schema.name-mapping.default=[{"field-id":1,"names":["id"]},{"field-id":2,"names":["unused","a"]}]'

-- query 3
-- @skip_result_check=true
CREATE MATERIALIZED VIEW projected GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL AS SELECT id FROM source_rows;
CREATE MATERIALIZED VIEW counted AS SELECT count(*) AS total FROM source_rows;
REFRESH MATERIALIZED VIEW projected;
REFRESH MATERIALIZED VIEW counted;
SET SESSION novarocks_enable_materialized_view_rewrite = true;

-- query 4
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
table_tool="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py"
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_${uuid0}' source_rows set-properties 'schema.name-mapping.default=[{"field-id": 1, "names": ["id"]}, {"field-id": 2, "names": ["unused", "a"]}]'

-- query 5
-- @skip_result_check=true
-- @result_rows_where=matched=2
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name IN ('projected', 'counted')
  AND freshness = 'FRESH';

-- query 6
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.projected,publications=1,view=true,full-refreshes=1
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW projected;

-- query 7
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.counted,publications=1,view=true,full-refreshes=1
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW counted;

-- query 8
-- @skip_result_check=true
-- @result_contains=rewritten with mv: counted
EXPLAIN SELECT count(*) AS total FROM source_rows;

-- query 9
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
table_tool="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py"
python3 "$table_tool" '${iceberg_rest_uri}' 'ns_${uuid0}' source_rows set-properties 'schema.name-mapping.default=[{"field-id":1,"names":["id"]},{"field-id":2,"names":["unused","b"]}]'

-- query 10
-- @skip_result_check=true
-- @result_rows_where=matched=2
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name IN ('projected', 'counted')
  AND freshness = 'STALE';

-- query 11
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT * FROM projected;

-- query 12
-- @skip_result_check=true
-- @result_rows_where=total=2
-- @result_rows_count=1
SELECT total FROM counted;

-- query 13
-- @skip_result_check=true
-- @result_not_contains=rewritten with mv:
EXPLAIN SELECT count(*) AS total FROM source_rows;

-- query 14
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.projected,publications=1,view=true,full-refreshes=1
-- @result_contains=MV binding changed: complete name mapping for source occurrence
EXPLAIN REFRESH MATERIALIZED VIEW projected;

-- query 15
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.projected,publications=2,view=true,full-refreshes=2,binding-changes=1
REFRESH MATERIALIZED VIEW projected;

-- query 16
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.projected,publications=2,view=true,full-refreshes=2,binding-changes=1
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW projected;

-- query 17
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.counted,publications=1,view=true,full-refreshes=1
-- @result_contains=MV binding changed: complete name mapping for source occurrence
EXPLAIN REFRESH MATERIALIZED VIEW counted;

-- query 18
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.counted,publications=2,view=true,full-refreshes=2,binding-changes=1
REFRESH MATERIALIZED VIEW counted;

-- query 19
-- @skip_result_check=true
-- @mv_rest_document_graph=ns_${uuid0}.counted,publications=2,view=true,full-refreshes=2,binding-changes=1
-- @expect_update_count=0
REFRESH MATERIALIZED VIEW counted;

-- query 20
-- @skip_result_check=true
-- @result_rows_where=matched=2
-- @result_rows_count=1
SELECT count(*) AS matched FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'ns_${uuid0}' AND name IN ('projected', 'counted')
  AND freshness = 'FRESH';

-- query 21
-- @skip_result_check=true
-- @result_rows_where=n=2
-- @result_rows_expect=total=3
-- @result_rows_count=1
SELECT count(*) AS n, sum(id) AS total FROM projected;

-- query 22
-- @skip_result_check=true
-- @result_rows_where=total=2
-- @result_rows_count=1
SELECT total FROM counted;

-- query 23
-- @skip_result_check=true
-- @cleanup=true
DROP MATERIALIZED VIEW IF EXISTS counted;
DROP MATERIALIZED VIEW IF EXISTS projected;
DROP TABLE IF EXISTS source_rows;
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};
