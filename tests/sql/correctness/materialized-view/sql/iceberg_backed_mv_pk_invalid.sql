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
-- Unknown properties must be rejected before creating or replacing any lake object.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
CREATE TABLE ice_rest.ns_${uuid0}.orders (
  order_id BIGINT NOT NULL,
  customer VARCHAR,
  amount DOUBLE,
  tags ARRAY<VARCHAR>
) WITH (format_version = 3);
INSERT INTO ice_rest.ns_${uuid0}.orders VALUES
  ROW(1, 'A', 100.0, ['x']),
  ROW(2, 'B', 200.0, ['y']);
USE ice_rest.ns_${uuid0};

-- query 2
-- @result_contains=MV_OBJECTS_VERIFIED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_public_view_read_receipts.py" property-rejection '${iceberg_rest_uri}' 'ns_${uuid0}' empty

-- query 3
-- @expect_trino_error=INVALID_MATERIALIZED_VIEW_PROPERTY,USER_ERROR
CREATE MATERIALIZED VIEW mv_rows WITH (primary_key = ARRAY['order_id']) AS SELECT order_id FROM orders;

-- query 4
-- @result_contains=MV_OBJECTS_VERIFIED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_public_view_read_receipts.py" property-rejection '${iceberg_rest_uri}' 'ns_${uuid0}' empty

-- query 5
-- @expect_trino_error=INVALID_MATERIALIZED_VIEW_PROPERTY,USER_ERROR
CREATE MATERIALIZED VIEW mv_groups WITH (PrImArY_KeY = ARRAY['order_id']) AS SELECT customer, count(*) AS c FROM orders GROUP BY customer;

-- query 6
-- @expect_trino_error=INVALID_MATERIALIZED_VIEW_PROPERTY,USER_ERROR
CREATE MATERIALIZED VIEW mv_groups WITH (primary_key = DEFAULT) AS SELECT customer, count(*) AS c FROM orders GROUP BY customer;

-- query 7
-- @expect_trino_error=INVALID_MATERIALIZED_VIEW_PROPERTY,USER_ERROR
CREATE MATERIALIZED VIEW mv_groups WITH (primary_key = ARRAY[]) AS SELECT customer, count(*) AS c FROM orders GROUP BY customer;

-- query 8
-- @expect_trino_error=INVALID_MATERIALIZED_VIEW_PROPERTY,USER_ERROR
CREATE MATERIALIZED VIEW mv_groups WITH (primary_key = ARRAY['order_id','order_id']) AS SELECT customer, count(*) AS c FROM orders GROUP BY customer;

-- query 9
-- @result_contains=MV_OBJECTS_VERIFIED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_public_view_read_receipts.py" property-rejection '${iceberg_rest_uri}' 'ns_${uuid0}' empty

-- query 10
-- @skip_result_check=true
CREATE MATERIALIZED VIEW mv_rows AS SELECT order_id FROM orders;
REFRESH MATERIALIZED VIEW mv_rows;

-- query 11
-- @result_contains=MV_OBJECTS_VERIFIED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_public_view_read_receipts.py" property-rejection '${iceberg_rest_uri}' 'ns_${uuid0}' before

-- query 12
-- @expect_trino_error=INVALID_MATERIALIZED_VIEW_PROPERTY,USER_ERROR
CREATE OR REPLACE MATERIALIZED VIEW mv_rows WITH (primary_key = ARRAY['order_id']) AS SELECT order_id, customer FROM orders;

-- query 13
-- An ordinary table accepts these raw keys. The storage of a materialized view takes the SQL properties only.
-- @expect_error=Illegal keys in extra_properties: [
CREATE MATERIALIZED VIEW mv_groups WITH (extra_properties = MAP(
  ARRAY['commit.retry.num-retries', 'write.data.path', 'write.metadata.previous-versions-max',
        'write.metadata.delete-after-commit.enabled', 'write.object-storage.enabled',
        'write.parquet.bloom-filter-enabled.column.customer'],
  ARRAY['3', 's3://warehouse/mv-data', '3', 'true', 'true', 'true']))
AS SELECT customer, count(*) AS c FROM orders GROUP BY customer;

-- query 14
-- @expect_error=Illegal keys in extra_properties: [write.data.path]
ALTER MATERIALIZED VIEW mv_rows SET PROPERTIES extra_properties = MAP(ARRAY['write.data.path'], ARRAY['s3://warehouse/mv-data']);

-- query 15
-- @expect_error=Illegal keys in extra_properties: [write.metadata.previous-versions-max]
ALTER MATERIALIZED VIEW mv_rows SET PROPERTIES extra_properties = MAP(ARRAY['write.metadata.previous-versions-max'], ARRAY['3']);

-- query 16
-- @result_contains=MV_OBJECTS_VERIFIED
shell: python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/correctness/materialized-view/mv_public_view_read_receipts.py" property-rejection '${iceberg_rest_uri}' 'ns_${uuid0}' after

-- query 17
-- @skip_result_check=true
CREATE MATERIALIZED VIEW mv_groups AS SELECT customer, count(*) AS c FROM orders GROUP BY customer;
REFRESH MATERIALIZED VIEW mv_groups;

-- query 18
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS mv_groups;
DROP MATERIALIZED VIEW IF EXISTS mv_rows;
DROP TABLE ice_rest.ns_${uuid0}.orders;
DROP SCHEMA ice_rest.ns_${uuid0};
