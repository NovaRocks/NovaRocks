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
-- Public maintenance has one result set, including before first publication.
-- Zero-valued rows make the region rollup cheaper without changing either total.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.ns_${uuid0};
USE ice_rest.ns_${uuid0};
CREATE TABLE orders (id BIGINT NOT NULL, region VARCHAR, day VARCHAR, amount DECIMAL(20,0))
WITH (format_version = 3);
INSERT INTO orders VALUES (1, 'east', 'd1', 10), (2, 'east', 'd2', 20), (3, 'west', 'd1', 7);
INSERT INTO orders SELECT number, IF(number % 2 = 0, 'east', 'west'), 'd2', BIGINT '0'
FROM TABLE(sequence(4, 1200)) t(number);
CREATE MATERIALIZED VIEW order_rows WHEN STALE FAIL AS SELECT id, amount FROM orders;
CREATE MATERIALIZED VIEW sales_mv WHEN STALE FAIL AS
SELECT region, day, COUNT(*) AS c, SUM(amount) AS total FROM orders GROUP BY region, day;

-- query 2
ALTER MATERIALIZED VIEW order_rows EXECUTE optimize;

-- query 3
ALTER MATERIALIZED VIEW sales_mv EXECUTE optimize(file_size_threshold => '1.5MB');

-- query 4
ALTER MATERIALIZED VIEW sales_mv EXECUTE optimize_manifests;

-- query 5
ALTER MATERIALIZED VIEW sales_mv EXECUTE expire_snapshots;

-- query 6
ALTER MATERIALIZED VIEW sales_mv EXECUTE remove_orphan_files;

-- query 7
-- @skip_result_check=true
REFRESH MATERIALIZED VIEW order_rows;
REFRESH MATERIALIZED VIEW sales_mv;

-- query 8
ALTER MATERIALIZED VIEW order_rows EXECUTE optimize('0B');

-- query 9
ALTER MATERIALIZED VIEW sales_mv EXECUTE optimize('0B');

-- query 10
ALTER MATERIALIZED VIEW order_rows EXECUTE expire_snapshots('7d', 1, true);

-- query 11
ALTER MATERIALIZED VIEW sales_mv EXECUTE expire_snapshots(retain_last => 1, retention_threshold => '7d');

-- query 12
-- @skip_result_check=true
-- @result_rows_where=metric_name=deleted_files_count
-- @result_rows_count=1
-- @result_rows_expect=metric_value=0
-- @result_contains=processed_manifests_count
-- @result_contains=active_files_count
-- @result_contains=scanned_files_count
-- @result_contains=deleted_bytes	0
ALTER MATERIALIZED VIEW sales_mv EXECUTE remove_orphan_files(retention_threshold => '7d');

-- query 13
-- @expect_trino_error=INVALID_PROCEDURE_ARGUMENT,USER_ERROR
ALTER MATERIALIZED VIEW sales_mv EXECUTE expire_snapshots('1d');

-- query 14
-- @skip_result_check=true
SET SESSION ice_rest.expire_snapshots_min_retention = '1d';

-- query 15
ALTER MATERIALIZED VIEW sales_mv EXECUTE expire_snapshots('1d');

-- query 16
-- @expect_trino_error=INVALID_PROCEDURE_ARGUMENT,USER_ERROR
ALTER MATERIALIZED VIEW sales_mv EXECUTE remove_orphan_files('1d');

-- query 17
-- @skip_result_check=true
RESET SESSION ice_rest.expire_snapshots_min_retention;
SET SESSION ice_rest.remove_orphan_files_min_retention = '1d';

-- query 18
-- @skip_result_check=true
-- @result_rows_where=metric_name=deleted_files_count
-- @result_rows_count=1
-- @result_rows_expect=metric_value=0
-- @result_contains=processed_manifests_count
-- @result_contains=active_files_count
-- @result_contains=scanned_files_count
-- @result_contains=deleted_bytes	0
ALTER MATERIALIZED VIEW order_rows EXECUTE remove_orphan_files('1d');

-- query 19
-- @expect_trino_error=INVALID_PROCEDURE_ARGUMENT,USER_ERROR
ALTER MATERIALIZED VIEW order_rows EXECUTE expire_snapshots('1d');

-- query 20
-- @skip_result_check=true
RESET SESSION ice_rest.remove_orphan_files_min_retention;

-- query 21
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER MATERIALIZED VIEW sales_mv EXECUTE optimize WHERE region = 'east';

-- query 22
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER MATERIALIZED VIEW sales_mv EXECUTE optimize(sorted_by => ARRAY['region']);

-- query 23
-- These are registered base-table procedures, unlike the unknown rebuild below.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER MATERIALIZED VIEW sales_mv EXECUTE drop_extended_stats;

-- query 24
-- @expect_trino_error=PROCEDURE_NOT_FOUND,USER_ERROR
ALTER MATERIALIZED VIEW sales_mv EXECUTE rebuild;

-- query 25
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER MATERIALIZED VIEW sales_mv EXECUTE add_files(location => 's3://warehouse/absent/', format => 'PARQUET');

-- query 26
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
ALTER MATERIALIZED VIEW sales_mv EXECUTE expire_snapshots('7d', retain_last => 2);

-- query 27
-- @expect_trino_error=DUPLICATE_PROPERTY,USER_ERROR
ALTER MATERIALIZED VIEW sales_mv EXECUTE expire_snapshots(retain_last => 1, retain_last => 2);

-- query 28
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
ALTER MATERIALIZED VIEW sales_mv EXECUTE optimize_manifests(1);

-- query 29
-- @expect_trino_error=INVALID_PROCEDURE_ARGUMENT,USER_ERROR
ALTER MATERIALIZED VIEW sales_mv EXECUTE remove_orphan_files(older_than => '7d');

-- query 30
-- @expect_trino_error=INVALID_PROCEDURE_ARGUMENT,USER_ERROR
ALTER MATERIALIZED VIEW sales_mv EXECUTE optimize(file_size_threshold => NULL);

-- query 31
-- @expect_trino_error=INVALID_PROCEDURE_ARGUMENT,USER_ERROR
ALTER MATERIALIZED VIEW sales_mv EXECUTE expire_snapshots(retain_last => 'one');

-- query 32
-- @expect_trino_error=INVALID_PROCEDURE_ARGUMENT,USER_ERROR
ALTER MATERIALIZED VIEW sales_mv EXECUTE expire_snapshots(retain_last => 0);

-- query 33
SELECT id, amount FROM order_rows WHERE id <= 3 ORDER BY id;

-- query 34
SELECT region, SUM(total) AS amount FROM sales_mv GROUP BY region ORDER BY region;

-- query 35
-- @skip_result_check=true
-- @explain_contains=rewritten with mv: sales_mv
SELECT region, SUM(amount) FROM orders GROUP BY region;

-- query 36
SELECT region, SUM(amount) AS amount FROM orders GROUP BY region ORDER BY region;

-- query 37
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER MATERIALIZED VIEW sales_mv EXECUTE rollback_to_snapshot(1);

-- query 38
-- @cleanup=true
-- @skip_result_check=true
DROP MATERIALIZED VIEW IF EXISTS ice_rest.ns_${uuid0}.order_rows;
DROP MATERIALIZED VIEW IF EXISTS ice_rest.ns_${uuid0}.sales_mv;
DROP TABLE IF EXISTS ice_rest.ns_${uuid0}.orders;
DROP SCHEMA IF EXISTS ice_rest.ns_${uuid0};
