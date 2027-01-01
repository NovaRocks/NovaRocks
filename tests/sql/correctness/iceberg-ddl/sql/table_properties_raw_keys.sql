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
-- Raw keys of table settings that also have a SQL property. An ordinary table takes both forms.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.tblprops_raw_${uuid0};
USE ice_rest.tblprops_raw_${uuid0};

-- query 2
-- CREATE takes every accepted form of the opened keys.
CREATE TABLE created (id INTEGER, flag BOOLEAN) WITH (extra_properties = MAP(
  ARRAY['commit.retry.num-retries',
        'write.data.path',
        'write.metadata.previous-versions-max',
        'write.metadata.delete-after-commit.enabled',
        'write.object-storage.enabled',
        'write.parquet.bloom-filter-enabled.column.id',
        'write.parquet.bloom-filter-enabled.column.flag',
        'write.parquet.bloom-filter-enabled.column.missing'],
  ARRAY['7', '${iceberg_rest_warehouse}/raw_${uuid0}/created', '0', 'abc', 'abc', 'true', 'true', 'true']));

-- query 3
-- @result_contains=max_commit_retry = 7
-- @result_contains=max_previous_versions = 0
-- @result_contains=data_location = '${iceberg_rest_warehouse}/raw_${uuid0}/created'
-- @result_contains=delete_after_commit_enabled =
-- @result_contains=parquet_bloom_filter_columns = ARRAY[
-- @result_not_contains=object_store_layout_enabled
SHOW CREATE TABLE created;

-- query 4
-- Bloom filters on a BOOLEAN or an absent column are ignored.
-- @skip_result_check=true
INSERT INTO created VALUES (1, true);
INSERT INTO created VALUES (2, NULL);
INSERT INTO created VALUES (3, false);

-- query 5
SELECT id, flag FROM created ORDER BY id;

-- query 6
SELECT count(*) AS files, count_if(file_path LIKE '${iceberg_rest_warehouse}/raw_${uuid0}/created/%') AS under_data_path
FROM "created$files";

-- query 7
-- Zero still keeps one old version.
SELECT count(*) AS versions FROM "created$metadata_log_entries";

-- query 8
CREATE TABLE altered (id INTEGER, flag BOOLEAN);

-- query 9
ALTER TABLE altered SET PROPERTIES extra_properties = MAP(
  ARRAY['commit.retry.num-retries',
        'write.data.path',
        'write.metadata.previous-versions-max',
        'write.metadata.delete-after-commit.enabled',
        'write.object-storage.enabled',
        'write.parquet.bloom-filter-enabled.column.id',
        'write.parquet.bloom-filter-enabled.column.flag',
        'write.parquet.bloom-filter-enabled.column.missing'],
  ARRAY['7', '${iceberg_rest_warehouse}/raw_${uuid0}/altered', '0', 'abc', 'abc', 'true', 'true', 'true']);

-- query 10
-- @result_contains=max_commit_retry = 7
-- @result_contains=max_previous_versions = 0
-- @result_contains=data_location = '${iceberg_rest_warehouse}/raw_${uuid0}/altered'
-- @result_contains=delete_after_commit_enabled =
-- @result_contains=parquet_bloom_filter_columns = ARRAY[
-- @result_not_contains=object_store_layout_enabled
SHOW CREATE TABLE altered;

-- query 11
-- Bloom filters on a BOOLEAN or an absent column are ignored.
-- @skip_result_check=true
INSERT INTO altered VALUES (1, true);
INSERT INTO altered VALUES (2, NULL);
INSERT INTO altered VALUES (3, false);

-- query 12
SELECT id, flag FROM altered ORDER BY id;

-- query 13
SELECT count(*) AS files, count_if(file_path LIKE '${iceberg_rest_warehouse}/raw_${uuid0}/altered/%') AS under_data_path
FROM "altered$files";

-- query 14
-- Zero still keeps one old version.
SELECT count(*) AS versions FROM "altered$metadata_log_entries";

-- query 15
-- Locations are stored without a check, and -1 is a stored number like any other.
CREATE TABLE odd (id INTEGER) WITH (extra_properties = MAP(
  ARRAY['commit.retry.num-retries',
        'write.data.path',
        'write.metadata.previous-versions-max',
        'write.metadata.delete-after-commit.enabled',
        'write.object-storage.enabled',
        'write.parquet.bloom-filter-enabled.column.id'],
  ARRAY['0', '', '-1', 'true', 'true', 'abc']));

-- query 16
-- @result_contains=data_location = ''
-- @result_contains=max_commit_retry = 0
-- @result_contains=max_previous_versions = -1
-- @result_contains=object_store_layout_enabled =
-- @result_not_contains=parquet_bloom_filter_columns
SHOW CREATE TABLE odd;

-- query 17
ALTER TABLE odd SET PROPERTIES extra_properties = MAP(
  ARRAY['commit.retry.num-retries',
        'write.data.path',
        'write.metadata.previous-versions-max',
        'write.object-storage.enabled',
        'write.parquet.bloom-filter-enabled.column.id'],
  ARRAY['2147483647', 'not a uri', '5', 'abc', 'true']);

-- query 18
-- @result_contains=data_location = 'not a uri'
-- @result_contains=max_commit_retry = 2147483647
-- @result_contains=max_previous_versions = 5
-- @result_contains=parquet_bloom_filter_columns = ARRAY['id']
-- @result_not_contains=object_store_layout_enabled
SHOW CREATE TABLE odd;

-- query 19
-- Only ALTER takes the raw codec.
-- @expect_trino_error=INVALID_TABLE_PROPERTY,USER_ERROR
CREATE TABLE codec_create (id INTEGER) WITH (extra_properties = MAP(ARRAY['write.parquet.compression-codec'], ARRAY['zstd']));

-- query 20
CREATE TABLE codecs (id INTEGER);

-- query 21
-- Every accepted name can be written with, including the name that Trino stores for no compression.
-- @skip_result_check=true
ALTER TABLE codecs SET PROPERTIES extra_properties = MAP(ARRAY['write.parquet.compression-codec'], ARRAY['none']);
INSERT INTO codecs VALUES 1;

-- query 22
-- @skip_result_check=true
ALTER TABLE codecs SET PROPERTIES extra_properties = MAP(ARRAY['write.parquet.compression-codec'], ARRAY['UNCOMPRESSED']);
INSERT INTO codecs VALUES 2;

-- query 23
-- @skip_result_check=true
ALTER TABLE codecs SET PROPERTIES extra_properties = MAP(ARRAY['write.parquet.compression-codec'], ARRAY['snappy']);
INSERT INTO codecs VALUES 3;

-- query 24
-- @skip_result_check=true
ALTER TABLE codecs SET PROPERTIES extra_properties = MAP(ARRAY['write.parquet.compression-codec'], ARRAY['gzip']);
INSERT INTO codecs VALUES 4;

-- query 25
-- @skip_result_check=true
ALTER TABLE codecs SET PROPERTIES extra_properties = MAP(ARRAY['write.parquet.compression-codec'], ARRAY['Zstd']);
INSERT INTO codecs VALUES 5;

-- query 26
-- @skip_result_check=true
ALTER TABLE codecs SET PROPERTIES extra_properties = MAP(ARRAY['write.parquet.compression-codec'], ARRAY['']);
INSERT INTO codecs VALUES 6;

-- query 27
SELECT id FROM codecs ORDER BY id;

-- query 28
-- @skip_trino=Trino stores an unusable codec, and then every INSERT fails.
-- @expect_trino_error=INVALID_TABLE_PROPERTY,USER_ERROR
ALTER TABLE codecs SET PROPERTIES extra_properties = MAP(ARRAY['write.parquet.compression-codec'], ARRAY['lz4']);

-- query 29
-- @skip_trino=Trino stores an unusable codec, and then every INSERT fails.
-- @expect_trino_error=INVALID_TABLE_PROPERTY,USER_ERROR
ALTER TABLE codecs SET PROPERTIES extra_properties = MAP(ARRAY['write.parquet.compression-codec'], ARRAY['brotli']);

-- query 30
-- @skip_trino=Trino stores an unusable codec, and then every INSERT fails.
-- @expect_trino_error=INVALID_TABLE_PROPERTY,USER_ERROR
ALTER TABLE codecs SET PROPERTIES extra_properties = MAP(ARRAY['write.parquet.compression-codec'], ARRAY['abc']);

-- query 31
-- @non_trino=Trino fails with ICEBERG_CATALOG_ERROR while it creates the transaction.
-- @expect_trino_error=INVALID_TABLE_PROPERTY,USER_ERROR
CREATE TABLE refused (id INTEGER) WITH (extra_properties = MAP(ARRAY['commit.retry.num-retries'], ARRAY['abc']));

-- query 32
-- @skip_trino=Trino stores a retry count that later commits cannot use.
-- @expect_trino_error=INVALID_TABLE_PROPERTY,USER_ERROR
ALTER TABLE codecs SET PROPERTIES extra_properties = MAP(ARRAY['commit.retry.num-retries'], ARRAY['abc']);

-- query 33
-- @non_trino=Trino fails with ICEBERG_CATALOG_ERROR while it creates the transaction.
-- @expect_trino_error=INVALID_TABLE_PROPERTY,USER_ERROR
CREATE TABLE refused (id INTEGER) WITH (extra_properties = MAP(ARRAY['commit.retry.num-retries'], ARRAY['-1']));

-- query 34
-- @skip_trino=Trino stores a retry count that later commits cannot use.
-- @expect_trino_error=INVALID_TABLE_PROPERTY,USER_ERROR
ALTER TABLE codecs SET PROPERTIES extra_properties = MAP(ARRAY['commit.retry.num-retries'], ARRAY['-1']);

-- query 35
-- @non_trino=Trino fails with ICEBERG_CATALOG_ERROR while it creates the transaction.
-- @expect_trino_error=INVALID_TABLE_PROPERTY,USER_ERROR
CREATE TABLE refused (id INTEGER) WITH (extra_properties = MAP(ARRAY['commit.retry.num-retries'], ARRAY['2147483648']));

-- query 36
-- @skip_trino=Trino stores a retry count that later commits cannot use.
-- @expect_trino_error=INVALID_TABLE_PROPERTY,USER_ERROR
ALTER TABLE codecs SET PROPERTIES extra_properties = MAP(ARRAY['commit.retry.num-retries'], ARRAY['2147483648']);

-- query 37
-- @skip_trino=Trino creates a table whose next commit fails.
-- @expect_trino_error=INVALID_TABLE_PROPERTY,USER_ERROR
CREATE TABLE refused (id INTEGER) WITH (extra_properties = MAP(ARRAY['write.metadata.previous-versions-max'], ARRAY['abc']));

-- query 38
-- @non_trino=Trino fails with ICEBERG_COMMIT_ERROR when the catalog reads the value.
-- @expect_trino_error=INVALID_TABLE_PROPERTY,USER_ERROR
ALTER TABLE codecs SET PROPERTIES extra_properties = MAP(ARRAY['write.metadata.previous-versions-max'], ARRAY['abc']);

-- query 39
-- The refused statements left no table and no setting.
-- @skip_trino=Trino created the table above.
SHOW TABLES LIKE 'refused';

-- query 40
-- @skip_trino=Trino stored the values above.
SELECT count(*) AS stored FROM "codecs$properties"
WHERE key IN ('commit.retry.num-retries', 'write.metadata.previous-versions-max') OR (key = 'write.parquet.compression-codec' AND value <> '');

-- query 41
-- @expect_trino_error=INVALID_TABLE_PROPERTY,USER_ERROR
CREATE TABLE refused (id INTEGER) WITH (parquet_bloom_filter_columns = ARRAY['id'], extra_properties = MAP(ARRAY['write.parquet.bloom-filter-enabled.column.id'], ARRAY['true']));

-- query 42
-- @skip_trino=Trino applies one of the two values.
-- @expect_trino_error=INVALID_TABLE_PROPERTY,USER_ERROR
ALTER TABLE codecs SET PROPERTIES parquet_bloom_filter_columns = ARRAY['id'], extra_properties = MAP(ARRAY['write.parquet.bloom-filter-enabled.column.id'], ARRAY['true']);

-- query 43
-- @expect_trino_error=INVALID_TABLE_PROPERTY,USER_ERROR
CREATE TABLE refused (id INTEGER) WITH (max_commit_retry = 3, extra_properties = MAP(ARRAY['commit.retry.num-retries'], ARRAY['3']));

-- query 44
-- @skip_trino=Trino applies one of the two values.
-- @expect_trino_error=INVALID_TABLE_PROPERTY,USER_ERROR
ALTER TABLE codecs SET PROPERTIES max_commit_retry = 3, extra_properties = MAP(ARRAY['commit.retry.num-retries'], ARRAY['3']);

-- query 45
-- @expect_trino_error=INVALID_TABLE_PROPERTY,USER_ERROR
CREATE TABLE refused (id INTEGER) WITH (object_store_layout_enabled = true, extra_properties = MAP(ARRAY['write.object-storage.enabled'], ARRAY['true']));

-- query 46
-- @skip_trino=Trino applies one of the two values.
-- @expect_trino_error=INVALID_TABLE_PROPERTY,USER_ERROR
ALTER TABLE codecs SET PROPERTIES object_store_layout_enabled = true, extra_properties = MAP(ARRAY['write.object-storage.enabled'], ARRAY['true']);

-- query 47
-- FALSE stores nothing on CREATE, so the raw key decides.
CREATE TABLE layout_off (id INTEGER) WITH (object_store_layout_enabled = false, extra_properties = MAP(ARRAY['write.object-storage.enabled'], ARRAY['true']));

-- query 48
-- @result_contains=object_store_layout_enabled =
SHOW CREATE TABLE layout_off;

-- query 49
-- @skip_trino=unset_extra_properties is a NovaRocks procedure.
ALTER TABLE altered EXECUTE unset_extra_properties(keys => ARRAY['commit.retry.num-retries',
        'write.data.path',
        'write.metadata.previous-versions-max',
        'write.metadata.delete-after-commit.enabled',
        'write.object-storage.enabled',
        'write.parquet.bloom-filter-enabled.column.id',
        'write.parquet.bloom-filter-enabled.column.flag',
        'write.parquet.bloom-filter-enabled.column.missing'], if_exists => false);

-- query 50
-- @skip_trino=The step above ran only on NovaRocks.
SELECT count(*) AS remaining FROM "altered$properties"
WHERE key IN ('commit.retry.num-retries', 'write.data.path', 'write.metadata.previous-versions-max',
              'write.metadata.delete-after-commit.enabled', 'write.object-storage.enabled')
   OR key LIKE 'write.parquet.bloom-filter-enabled.column.%';

-- query 51
-- @skip_trino=unset_extra_properties is a NovaRocks procedure.
-- @skip_result_check=true
ALTER TABLE codecs EXECUTE unset_extra_properties(keys => ARRAY['write.parquet.compression-codec'], if_exists => false);
INSERT INTO codecs VALUES 7;

-- query 52
-- Four commits exceed the two old versions that both tables keep in their log.
-- @skip_result_check=true
CREATE TABLE cleaned (id INTEGER) WITH (location = '${iceberg_rest_warehouse}/raw_${uuid0}/cleaned', extra_properties = MAP(
  ARRAY['write.metadata.previous-versions-max',
        'write.metadata.delete-after-commit.enabled'],
  ARRAY['2', 'true']));
INSERT INTO cleaned VALUES 1;
INSERT INTO cleaned VALUES 2;
INSERT INTO cleaned VALUES 3;
INSERT INTO cleaned VALUES 4;

-- query 53
-- @skip_result_check=true
CREATE TABLE retained (id INTEGER) WITH (location = '${iceberg_rest_warehouse}/raw_${uuid0}/retained', extra_properties = MAP(
  ARRAY['write.metadata.previous-versions-max',
        'write.metadata.delete-after-commit.enabled'],
  ARRAY['2', 'abc']));
INSERT INTO retained VALUES 1;
INSERT INTO retained VALUES 2;
INSERT INTO retained VALUES 3;
INSERT INTO retained VALUES 4;

-- query 54
SELECT (SELECT count(*) FROM "cleaned$metadata_log_entries") AS cleaned,
       (SELECT count(*) FROM "retained$metadata_log_entries") AS retained;

-- query 55
-- Only the literal true lets a commit delete the versions that leave the log.
-- @result_contains=OLD_METADATA_FOLLOWS_SETTING
shell: set -eu
export PYTHONPATH="${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures"
python3 - '${iceberg_rest_warehouse}/raw_${uuid0}' <<'PYTHON'
import sys

from object_store import list_objects

def versions(table):
    objects = list_objects(f"{sys.argv[1]}/{table}/metadata/")
    return sum(uri.endswith(".metadata.json") for uri in objects)

cleaned, retained = versions("cleaned"), versions("retained")
assert cleaned == 3 and retained > 3, (cleaned, retained)
print("OLD_METADATA_FOLLOWS_SETTING")
PYTHON

-- query 56
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS created;
DROP TABLE IF EXISTS altered;
DROP TABLE IF EXISTS odd;
DROP TABLE IF EXISTS codecs;
DROP TABLE IF EXISTS layout_off;
DROP TABLE IF EXISTS cleaned;
DROP TABLE IF EXISTS retained;
DROP TABLE IF EXISTS refused;
DROP SCHEMA ice_rest.tblprops_raw_${uuid0};
