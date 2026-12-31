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
-- Test Objective:
-- 1. Validate DATE and TIMESTAMP DEFAULT with mid-2024 calendar dates.
--    v3_default_primitive_types.sql uses the epoch + epoch-plus-1, which is
--    a different reference point.

CREATE SCHEMA ice_rest.date_defaults_${uuid0};
USE ice_rest.date_defaults_${uuid0};
CREATE TABLE t (id INT, name VARCHAR) WITH (format_version = 3);
INSERT INTO t VALUES ROW(1, 'alice'), ROW(2, 'bob');

ALTER TABLE t ADD COLUMN d DATE DEFAULT DATE '2024-01-01';
ALTER TABLE t ADD COLUMN dt TIMESTAMP(6) DEFAULT TIMESTAMP '2024-01-01 12:00:00.123456';

SELECT id, name, d, dt FROM t ORDER BY id;

INSERT INTO t (id, name) VALUES ROW(3, 'charlie');
SELECT id, name, d, dt FROM t ORDER BY id;

CREATE TABLE before_promotion AS
SELECT r.snapshot_id, f.path AS manifest_path FROM "t$refs" r CROSS JOIN "t$manifests" f
WHERE r.name = 'main';
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
ALTER TABLE t ALTER COLUMN d SET DATA TYPE TIMESTAMP(6);
SELECT count(*) AS changed_manifests FROM before_promotion b FULL JOIN (
    SELECT r.snapshot_id, f.path AS manifest_path FROM "t$refs" r CROSS JOIN "t$manifests" f
    WHERE r.name = 'main'
) a ON a.snapshot_id = b.snapshot_id AND a.manifest_path = b.manifest_path
WHERE a.manifest_path IS NULL OR b.manifest_path IS NULL;
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
SELECT id, d, dt FROM t ORDER BY id;
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
INSERT INTO t (id, name) VALUES ROW(4, 'dora');
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
INSERT INTO t (id, name, d) VALUES ROW(5, 'ella', NULL);
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
SELECT id, d, dt FROM t ORDER BY id;
DROP TABLE before_promotion;
DROP TABLE t;

CREATE TABLE t (id INT) WITH (format_version = 3);
INSERT INTO t VALUES (1);
ALTER TABLE t ADD COLUMN d DATE DEFAULT DATE '2300-01-01';
CREATE TABLE before_promotion AS
SELECT r.snapshot_id, f.path AS manifest_path FROM "t$refs" r CROSS JOIN "t$manifests" f
WHERE r.name = 'main';
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
-- @expect_error=[query.execution.unsupported] Unsupported: Unsupported: Iceberg field d (ID 2) initial-default: DATE overflows the target timestamp at midnight
ALTER TABLE t ALTER COLUMN d SET DATA TYPE TIMESTAMP(9);
SELECT count(*) AS changed_manifests FROM before_promotion b FULL JOIN (
    SELECT r.snapshot_id, f.path AS manifest_path FROM "t$refs" r CROSS JOIN "t$manifests" f
    WHERE r.name = 'main'
) a ON a.snapshot_id = b.snapshot_id AND a.manifest_path = b.manifest_path
WHERE a.manifest_path IS NULL OR b.manifest_path IS NULL;
INSERT INTO t (id) VALUES (2);
SELECT id, d FROM t ORDER BY id;
DROP TABLE before_promotion;
DROP TABLE t;
DROP SCHEMA ice_rest.date_defaults_${uuid0};
