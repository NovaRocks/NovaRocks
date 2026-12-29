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

DROP TABLE IF EXISTS ${case_db}.t;
CREATE TABLE ${case_db}.t (id INT, name VARCHAR) WITH (format_version = 3);
INSERT INTO ${case_db}.t VALUES ROW(1, 'alice'), ROW(2, 'bob');

ALTER TABLE ${case_db}.t ADD COLUMN d DATE DEFAULT '2024-01-01';
ALTER TABLE ${case_db}.t ADD COLUMN dt TIMESTAMP(6) DEFAULT '2024-01-01 12:00:00.123456';

SELECT id, name, d, dt FROM ${case_db}.t ORDER BY id;

INSERT INTO ${case_db}.t (id, name) VALUES ROW(3, 'charlie');
SELECT id, name, d, dt FROM ${case_db}.t ORDER BY id;

CREATE TABLE ${case_db}.before_promotion AS
SELECT r.snapshot_id, f.file_path FROM ${case_db}."t$refs" r CROSS JOIN ${case_db}."t$files" f
WHERE r.name = 'main' AND f.content = 0;
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
ALTER TABLE ${case_db}.t ALTER COLUMN d SET DATA TYPE TIMESTAMP(6);
SELECT count(*) AS changed_files FROM ${case_db}.before_promotion b FULL JOIN (
    SELECT r.snapshot_id, f.file_path FROM ${case_db}."t$refs" r CROSS JOIN ${case_db}."t$files" f
    WHERE r.name = 'main' AND f.content = 0
) a ON a.snapshot_id = b.snapshot_id AND a.file_path = b.file_path
WHERE a.file_path IS NULL OR b.file_path IS NULL;
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
SELECT id, d, dt FROM ${case_db}.t ORDER BY id;
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
INSERT INTO ${case_db}.t (id, name) VALUES ROW(4, 'dora');
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
INSERT INTO ${case_db}.t (id, name, d) VALUES ROW(5, 'ella', NULL);
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
SELECT id, d, dt FROM ${case_db}.t ORDER BY id;
DROP TABLE ${case_db}.before_promotion;
DROP TABLE ${case_db}.t;

CREATE TABLE ${case_db}.t (id INT) WITH (format_version = 3);
INSERT INTO ${case_db}.t VALUES (1);
ALTER TABLE ${case_db}.t ADD COLUMN d DATE DEFAULT '2300-01-01';
CREATE TABLE ${case_db}.before_promotion AS
SELECT r.snapshot_id, f.file_path FROM ${case_db}."t$refs" r CROSS JOIN ${case_db}."t$files" f
WHERE r.name = 'main' AND f.content = 0;
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
-- @expect_error=DATE overflows the target timestamp at midnight
ALTER TABLE ${case_db}.t ALTER COLUMN d SET DATA TYPE TIMESTAMP(9);
SELECT count(*) AS changed_files FROM ${case_db}.before_promotion b FULL JOIN (
    SELECT r.snapshot_id, f.file_path FROM ${case_db}."t$refs" r CROSS JOIN ${case_db}."t$files" f
    WHERE r.name = 'main' AND f.content = 0
) a ON a.snapshot_id = b.snapshot_id AND a.file_path = b.file_path
WHERE a.file_path IS NULL OR b.file_path IS NULL;
INSERT INTO ${case_db}.t (id) VALUES (2);
SELECT id, d FROM ${case_db}.t ORDER BY id;
DROP TABLE ${case_db}.before_promotion;
DROP TABLE ${case_db}.t;
