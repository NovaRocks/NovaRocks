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
-- DATE -> TIMESTAMP widen.

-- query 1
CREATE SCHEMA ice_rest.schema_date_${uuid0};
USE ice_rest.schema_date_${uuid0};
DROP TABLE IF EXISTS events;
CREATE TABLE events (
  id INT,
  occurred_on DATE
) WITH (format_version = 2);
INSERT INTO events VALUES ROW(1, DATE '2026-01-15');

-- query 2
SELECT id, occurred_on FROM events ORDER BY id;

-- query 3
CREATE TABLE old_files AS
SELECT r.snapshot_id, f.file_path FROM "events$refs" r CROSS JOIN "events$files" f
WHERE r.name = 'main' AND f.content = 0;

-- query 4
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
ALTER TABLE events ALTER COLUMN occurred_on SET DATA TYPE TIMESTAMP(6);

-- query 5
SELECT id, occurred_on FROM events ORDER BY id;

-- query 6
SELECT count(*) AS changed_files FROM old_files b FULL JOIN (
    SELECT r.snapshot_id, f.file_path FROM "events$refs" r CROSS JOIN "events$files" f
    WHERE r.name = 'main' AND f.content = 0
) a ON a.snapshot_id = b.snapshot_id AND a.file_path = b.file_path
WHERE a.file_path IS NULL OR b.file_path IS NULL;

-- query 7
-- @only_trino=true
DROP TABLE old_files;
DROP TABLE events;
CREATE TABLE events (id INT, occurred_on DATE) WITH (format_version = 3);
INSERT INTO events VALUES (1, DATE '2000-02-29'), (2, DATE '1969-12-31'), (3, NULL);
CREATE TABLE old_files AS
SELECT r.snapshot_id, f.file_path FROM "events$refs" r CROSS JOIN "events$files" f
WHERE r.name = 'main' AND f.content = 0;

-- query 8
-- @skip_trino=The statistics_collect_on_write table property disables write statistics on NovaRocks.
DROP TABLE old_files;
DROP TABLE events;
CREATE TABLE events (id INT, occurred_on DATE) WITH (format_version = 3, statistics_collect_on_write = false);
INSERT INTO events VALUES (1, DATE '2000-02-29'), (2, DATE '1969-12-31'), (3, NULL);
CREATE TABLE old_files AS
SELECT r.snapshot_id, f.file_path FROM "events$refs" r CROSS JOIN "events$files" f
WHERE r.name = 'main' AND f.content = 0;

-- query 9
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
ALTER TABLE events ALTER COLUMN occurred_on SET DATA TYPE TIMESTAMP(6);

-- query 10
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
SELECT count(*) AS changed_files FROM old_files b FULL JOIN (
    SELECT r.snapshot_id, f.file_path FROM "events$refs" r CROSS JOIN "events$files" f
    WHERE r.name = 'main' AND f.content = 0
) a ON a.snapshot_id = b.snapshot_id AND a.file_path = b.file_path
WHERE a.file_path IS NULL OR b.file_path IS NULL;

-- query 11
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
SELECT id, occurred_on FROM events ORDER BY id;

-- query 12
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
SHOW STATS FOR events;

-- query 13
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
INSERT INTO events VALUES (4, TIMESTAMP '2026-02-20 11:22:33.123456');

-- query 14
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
SELECT id, occurred_on FROM events ORDER BY id;

-- query 15
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
SHOW STATS FOR events;

-- query 16
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
SELECT count(*) AS lost_files FROM old_files b LEFT JOIN "events$files" f ON b.file_path = f.file_path
WHERE f.file_path IS NULL;

-- query 17
-- @only_trino=true
DROP TABLE old_files;
DROP TABLE events;
CREATE TABLE events (id INT, occurred_on DATE) WITH (format_version = 3);
INSERT INTO events VALUES (1, DATE '2000-02-29'), (2, DATE '1969-12-31'), (3, NULL);
CREATE TABLE old_files AS
SELECT r.snapshot_id, f.file_path FROM "events$refs" r CROSS JOIN "events$files" f
WHERE r.name = 'main' AND f.content = 0;

-- query 18
-- @skip_trino=The statistics_collect_on_write table property disables write statistics on NovaRocks.
DROP TABLE old_files;
DROP TABLE events;
CREATE TABLE events (id INT, occurred_on DATE) WITH (format_version = 3, statistics_collect_on_write = false);
INSERT INTO events VALUES (1, DATE '2000-02-29'), (2, DATE '1969-12-31'), (3, NULL);
CREATE TABLE old_files AS
SELECT r.snapshot_id, f.file_path FROM "events$refs" r CROSS JOIN "events$files" f
WHERE r.name = 'main' AND f.content = 0;

-- query 19
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
ALTER TABLE events ALTER COLUMN occurred_on SET DATA TYPE TIMESTAMP(9);

-- query 20
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
SELECT count(*) AS changed_files FROM old_files b FULL JOIN (
    SELECT r.snapshot_id, f.file_path FROM "events$refs" r CROSS JOIN "events$files" f
    WHERE r.name = 'main' AND f.content = 0
) a ON a.snapshot_id = b.snapshot_id AND a.file_path = b.file_path
WHERE a.file_path IS NULL OR b.file_path IS NULL;

-- query 21
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
SELECT id, occurred_on FROM events ORDER BY id;

-- query 22
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
SHOW STATS FOR events;

-- query 23
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
INSERT INTO events VALUES (4, TIMESTAMP '2026-02-20 11:22:33.123456');

-- query 24
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
SELECT id, occurred_on FROM events ORDER BY id;

-- query 25
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
SHOW STATS FOR events;

-- query 26
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
SELECT count(*) AS lost_files FROM old_files b LEFT JOIN "events$files" f ON b.file_path = f.file_path
WHERE f.file_path IS NULL;

-- query 27
DROP TABLE old_files;
DROP TABLE events;
CREATE TABLE events (id INT, occurred_on DATE) WITH (format_version = 3, partitioning = ARRAY['day(occurred_on)']);
INSERT INTO events VALUES (1, DATE '2000-02-29');

-- query 28
-- @skip_trino=The REST catalog cannot rebind an active DATE transform.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
-- @expect_error=[query.execution.unsupported] Unsupported: Unsupported: Iceberg DATE promotion cannot rebind active
ALTER TABLE events ALTER COLUMN occurred_on SET DATA TYPE TIMESTAMP(6);

-- query 29
SELECT id, occurred_on FROM events;

-- query 30
ALTER TABLE events SET PROPERTIES partitioning = ARRAY[];

-- query 31
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
ALTER TABLE events ALTER COLUMN occurred_on SET DATA TYPE TIMESTAMP(6);

-- query 32
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
SELECT id, occurred_on FROM events WHERE occurred_on = TIMESTAMP '2000-02-29 00:00:00';

-- query 33
DROP TABLE events;
CREATE TABLE events (id INT, occurred_on DATE) WITH (format_version = 3, partitioning = ARRAY['bucket(occurred_on, 16)']);
INSERT INTO events VALUES (1, DATE '2000-02-29');

-- query 34
-- @skip_trino=Iceberg Java does not publish v3 DATE to TIMESTAMP changes.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
-- @expect_error=[query.execution.unsupported] Unsupported: Unsupported: Iceberg DATE promotion cannot preserve
ALTER TABLE events ALTER COLUMN occurred_on SET DATA TYPE TIMESTAMP(6);

-- query 35
SELECT id, occurred_on FROM events;

-- query 36
DROP TABLE events;
DROP SCHEMA ice_rest.schema_date_${uuid0};
