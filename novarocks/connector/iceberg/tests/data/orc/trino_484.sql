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

-- Trino 484, TESTING_FILE_METASTORE, fs.local.enabled=true, iceberg.compression-codec=NONE.
-- Keep the ORC file from each $files response as trino_events.orc and trino_nano.orc.
-- File names and writer metadata may differ when regenerated.
SELECT version();
CREATE SCHEMA ice.samples;
CREATE TABLE ice.samples.events (id BIGINT, ts TIMESTAMP(6), instant TIMESTAMP(6) WITH TIME ZONE, tm TIME(6), bytes VARBINARY, u UUID, d DATE) WITH (format='ORC',format_version=2);
INSERT INTO ice.samples.events VALUES
(11,TIMESTAMP '1969-12-31 23:59:59.000001',TIMESTAMP '1969-12-31 23:59:59.000001 UTC',TIME '00:00:01.500000',X'00112233445566778899AABBCCDDEEFF',UUID '00112233-4455-6677-8899-aabbccddeeff',DATE '2000-02-29'),
(12,TIMESTAMP '1970-01-01 00:00:00.000001',TIMESTAMP '1970-01-01 00:00:00.000001 UTC',TIME '23:59:59.999999',X'',NULL,DATE '1969-12-31'),
(13,TIMESTAMP '1969-12-31 23:59:58.000001',TIMESTAMP '1969-12-31 23:59:58.000001 UTC',NULL,NULL,NULL,DATE '2024-02-29'),
(14,NULL,NULL,NULL,NULL,NULL,NULL);
SELECT id,ts,instant,tm,to_hex(bytes),u,d FROM ice.samples.events ORDER BY id;
SELECT file_path,record_count FROM ice.samples."events$files";
CREATE TABLE ice.samples.nano (id BIGINT, ns TIMESTAMP(9), instant_ns TIMESTAMP(9) WITH TIME ZONE) WITH (format='ORC',format_version=3);
INSERT INTO ice.samples.nano VALUES (1, TIMESTAMP '1969-12-31 23:59:57.000000001',TIMESTAMP '1969-12-31 23:59:57.000000001 UTC'),(2, TIMESTAMP '2020-03-08 01:59:59.999999999', TIMESTAMP '2020-03-08 06:59:59.999999999 UTC'), (3, TIMESTAMP '2020-03-08 03:00:00.000000001', TIMESTAMP '2020-03-08 07:00:00.000000001 UTC'), (4,NULL,NULL);
SELECT * FROM ice.samples.nano ORDER BY id;
SELECT file_path,record_count FROM ice.samples."nano$files";

-- Save both bucket files by the partition reported by the files table.
-- The full scan reads +1 microsecond twice. The last predicate returns only id 12.
SELECT id,ts FROM ice.samples.events WHERE ts = TIMESTAMP '1970-01-01 00:00:00.000001' ORDER BY id;
SET TIME ZONE 'America/New_York';
SELECT id,ns,instant_ns AT TIME ZONE 'America/New_York' FROM ice.samples.nano ORDER BY id;
CREATE TABLE ice.samples.buckets(id BIGINT, ts TIMESTAMP(6)) WITH (format='ORC', partitioning=ARRAY['bucket(ts, 16)']);
INSERT INTO ice.samples.buckets VALUES (11, TIMESTAMP '1969-12-31 23:59:59.000001'),(12,TIMESTAMP '1970-01-01 00:00:00.000001');
SELECT id,ts FROM ice.samples.buckets ORDER BY id;
SELECT partition,record_count FROM ice.samples."buckets$files" ORDER BY 1;
SELECT id,ts FROM ice.samples.buckets WHERE ts=TIMESTAMP '1970-01-01 00:00:00.000001' ORDER BY id;
SELECT partition.ts_bucket,file_path,record_count FROM ice.samples."buckets$files" ORDER BY 1;
SELECT id,"$path" FROM ice.samples.buckets ORDER BY 1;
