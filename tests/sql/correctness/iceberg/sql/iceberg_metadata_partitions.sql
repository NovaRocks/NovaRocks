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
-- Verify per-partition counts and typed data statistics.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.iceberg_meta_db_${uuid0};

-- query 2
-- @skip_result_check=true
CREATE TABLE ice_rest.iceberg_meta_db_${uuid0}.metapart_${uuid0} (id INT, region VARCHAR) WITH (partitioning = ARRAY['region'], format_version = 3);

-- query 3
-- @skip_result_check=true
INSERT INTO ice_rest.iceberg_meta_db_${uuid0}.metapart_${uuid0} VALUES
  ROW(1, 'us'), ROW(2, 'us'), ROW(3, 'eu');

-- query 4
-- 2 partitions: 'us' and 'eu'.
SELECT count(*) AS n_partitions
  FROM ice_rest.iceberg_meta_db_${uuid0}."metapart_${uuid0}$partitions";

-- query 5
-- Total rows across all partitions = 3.
SELECT sum(record_count) AS total_records
  FROM ice_rest.iceberg_meta_db_${uuid0}."metapart_${uuid0}$partitions";

-- query 6
SELECT p."partition".region AS region, p.data.id.min AS min_id, p.data.id.max AS max_id
  FROM ice_rest.iceberg_meta_db_${uuid0}."metapart_${uuid0}$partitions" p
 ORDER BY region;

-- query 7
SELECT * FROM ice_rest.iceberg_meta_db_${uuid0}."metapart_${uuid0}$partitions" LIMIT 0;

-- query 8
-- @skip_result_check=true
DROP TABLE ice_rest.iceberg_meta_db_${uuid0}.metapart_${uuid0};

-- query 9
-- @skip_result_check=true
CREATE TABLE ice_rest.iceberg_meta_db_${uuid0}.events (id INTEGER, wall TIMESTAMP(6), instant TIMESTAMP(6) WITH TIME ZONE)
WITH (format_version=3, partitioning=ARRAY['day(instant)']);

-- query 10
-- @skip_result_check=true
INSERT INTO ice_rest.iceberg_meta_db_${uuid0}.events VALUES
 (1,TIMESTAMP '2024-02-29 23:59:59.999999',TIMESTAMP '2024-02-29 15:59:59.999999 UTC'),
 (2,TIMESTAMP '2024-03-01 00:00:00', TIMESTAMP '2024-02-29 16:00:00 UTC');

-- query 11
-- @skip_result_check=true
SET TIME ZONE 'UTC';

-- query 12
-- @result_contains=FILES_OK
SELECT IF(sum(record_count)=2 AND count_if(file_path NOT LIKE '%instant_day=2024-02-29%')=0,
          'FILES_OK','wrong UTC day') FROM ice_rest.iceberg_meta_db_${uuid0}."events$files";

-- query 13
-- @result_contains=COUNT_OK
SELECT IF(count(*)=1 AND sum(record_count)=2,'COUNT_OK','wrong row count') FROM ice_rest.iceberg_meta_db_${uuid0}."events$partitions";

-- query 14
-- @skip_result_check=true
SELECT * FROM ice_rest.iceberg_meta_db_${uuid0}."events$partitions";

-- query 15
-- @result_contains=BOUNDS_OK
SELECT IF(p."partition".instant_day=DATE '2024-02-29' AND p.data.id.min=1 AND p.data.id.max=2
 AND p.data.wall.max=TIMESTAMP '2024-03-01 00:00:00'
 AND p.data.instant.min=TIMESTAMP '2024-02-29 15:59:59.999999 UTC'
 AND p.data.instant.max=TIMESTAMP '2024-02-29 16:00:00 UTC',
 'BOUNDS_OK','wrong bounds') FROM ice_rest.iceberg_meta_db_${uuid0}."events$partitions" p;

-- query 16
-- @result_contains=MONTH_OK
SELECT IF(count_if(instant>=TIMESTAMP '2024-02-01 00:00:00 Asia/Shanghai'
 AND instant<TIMESTAMP '2024-03-01 00:00:00 Asia/Shanghai' AND id=1)=1
 AND count_if(instant>=TIMESTAMP '2024-02-01 00:00:00 Asia/Shanghai'
 AND instant<TIMESTAMP '2024-03-01 00:00:00 Asia/Shanghai')=1
 AND count_if(instant>=TIMESTAMP '2024-02-01 00:00:00 UTC'
 AND instant<TIMESTAMP '2024-03-01 00:00:00 UTC')=2,'MONTH_OK','wrong month')
FROM ice_rest.iceberg_meta_db_${uuid0}.events;

-- query 17
-- @skip_result_check=true
SET TIME ZONE 'Asia/Shanghai';

-- query 18
-- @result_contains=FILES_OK
SELECT IF(sum(record_count)=2 AND count_if(file_path NOT LIKE '%instant_day=2024-02-29%')=0,
          'FILES_OK','wrong UTC day') FROM ice_rest.iceberg_meta_db_${uuid0}."events$files";

-- query 19
-- @result_contains=COUNT_OK
SELECT IF(count(*)=1 AND sum(record_count)=2,'COUNT_OK','wrong row count') FROM ice_rest.iceberg_meta_db_${uuid0}."events$partitions";

-- query 20
-- @skip_result_check=true
SELECT * FROM ice_rest.iceberg_meta_db_${uuid0}."events$partitions";

-- query 21
-- @result_contains=BOUNDS_OK
SELECT IF(p."partition".instant_day=DATE '2024-02-29' AND p.data.id.min=1 AND p.data.id.max=2
 AND p.data.wall.max=TIMESTAMP '2024-03-01 00:00:00'
 AND p.data.instant.min=TIMESTAMP '2024-02-29 15:59:59.999999 UTC'
 AND p.data.instant.max=TIMESTAMP '2024-02-29 16:00:00 UTC',
 'BOUNDS_OK','wrong bounds') FROM ice_rest.iceberg_meta_db_${uuid0}."events$partitions" p;

-- query 22
-- @result_contains=MONTH_OK
SELECT IF(count_if(instant>=TIMESTAMP '2024-02-01 00:00:00 Asia/Shanghai'
 AND instant<TIMESTAMP '2024-03-01 00:00:00 Asia/Shanghai' AND id=1)=1
 AND count_if(instant>=TIMESTAMP '2024-02-01 00:00:00 Asia/Shanghai'
 AND instant<TIMESTAMP '2024-03-01 00:00:00 Asia/Shanghai')=1
 AND count_if(instant>=TIMESTAMP '2024-02-01 00:00:00 UTC'
 AND instant<TIMESTAMP '2024-03-01 00:00:00 UTC')=2,'MONTH_OK','wrong month')
FROM ice_rest.iceberg_meta_db_${uuid0}.events;

-- query 23
-- @skip_result_check=true
SET TIME ZONE LOCAL;

-- query 24
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest.iceberg_meta_db_${uuid0}.events;
DROP SCHEMA IF EXISTS ice_rest.iceberg_meta_db_${uuid0};
