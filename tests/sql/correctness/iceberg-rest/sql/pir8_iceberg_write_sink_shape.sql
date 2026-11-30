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
-- @tags=pir8,iceberg_rest,write_sink
-- PIR-8 M3 guard: SQL EXPLAIN does not expose the root Iceberg write sink yet,
-- so this case locks the executable INSERT SELECT path through a partitioned
-- Iceberg REST table. Rust IR tests assert the root ICEBERG_TABLE_SINK payload.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.pir8_sink_db_${uuid0};

-- query 2
-- @skip_result_check=true
CREATE TABLE ice_rest.pir8_sink_db_${uuid0}.t_sink_${uuid0} (
  id INT,
  region VARCHAR,
  amount INT
) WITH (partitioning = ARRAY['region'], format_version = 3);

-- query 3
-- @skip_result_check=true
INSERT INTO ice_rest.pir8_sink_db_${uuid0}.t_sink_${uuid0}
VALUES
  ROW(1, 'east', 10),
  ROW(2, 'west', 20);

-- query 4
-- @skip_result_check=true
INSERT INTO ice_rest.pir8_sink_db_${uuid0}.t_sink_${uuid0}
SELECT id + 10, region, amount
FROM ice_rest.pir8_sink_db_${uuid0}.t_sink_${uuid0}
WHERE id <= 2;

-- query 5
SELECT id, region, amount
FROM ice_rest.pir8_sink_db_${uuid0}.t_sink_${uuid0}
ORDER BY id;

-- query 6
-- @skip_result_check=true
DROP TABLE ice_rest.pir8_sink_db_${uuid0}.t_sink_${uuid0};

-- query 7
-- @skip_result_check=true
DROP SCHEMA ice_rest.pir8_sink_db_${uuid0};
