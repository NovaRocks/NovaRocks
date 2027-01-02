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
SELECT ds FROM hive.${hive_schema}."orders$partitions" ORDER BY ds;

-- query 2
SELECT "$partition" AS part, "$file_size" > 0 AS nonempty,
       "$file_modified_time" IS NOT NULL AS dated, "$path" IS NOT NULL AS located
FROM hive.${hive_schema}.orders WHERE ds = DATE '2026-01-01';

-- query 3
SELECT "projection.seq.range" AS seq_range, "projection.enabled" AS enabled
FROM hive.${hive_schema}."projected_orders$properties";

-- query 4
SELECT region, seq, ds, tenant
FROM hive.${hive_schema}."projected_orders$partitions"
WHERE region = 'us' AND seq = 3 AND ds = DATE '2024-02-29' AND tenant = 'b';
