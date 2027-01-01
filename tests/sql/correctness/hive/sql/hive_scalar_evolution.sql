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
SELECT amount, units, label, event_at, added
FROM hive.${hive_schema}.scalar_orders ORDER BY units;

-- query 2
WITH SESSION hive.parquet_use_column_names = false
SELECT amount, units FROM hive.${hive_schema}.scalar_orders ORDER BY amount;

-- query 3
WITH SESSION hive.timestamp_precision = 'MICROSECONDS'
SELECT event_at FROM hive.${hive_schema}.scalar_orders WHERE amount = 25;

-- query 4
WITH SESSION hive_named.timestamp_precision = 'NANOSECONDS'
SELECT amount, event_at FROM hive_named.${hive_schema}.scalar_orders WHERE units = 2;
