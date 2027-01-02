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
WITH SESSION optimize_metadata_queries = true
SELECT min(ds) AS first_day, max(ds) AS last_day
FROM hive.${hive_schema}.orders;

-- query 2
WITH SESSION optimize_metadata_queries = false
SELECT max(ds) AS last_day FROM hive.${hive_schema}.projected_orders
WHERE region = 'cn' AND seq = 3 AND tenant = 'a';

-- query 3
WITH SESSION optimize_metadata_queries = true
SELECT max(ds) AS last_day FROM hive.${hive_schema}.projected_orders
WHERE region = 'cn' AND seq = 3 AND tenant = 'a';

-- query 4
WITH SESSION optimize_metadata_queries = true
SELECT max(ds) AS last_day, count(*) AS rows_seen
FROM hive.${hive_schema}.projected_orders
WHERE region = 'cn' AND seq = 3 AND tenant = 'a';

-- query 5
WITH SESSION optimize_metadata_queries = true
SELECT DISTINCT ds FROM hive.${hive_schema}.orders ORDER BY ds;
