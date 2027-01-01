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
SELECT region, seq, ds, tenant, sum(amount) AS total
FROM hive.${hive_schema}.projected_orders
WHERE region = 'cn' AND seq BETWEEN 2 AND 4 AND ds = DATE '2024-02-29'
  AND tenant IN ('a', 'b')
GROUP BY region, seq, ds, tenant;

-- query 2
SELECT count(*) AS rows_found FROM hive.${hive_schema}.projected_orders
WHERE tenant = 'b';

-- query 3
SELECT sum(amount) AS total FROM hive_named.${hive_schema}.projected_orders
WHERE tenant = 'a' AND ds BETWEEN DATE '2024-02-29' AND DATE '2024-03-01';
