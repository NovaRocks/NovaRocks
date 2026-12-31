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
SELECT o.user_id, o.amount, coalesce(r.amount, 0) AS refund, o.amount - coalesce(r.amount, 0) AS net
FROM hive.${hive_schema}.orders o
LEFT JOIN iceberg.${hive_schema}.refunds r ON o.user_id = r.user_id
WHERE o.ds = DATE '2026-01-01'
ORDER BY o.user_id;

-- query 2
SELECT sum(o.amount - coalesce(r.amount, 0)) AS net
FROM hive.${hive_schema}.orders o
LEFT JOIN iceberg.${hive_schema}.refunds r ON o.user_id = r.user_id
WHERE o.ds = DATE '2026-01-01';

-- query 3
SELECT o.user_id, o.amount, coalesce(r.amount, 0) AS refund, o.amount - coalesce(r.amount, 0) AS net
FROM hive_named.${hive_schema}.orders o
LEFT JOIN iceberg_named.${hive_schema}.refunds r ON o.user_id = r.user_id
WHERE o.ds = DATE '2026-01-01'
ORDER BY o.user_id;

-- query 4
SELECT sum(o.amount - coalesce(r.amount, 0)) AS net
FROM hive_named.${hive_schema}.orders o
LEFT JOIN iceberg_named.${hive_schema}.refunds r ON o.user_id = r.user_id
WHERE o.ds = DATE '2026-01-01';
