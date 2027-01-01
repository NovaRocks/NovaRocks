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
SELECT amount, note FROM hive.${hive_schema}.flat_orders ORDER BY amount, note;

-- query 2
SELECT ds, user_id, amount FROM hive.${hive_schema}.orders ORDER BY ds, user_id;

-- query 3
SELECT ds, sum(amount) AS total FROM hive.${hive_schema}.orders
WHERE ds = DATE '2026-01-01' GROUP BY ds;

-- query 4
SELECT sum(amount) AS total FROM hive.${hive_schema}.orders
WHERE ds = DATE '2025-12-31';

-- query 5
SELECT sum(amount) AS total FROM hive.${hive_schema}.orders
WHERE ds BETWEEN DATE '2025-12-31' AND DATE '2026-01-01';

-- query 6
SELECT amount, note FROM hive_named.${hive_schema}.flat_orders ORDER BY amount, note;

-- query 7
SELECT ds, user_id, amount FROM hive_named.${hive_schema}.orders ORDER BY ds, user_id;

-- query 8
SELECT ds, sum(amount) AS total FROM hive_named.${hive_schema}.orders
WHERE ds = DATE '2026-01-01' GROUP BY ds;

-- query 9
SELECT sum(amount) AS total FROM hive_named.${hive_schema}.orders
WHERE ds = DATE '2025-12-31';

-- query 10
SELECT sum(amount) AS total FROM hive_named.${hive_schema}.orders
WHERE ds BETWEEN DATE '2025-12-31' AND DATE '2026-01-01';
