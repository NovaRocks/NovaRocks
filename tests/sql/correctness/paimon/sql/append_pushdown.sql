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

-- query 1
-- @skip_trino=The reference cluster has no Paimon catalog.
SELECT order_id FROM paimon.fixture.orders_limit WHERE dt = DATE '2026-12-30' AND mod(amount,30) = 10 LIMIT 2;

-- query 2
-- @skip_trino=The reference cluster has no Paimon catalog.
WITH SESSION allow_pushdown_into_connectors = false SELECT order_id FROM paimon.fixture.orders_limit WHERE dt = DATE '2026-12-30' AND mod(amount,30) = 10 LIMIT 2;

-- query 3
-- @skip_trino=The reference cluster has no Paimon catalog.
-- @order_sensitive=true
SELECT order_id, order_id AS repeated FROM paimon.fixture.orders_wide WHERE dt = DATE '2026-12-30' ORDER BY order_id;

-- query 4
-- @skip_trino=The reference cluster has no Paimon catalog.
-- @order_sensitive=true
SELECT order_id FROM paimon.fixture.orders_limit WHERE amount IS NULL OR (amount >= 10 AND amount < 50) ORDER BY order_id;

-- query 5
-- @skip_trino=The reference cluster has no Paimon catalog.
SELECT count(*) AS n FROM paimon.fixture.orders_limit WHERE amount IS NOT NULL;

-- query 6
-- @skip_trino=The reference cluster has no Paimon catalog.
-- @order_sensitive=true
SELECT order_id, length(payload) AS width FROM paimon.fixture.orders_wide WHERE dt >= DATE '2026-12-31' ORDER BY order_id;

-- query 7
-- @skip_trino=The reference cluster has no Paimon catalog.
SELECT count(*) AS n FROM paimon.fixture.orders_limit WHERE amount = NULL;
