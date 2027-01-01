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
-- @order_sensitive=true
SELECT id, amount FROM paimon.fixture.orders
WHERE dt = DATE '2026-12-30' AND amount = 10
ORDER BY id LIMIT 2;

-- query 2
-- @skip_trino=The reference cluster has no Paimon catalog.
-- @order_sensitive=true
SELECT id FROM paimon.fixture.orders ORDER BY id DESC LIMIT 2;

-- query 3
-- @skip_trino=The reference cluster has no Paimon catalog.
-- @order_sensitive=true
SELECT id, metric
FROM paimon.fixture.pk_dynamic
WHERE (id = 101 OR id = 105) AND metric >= 1050
ORDER BY id
LIMIT 2;

-- query 4
-- @skip_trino=The reference cluster has no Paimon catalog.
SELECT id FROM paimon.fixture.orders_change WHERE amount = 10;

-- query 5
-- @skip_trino=The reference cluster has no Paimon catalog.
-- @order_sensitive=true
SELECT amount FROM paimon.fixture.orders_change ORDER BY amount;

-- query 6
-- @skip_trino=The reference cluster has no Paimon catalog.
SELECT count(*) AS n, sum(amount) AS total FROM paimon.fixture.orders_change;

-- query 7
-- @skip_trino=The reference cluster has no Paimon catalog.
SELECT count(*) AS n FROM paimon.fixture.pk_sequence WHERE id = 5 AND value = 'late-lower';

-- query 8
-- @skip_trino=The reference cluster has no Paimon catalog.
SELECT value FROM paimon.fixture.pk_sequence WHERE id = 5;
