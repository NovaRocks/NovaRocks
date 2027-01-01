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
SELECT id, metric, note
FROM paimon.fixture.pk_default
ORDER BY id;

-- query 2
-- @skip_trino=The reference cluster has no Paimon catalog.
-- @order_sensitive=true
SELECT id, metric, note
FROM paimon.fixture.pk_dynamic
ORDER BY id;

-- query 3
-- @skip_trino=The reference cluster has no Paimon catalog.
-- @order_sensitive=true
SELECT id, seq, value
FROM paimon.fixture.pk_sequence
ORDER BY id;

-- query 4
-- @skip_trino=The reference cluster has no Paimon catalog.
SELECT COUNT(*) AS row_count
FROM paimon.fixture.pk_all_deleted;

-- query 5
-- @skip_trino=The reference cluster has no Paimon catalog.
-- @order_sensitive=true
SELECT id, value FROM paimon.fixture.unsupported_dv ORDER BY id;

-- query 6
-- @skip_trino=The reference cluster has no Paimon catalog.
SELECT id, metric FROM paimon.fixture.unsupported_aggregation;

-- query 7
-- @skip_trino=The reference cluster has no Paimon catalog.
-- @order_sensitive=true
SELECT id, value FROM paimon.fixture.pk_first ORDER BY id;

-- query 8
-- @skip_trino=The reference cluster has no Paimon catalog.
SELECT id, a, b FROM paimon.fixture.pk_partial;

-- query 9
-- @skip_trino=The reference cluster has no Paimon catalog.
SELECT id, seq FROM paimon.fixture.pk_history;

-- query 10
-- @skip_trino=The reference cluster has no Paimon catalog.
SELECT id, seq1, seq2, value FROM paimon.fixture.unsupported_multi_sequence;

-- query 11
-- @skip_trino=The reference cluster has no Paimon catalog.
SELECT count(*) AS n FROM paimon.fixture.unsupported_postpone;

-- query 12
-- @skip_trino=The reference cluster has no Paimon catalog.
-- @order_sensitive=true
SELECT region, account_id, sub_id, balance, note FROM paimon.fixture.pk_composite ORDER BY region, account_id, sub_id;

-- query 13
-- @skip_trino=The reference cluster has no Paimon catalog.
-- @order_sensitive=true
SELECT business_date, amount, id, value FROM paimon.fixture.pk_date_decimal ORDER BY id;
