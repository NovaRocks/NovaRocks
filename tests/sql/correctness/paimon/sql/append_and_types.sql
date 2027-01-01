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
SELECT id, value
FROM (
    SELECT id, value FROM paimon.fixture.append_none
    UNION ALL
    SELECT id, value FROM paimon.fixture.append_snappy
    UNION ALL
    SELECT id, value FROM paimon.fixture.append_zstd
    UNION ALL
    SELECT id, value FROM paimon.fixture.append_lz4
) codecs
ORDER BY id;

-- query 2
-- @skip_trino=The reference cluster has no Paimon catalog.
-- @order_sensitive=true
SELECT part, id, value
FROM paimon.fixture.append_partitioned
ORDER BY part, id;

-- query 3
-- @skip_trino=The reference cluster has no Paimon catalog.
-- @order_sensitive=true
SELECT id, name FROM paimon.fixture.append_rename ORDER BY id;

-- query 4
-- @skip_trino=The reference cluster has no Paimon catalog.
SELECT COUNT(*) AS row_count FROM paimon.fixture.empty_append;

-- query 5
-- @skip_trino=The reference cluster has no Paimon catalog.
SELECT COUNT(*) AS rows_seen, COUNT(amount) AS non_null FROM paimon.fixture.orders WHERE dt = DATE '2026-12-30';

-- query 6
-- @skip_trino=The reference cluster has no Paimon catalog.
-- @order_sensitive=true
SELECT id, CAST(c_decimal AS VARCHAR) AS c_decimal, to_hex(c_binary) AS c_binary_hex,
       CAST(c_date AS VARCHAR) AS c_date, CAST(c_timestamp AS VARCHAR) AS c_timestamp
FROM paimon.fixture.type_matrix
ORDER BY id;

-- query 7
-- @skip_trino=The reference cluster has no Paimon catalog.
SELECT id, value FROM paimon.fixture.unsupported_orc;

-- query 8
-- @skip_trino=The reference cluster has no Paimon catalog.
SELECT id, value FROM paimon.fixture.unsupported_avro_data;

-- query 9
-- @skip_trino=The reference cluster has no Paimon catalog.
SELECT count(*) AS n, sum(id) AS total, count(DISTINCT id) AS unique_ids FROM paimon.fixture.mixed_append;

-- query 10
-- @skip_trino=The reference cluster has no Paimon catalog.
-- @order_sensitive=true
SELECT id, CAST(t AS VARCHAR) AS t FROM paimon.fixture.negative_time ORDER BY id;
