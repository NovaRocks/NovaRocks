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
-- Test Objective:
-- 1. Text and binary spellings of one address have one value and one canonical text.
-- 2. A network prefix counts from the family in which the network is written.
-- 3. The network overload leaves the array overload of contains unchanged.

-- query 1
SELECT IPADDRESS '192.0.2.1' = IPADDRESS '::ffff:c000:201' AS mapped,
       contains('192.0.2.0/24', IPADDRESS '192.0.2.255') AS inside,
       contains('192.0.2.0/24', IPADDRESS '192.0.3.0') AS outside,
       CAST(IPADDRESS '2001:0db8:0:0:0:0:0:1' AS VARCHAR) AS canonical,
       contains(ARRAY[1, 2], 2) AS in_array;

-- query 2
SELECT text, CAST(text AS IPADDRESS) AS address,
       to_hex(CAST(CAST(text AS IPADDRESS) AS VARBINARY)) AS bytes
FROM (VALUES ('1.2.3.4'), ('::ffff:1.2.3.4'), ('::1.2.3.4'), ('::'), ('::1'),
             ('2001:DB8::1:0:0:1'), ('1:0:0:2:0:0:0:3'), ('[::1]'), (NULL)) AS t(text)
ORDER BY text NULLS LAST;

-- query 3
SELECT CAST(X'C0000201' AS IPADDRESS) AS four, CAST(X'20010DB8000000000000000000000001' AS IPADDRESS) AS sixteen,
       TRY_CAST(X'010203' AS IPADDRESS) AS three, TRY_CAST('localhost' AS IPADDRESS) AS host,
       TRY(CAST('1.2.3.256' AS IPADDRESS)) AS overflow, typeof(IPADDRESS '::1') AS type_name;

-- query 4
SELECT ARRAY[IPADDRESS '10.0.0.1', NULL] AS addresses,
       MAP(ARRAY[IPADDRESS '::1'], ARRAY[1]) AS by_address,
       CAST(ROW(IPADDRESS '::ffff:a00:1', 1) AS ROW(address IPADDRESS, port INTEGER)) AS endpoint,
       CAST(ARRAY['10.0.0.1', '::1'] AS ARRAY(IPADDRESS)) AS converted;

-- query 5
SELECT address FROM (VALUES IPADDRESS '8000::', IPADDRESS '7fff::', IPADDRESS '9.0.0.0',
                            IPADDRESS '10.0.0.0', IPADDRESS '::1', NULL) AS t(address)
ORDER BY address;

-- query 6
SELECT network, contains(network, IPADDRESS '192.0.2.7') AS v4, contains(network, IPADDRESS '2001:db8::7') AS v6
FROM (VALUES ('0.0.0.0/0'), ('::/0'), ('192.0.2.0/24'), ('::ffff:c000:200/120'), ('192.0.2.7/32'),
             ('192.0.2.6/32'), ('2001:db8::/32'), ('2001:db8::7/128'), ('2001:db8::6/127'), (NULL)) AS t(network)
ORDER BY network NULLS LAST;

-- query 7
SELECT contains('192.0.2.0/24', CAST(NULL AS IPADDRESS)) AS no_address,
       TRY(contains('192.0.2.1/24', IPADDRESS '192.0.2.1')) AS host_bits,
       if(false, contains('bad', IPADDRESS '::1'), true) AS untaken,
       contains(ARRAY[IPADDRESS '::1'], IPADDRESS '::1') AS address_array,
       contains(NULL, NULL) AS untyped, contains(ARRAY['a'], NULL) AS untyped_item;

-- query 8
SELECT IPADDRESS '10.0.0.1' BETWEEN IPADDRESS '10.0.0.0' AND IPADDRESS '10.0.0.255' AS ranged,
       IPADDRESS '10.0.0.1' IN (IPADDRESS '::ffff:a00:1', NULL) AS listed,
       IPADDRESS '10.0.0.1' IS DISTINCT FROM NULL AS distinct_null,
       greatest(IPADDRESS '9.0.0.0', IPADDRESS '10.0.0.0') AS greater,
       format('%s', IPADDRESS '::1') AS formatted;

-- query 9
-- @expect_trino_error=INVALID_CAST_ARGUMENT,USER_ERROR
SELECT CAST(X'010203' AS IPADDRESS);

-- query 10
-- @expect_trino_error=INVALID_LITERAL,USER_ERROR
SELECT IPADDRESS '1.2.3.256';

-- query 11
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT contains('192.0.2.1/24', IPADDRESS '192.0.2.1');

-- query 12
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT contains('192.0.2.0', IPADDRESS '192.0.2.1');

-- query 13
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT contains('host/24', IPADDRESS '192.0.2.1');

-- query 14
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT contains('192.0.2.0/-1', IPADDRESS '192.0.2.1');

-- query 15
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT contains('::/129', IPADDRESS '::1');

-- query 16
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT IPADDRESS '::1' = '::1';

-- query 17
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT CAST(IPADDRESS '::1' AS VARCHAR(39));

-- query 18
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT contains('192.0.2.0/24', '192.0.2.1');

-- query 19
SELECT x,
       x IN (IPADDRESS '10.0.0.1', NULL) AS listed,
       CASE x WHEN IPADDRESS '10.0.0.1' THEN 'first' WHEN NULL THEN 'null' ELSE 'other' END AS matched
FROM (VALUES IPADDRESS '10.0.0.1', IPADDRESS '10.0.0.2', NULL) t(x)
ORDER BY 1;

-- query 20
SELECT x IN (UUID '12151fd2-7586-11e9-8f9e-2a86e4085a59', NULL) AS listed
FROM (VALUES UUID '12151fd2-7586-11e9-8f9e-2a86e4085a59', UUID '12151fd2-7586-11e9-8f9e-2a86e4085a58') t(x)
ORDER BY 1;
