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
-- 1. Equivalent address spellings from different table files form one group.
-- 2. Extrema, distinct counts and sketches use the address value and its byte order.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.t_log (client VARCHAR, bytes INTEGER) WITH (format_version = 3);

-- query 2
-- @skip_result_check=true
INSERT INTO ${case_db}.t_log VALUES ('192.0.2.1', 10), ('9.0.0.0', 1), ('2001:db8::1', 100);

-- query 3
-- @skip_result_check=true
INSERT INTO ${case_db}.t_log VALUES ('::ffff:c000:201', 20), ('10.0.0.0', 2), (NULL, 5);

-- query 4
-- @skip_result_check=true
INSERT INTO ${case_db}.t_log VALUES ('::FFFF:192.0.2.1', 30), ('2001:db8:0::1', 200), (NULL, 6);

-- query 5
SELECT CAST(client AS IPADDRESS) AS address, count(*) AS n, sum(bytes) AS bytes
FROM ${case_db}.t_log GROUP BY 1 ORDER BY 1;

-- query 6
SELECT min(address) AS low, max(address) AS high, count(DISTINCT address) AS n, approx_distinct(address) AS about
FROM (SELECT CAST(client AS IPADDRESS) AS address FROM ${case_db}.t_log);

-- query 7
SELECT array_agg(DISTINCT address ORDER BY address) AS addresses, histogram(address) AS counts,
       max_by(address, bytes) AS busiest, checksum(address) AS sum
FROM (SELECT CAST(client AS IPADDRESS) AS address, bytes FROM ${case_db}.t_log WHERE client LIKE '%.%');

-- query 8
SELECT DISTINCT CAST(client AS IPADDRESS) AS address FROM ${case_db}.t_log ORDER BY address DESC NULLS LAST;

-- query 9
SELECT address, row_number() OVER (ORDER BY address, bytes) AS position,
       sum(bytes) OVER (PARTITION BY address) AS total,
       max(address) OVER (ORDER BY bytes ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS recent
FROM (SELECT CAST(client AS IPADDRESS) AS address, bytes FROM ${case_db}.t_log) ORDER BY 2;
