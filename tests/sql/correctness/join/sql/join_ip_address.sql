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
-- 1. Both spellings of a mapped address meet in an equality join across table files.
-- 2. A network predicate works as a join condition over columns.

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.t_visits (id INTEGER, client VARCHAR) WITH (format_version = 3);

-- query 2
-- @skip_result_check=true
CREATE TABLE ${case_db}.t_hosts (host VARCHAR, address VARBINARY) WITH (format_version = 3);

-- query 3
-- @skip_result_check=true
INSERT INTO ${case_db}.t_visits VALUES (1, '192.0.2.1'), (2, '::ffff:c000:201'), (3, '2001:db8::1');

-- query 4
-- @skip_result_check=true
INSERT INTO ${case_db}.t_visits VALUES (4, '2001:0DB8:0::1'), (5, '198.51.100.9'), (6, NULL);

-- query 5
-- @skip_result_check=true
INSERT INTO ${case_db}.t_hosts VALUES ('web', X'C0000201'), ('none', NULL);

-- query 6
-- @skip_result_check=true
INSERT INTO ${case_db}.t_hosts VALUES
    ('mapped', X'00000000000000000000FFFFC0000201'), ('six', X'20010DB8000000000000000000000001');

-- query 7
SELECT v.id, CAST(v.client AS IPADDRESS) AS client, h.host
FROM ${case_db}.t_visits v JOIN ${case_db}.t_hosts h
  ON CAST(v.client AS IPADDRESS) = CAST(h.address AS IPADDRESS)
ORDER BY v.id, h.host;

-- query 8
SELECT v.id, h.host
FROM ${case_db}.t_visits v LEFT JOIN ${case_db}.t_hosts h
  ON CAST(v.client AS IPADDRESS) = CAST(h.address AS IPADDRESS) AND h.host <> 'mapped'
ORDER BY v.id;

-- query 9
SELECT n.network, count(v.id) AS visits, min(v.id) AS first_id
FROM (VALUES '192.0.2.0/24', '::ffff:c000:200/120', '2001:db8::/32', '0.0.0.0/0', '::/0', '10.0.0.0/8') AS n(network)
LEFT JOIN ${case_db}.t_visits v ON contains(n.network, CAST(v.client AS IPADDRESS))
GROUP BY n.network ORDER BY n.network;
