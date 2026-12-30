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
-- @mysql_native={"op":"prepare","db":"case","role":"setup"}
SET SESSION time_zone = '+00:00';
CREATE TABLE source_types (
    id INT PRIMARY KEY,
    bytes_value VARBINARY(2),
    payload JSON,
    wall_clock DATETIME(6),
    instant TIMESTAMP(6) NULL
);
INSERT INTO source_types VALUES
    (1, 0x00FF, 'null', '2024-02-29 23:59:59.123456', '2024-02-29 23:59:59.123456'),
    (2, NULL, NULL, NULL, NULL);

-- query 2
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["id","raw_hex","bytes_len","no_bytes","kind","no_payload","wall_clock","no_clock","instant","no_instant"],"rows":[["1","00FF","2","0","NULL","0","2024-02-29 23:59:59.123456","0","2024-03-01 07:59:59.123456","0"],["2","NULL","NULL","1","NULL","1","NULL","1","NULL","1"]]}
SET SESSION time_zone = '+08:00';
SELECT id, HEX(bytes_value) AS raw_hex, OCTET_LENGTH(bytes_value) AS bytes_len,
       bytes_value IS NULL AS no_bytes, JSON_TYPE(payload) AS kind, payload IS NULL AS no_payload,
       wall_clock, wall_clock IS NULL AS no_clock, instant, instant IS NULL AS no_instant
FROM source_types ORDER BY id;

-- query 3
-- @mysql_native={"op":"read","db":"case","role":"observer","columns":["id","payload"],"rows":[]}
SELECT id, payload FROM source_types WHERE id = 3;

-- query 4
SET TIME ZONE 'UTC';

-- query 5
-- @only_trino=true
SELECT current_timezone() AS zone_name;

-- query 6
SELECT id, bytes_value, payload, payload IS NULL AS no_payload, wall_clock, instant
FROM mysql.${mysql_db}.source_types ORDER BY id;

-- query 7
SET TIME ZONE '+08:00';

-- query 8
SELECT wall_clock, instant AT TIME ZONE '+08:00' AS east
FROM mysql.${mysql_db}.source_types WHERE id = 1;
