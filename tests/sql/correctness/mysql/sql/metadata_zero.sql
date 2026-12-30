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
CREATE TABLE historical (d DATE NOT NULL, dt DATETIME(6) NOT NULL);

-- query 2
DESCRIBE mysql_zero.${mysql_db}.historical;

-- query 3
SELECT column_name, is_nullable FROM mysql.information_schema.columns
WHERE table_schema = '${mysql_db}' AND table_name = 'historical' ORDER BY ordinal_position;

-- query 4
-- @skip_trino=Connector/J reports the native declaration even when conversion can return NULL.
SELECT column_name, is_nullable FROM mysql_zero.information_schema.columns
WHERE table_schema = '${mysql_db}' AND table_name = 'historical' ORDER BY ordinal_position;
