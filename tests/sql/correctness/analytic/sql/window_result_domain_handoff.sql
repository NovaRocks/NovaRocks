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

-- Value-domain facts follow selected windows, identity CASTs and collection transforms.
-- query 1
CREATE TABLE ${case_db}.window_result_domains (id INT);

-- query 2
INSERT INTO ${case_db}.window_result_domains VALUES ROW(1),ROW(2);

-- query 3
-- @order_sensitive=true
-- Pass nominal VARIANT through the window and cast the selected output.
SELECT id,
       CAST(first_variant AS BIGINT) AS first_variant,
       CAST(next_variant AS BIGINT) AS next_variant
FROM (
  SELECT id,
         first_value(CAST(id AS VARIANT)) OVER (ORDER BY id) AS first_variant,
         lead(CAST(id AS VARIANT), 1, CAST(NULL AS VARIANT)) OVER (ORDER BY id) AS next_variant
  FROM ${case_db}.window_result_domains
) window_values ORDER BY id;

-- query 4
-- @order_sensitive=true
SELECT id,
       lead(json_parse('{"a": 2}'), 1, json_parse('{}')) OVER (ORDER BY id) AS next_json
FROM ${case_db}.window_result_domains ORDER BY id;

-- query 5
-- @order_sensitive=true
SELECT id
FROM ${case_db}.window_result_domains ORDER BY id;
