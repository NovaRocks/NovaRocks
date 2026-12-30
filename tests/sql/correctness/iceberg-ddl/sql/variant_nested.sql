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
-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.events (
  id INTEGER, details ROW(v VARIANT), tags ARRAY(VARIANT), lookup MAP(VARCHAR,VARIANT)
) WITH (format_version = 3);
ALTER TABLE ${case_db}.events ADD COLUMN note ROW(v VARIANT);

-- query 2
-- @skip_result_check=true
INSERT INTO ${case_db}.events VALUES
  (1, ROW(CAST(DECIMAL '1.23' AS VARIANT)), ARRAY[CAST(JSON 'null' AS VARIANT), CAST(NULL AS VARIANT)],
   MAP(ARRAY['x'], ARRAY[CAST(7 AS VARIANT)]), ROW(CAST(JSON '{"x":1}' AS VARIANT))),
  (2, ROW(CAST(NULL AS VARIANT)), ARRAY[CAST(NULL AS VARIANT), CAST(2 AS VARIANT)],
   MAP(ARRAY['x'], ARRAY[CAST(NULL AS VARIANT)]), NULL),
  (3, NULL, NULL, NULL, NULL);

-- query 3
-- @skip_result_check=true
UPDATE ${case_db}.events SET id = id + 10 WHERE id IN (1, 2);

-- query 4
SELECT id, CAST(details.v AS DECIMAL(4,2)) AS price, variant_is_null(tags[1]) AS embedded,
       tags[2] IS NULL AS missing, CAST(lookup['x'] AS INTEGER) AS code,
       details IS NULL AS absent, CAST(note.v['x'] AS INTEGER) AS x
FROM ${case_db}.events ORDER BY id;

-- query 5
-- @skip_result_check=true
DROP TABLE ${case_db}.events;
