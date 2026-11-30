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
CREATE TABLE ${case_db}.json_path_lambda_t (id BIGINT, input_text VARCHAR);

-- query 2
-- @skip_result_check=true
INSERT INTO ${case_db}.json_path_lambda_t VALUES
    ROW(1, '[{"open_id":"aaa","num":1},{"open_id":"bbb","num":2},null,{}]'),
    ROW(2, '[]'),
    ROW(3, NULL),
    ROW(4, '[{"open_id":null,"num":3}]');

-- query 3
WITH source_data AS (
    SELECT id, CAST(json_parse(input_text) AS ARRAY(JSON)) AS documents
    FROM ${case_db}.json_path_lambda_t
)
SELECT id,
       transform(documents, x -> JSON_VALUE(x, 'lax $.open_id')) AS open_ids,
       transform(documents, x -> JSON_VALUE(x, 'lax $.num' RETURNING BIGINT)) AS numbers
FROM source_data
ORDER BY id;

-- query 4
-- @skip_result_check=true
DROP TABLE ${case_db}.json_path_lambda_t;
