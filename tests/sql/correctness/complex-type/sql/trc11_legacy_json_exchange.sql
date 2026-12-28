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
CREATE TABLE ${case_db}.path_inputs (id BIGINT, doc VARCHAR, p VARCHAR) WITH (format_version = 3, partitioning = ARRAY['id']);

-- query 2
-- @skip_result_check=true
INSERT INTO ${case_db}.path_inputs VALUES
    (1, '[1e+0099]', '$[0]'), (2, '[-0]', '$[0]');

-- query 3
-- @skip_result_check=true
INSERT INTO ${case_db}.path_inputs VALUES
    (3, '[{"a":["x"]}]', '$[0].a[0]'), (4, NULL, 'bad'),
    (5, '[true]', '$[0]'), (6, '[null]', '$[0]');

-- query 4
-- @explain_contains=EXCHANGE
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT id, json_extract_scalar(doc, p) AS original,
       json_extract_scalar(json_parse(doc), CAST(p AS JsonPath)) AS parsed,
       json_size(doc, p) AS n, json_format(json_array_get(doc, -1)) AS last_item
FROM ${case_db}.path_inputs ORDER BY id;

-- query 5
-- @explain_contains=EXCHANGE
-- @statement_stats=processedRows>0,internalNetworkInputBytes>0
WITH grouped AS (
    SELECT array_agg(p ORDER BY id) AS paths,
           array_agg(json_array_get(doc, 0) ORDER BY id) AS items
    FROM ${case_db}.path_inputs WHERE id < 4
)
SELECT json_extract_scalar('[7]', CAST(paths[1] AS JsonPath)) AS extracted,
       json_format(items[1]) AS exponent, json_format(items[2]) AS negative_zero,
       json_extract_scalar(items[3], '$.a[0]') AS nested
FROM grouped;

-- query 6
-- @explain_contains=EXCHANGE
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
WITH grouped AS (
    SELECT array_agg(json_extract(doc, p) ORDER BY id) AS items,
           array_agg(json_extract(json_parse(doc), CAST(p AS JsonPath)) ORDER BY id) AS parsed
    FROM ${case_db}.path_inputs
)
SELECT json_format(items[1]) AS exponent, json_format(parsed[2]) AS zero_value,
       json_extract_scalar(items[3], '$') AS nested, items[4] IS NULL AS skipped,
       json_format(json_extract(parsed[5], '$')) AS flag,
       parsed[6] IS NULL AS absent, json_format(items[6]) AS json_null
FROM grouped;

-- query 7
-- @skip_result_check=true
DROP TABLE ${case_db}.path_inputs;
