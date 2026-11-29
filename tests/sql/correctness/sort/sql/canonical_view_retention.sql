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
-- @sequential=true
-- @order_sensitive=true

-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.canonical_view_retention (
    ordinal BIGINT NOT NULL, payload VARCHAR NOT NULL
) WITH (format_version = 3);

-- query 2
-- @skip_result_check=true
INSERT INTO ${case_db}.canonical_view_retention
SELECT i, rpad(CAST(i AS VARCHAR) || '-', IF(mod(i, 63) = 0, 1024, 524288), 'x')
FROM TABLE(sequence(1, 256)) AS source(i);

-- query 3
SELECT ordinal, substr(payload, 1, 24) AS retained
FROM ${case_db}.canonical_view_retention ORDER BY ordinal DESC OFFSET 1 LIMIT 3;

-- query 4
-- @explain_contains=WINDOW
SELECT ordinal, retained,
       row_number() OVER (ORDER BY ordinal DESC) AS position
FROM (
    SELECT ordinal, substr(payload, 1, 24) AS retained
    FROM ${case_db}.canonical_view_retention WHERE mod(ordinal, 97) = 0
) sparse
ORDER BY ordinal DESC;

-- query 5
SELECT ordinal, payload AS retained
FROM ${case_db}.canonical_view_retention
WHERE mod(ordinal, 63) = 0 ORDER BY ordinal;

-- query 6
SELECT ordinal, substr(payload, 1, 24) AS retained
FROM ${case_db}.canonical_view_retention WHERE mod(ordinal, 255) = 0;
