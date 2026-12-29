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
-- @non_trino=Trino expands each CTE reference and calls uuid twice.
-- The 128 UUID values are shared by both consumers.
WITH shared AS (
    SELECT CAST(uuid() AS VARCHAR) AS u FROM TABLE(sequence(1, 128))
)
SELECT count(DISTINCT u) AS distinct_uuid_count
FROM (
    SELECT u FROM shared
    UNION ALL
    SELECT u FROM shared
) AS copies;

-- query 2
-- Both consumers read the rows of one sample.
-- @non_trino=Trino expands each CTE reference and samples twice.
WITH sampled AS (
    SELECT sequential_number AS id FROM TABLE(sequence(1, 200)) TABLESAMPLE BERNOULLI (50)
)
SELECT count(*) AS unpaired
FROM (
    SELECT id FROM (SELECT id FROM sampled UNION ALL SELECT id FROM sampled) AS copies
    GROUP BY id HAVING count(*) <> 2
) AS ids;
