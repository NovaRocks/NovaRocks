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
-- @skip_result_check=true
CREATE TABLE ice_rest.${case_db}.query_memory_input (n INTEGER);

-- query 2
-- @skip_result_check=true
INSERT INTO ice_rest.${case_db}.query_memory_input
VALUES (1000000), (999999), (999998), (999997);

-- query 3
-- Row lengths come from the scan, so the coordinator cannot fold the allocation.
WITH SESSION query_max_memory_per_node = '128MB'
SELECT sum(length(rpad('x', n, 'x'))) AS total_bytes
FROM ice_rest.${case_db}.query_memory_input;

-- query 4
-- @non_trino=The memory each engine needs for this aggregation differs.
-- @expect_trino_error=EXCEEDED_LOCAL_MEMORY_LIMIT,INSUFFICIENT_RESOURCES
WITH SESSION query_max_memory_per_node = '3MB'
SELECT sum(length(rpad('x', n, 'x'))) AS total_bytes
FROM ice_rest.${case_db}.query_memory_input;

-- query 5
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest.${case_db}.query_memory_input;
