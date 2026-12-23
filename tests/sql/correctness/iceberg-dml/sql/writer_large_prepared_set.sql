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
-- @sequential=true
-- One file per distinct partition crosses the retired 16384-fragment limit.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest_large_writer.rwm13_${uuid0};
CREATE TABLE ice_rest_large_writer.rwm13_${uuid0}.t (p BIGINT) WITH (partitioning = ARRAY['p']);
INSERT INTO ice_rest_large_writer.rwm13_${uuid0}.t
SELECT generate_series FROM TABLE(sequence(1, 16385)) AS generate_series(generate_series);

-- query 2
-- Limit the verification scan of 16,385 tiny files per table to one driver
-- per pipeline on each worker. The original write uses the default DOP.
WITH SESSION novarocks_pipeline_dop = 1
SELECT count(*) AS n, sum(p) AS partition_sum FROM ice_rest_large_writer.rwm13_${uuid0}.t;

-- query 3
SELECT count(*) AS data_files
FROM ice_rest_large_writer.rwm13_${uuid0}."t$files" WHERE content = 0;

-- query 4
-- @cleanup=true
-- @skip_result_check=true
DROP TABLE IF EXISTS ice_rest_large_writer.rwm13_${uuid0}.t ;
DROP SCHEMA IF EXISTS ice_rest_large_writer.rwm13_${uuid0};
