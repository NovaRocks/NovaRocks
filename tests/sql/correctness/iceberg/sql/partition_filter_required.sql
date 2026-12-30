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
-- Require a static partition filter on each current scan.
-- Reference: BaseIcebergConnectorTest.testNonSelectStatementsWithPartitionFilterRequired (484).

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.filter_${uuid0};

-- query 2
-- @skip_result_check=true
CREATE TABLE ice_rest.filter_${uuid0}.orders (id INTEGER, ds VARCHAR, v INTEGER) WITH (partitioning=ARRAY['ds'], format_version=3);

-- query 3
-- @skip_result_check=true
INSERT INTO ice_rest.filter_${uuid0}.orders VALUES (1,'us',10), (2,'eu',20);

-- query 4
-- @skip_result_check=true
CREATE TABLE ice_rest.filter_${uuid0}.updates (id INTEGER, ds VARCHAR, v INTEGER) WITH (partitioning=ARRAY['ds'], format_version=3);

-- query 5
-- @skip_result_check=true
INSERT INTO ice_rest.filter_${uuid0}.updates VALUES (1,'us',30), (3,'uk',40);

-- query 6
-- @skip_result_check=true
CREATE BRANCH dev IN TABLE ice_rest.filter_${uuid0}.orders;

-- query 7
-- @skip_result_check=true
CREATE TABLE ice_rest.filter_${uuid0}.shadow AS SELECT 1 AS id;

-- query 8
-- @skip_result_check=true
SET SESSION ice_rest.query_partition_filter_required=true;

-- query 9
-- @skip_result_check=true
SET SESSION ice_rest.query_partition_filter_required_schemas=ARRAY['unrelated'];

-- query 10
-- @result_contains=OUTSIDE_OK
SELECT IF(count(*)=2,'OUTSIDE_OK','wrong rows') FROM ice_rest.filter_${uuid0}.orders;

-- query 11
-- @skip_result_check=true
SET SESSION ice_rest.query_partition_filter_required_schemas=ARRAY[upper('filter_${uuid0}')];

-- query 12
-- @expect_trino_error=QUERY_REJECTED,USER_ERROR
SELECT * FROM ice_rest.filter_${uuid0}.orders WHERE id=1;

-- query 13
-- @skip_result_check=true
RESET SESSION ice_rest.query_partition_filter_required_schemas;

-- query 14
-- @result_contains=PROPAGATED_OK
SELECT IF(count(*)=1,'PROPAGATED_OK','join failed') FROM ice_rest.filter_${uuid0}.orders a JOIN ice_rest.filter_${uuid0}.updates b ON a.ds=b.ds WHERE a.ds='us';

-- query 15
-- @expect_trino_error=QUERY_REJECTED,USER_ERROR
SELECT * FROM ice_rest.filter_${uuid0}.orders a JOIN ice_rest.filter_${uuid0}.updates b ON a.id=b.id WHERE a.ds='us';

-- query 16
-- @result_contains=RESIDUAL_OK
SELECT IF(count(*)=1,'RESIDUAL_OK','residual failed') FROM ice_rest.filter_${uuid0}.orders WHERE lower(ds)='eu';

-- query 17
-- @result_contains=EXACT_OK
SELECT IF(count(*)=1,'EXACT_OK','partition failed') FROM ice_rest.filter_${uuid0}.orders WHERE "$partition"='ds=us';

-- query 18
-- @result_contains=UNPARTITIONED_OK
SELECT IF(count(*)=1,'UNPARTITIONED_OK','wrong rows') FROM ice_rest.filter_${uuid0}.shadow;

-- query 19
-- @result_contains=HISTORY_OK
SELECT IF(count(*)=2,'HISTORY_OK','wrong history') FROM ice_rest.filter_${uuid0}.orders FOR VERSION AS OF 'dev';

-- query 20
-- @expect_trino_error=QUERY_REJECTED,USER_ERROR
ALTER TABLE ice_rest.filter_${uuid0}.orders EXECUTE optimize;

-- query 21
-- @expect_trino_error=QUERY_REJECTED,USER_ERROR
UPDATE ice_rest.filter_${uuid0}.orders SET v=30;

-- query 22
-- @expect_trino_error=QUERY_REJECTED,USER_ERROR
MERGE INTO ice_rest.filter_${uuid0}.orders AS a USING ice_rest.filter_${uuid0}.updates AS b ON (a.ds=b.ds) WHEN MATCHED THEN UPDATE SET v=b.v;

-- query 23
-- @expect_trino_error=QUERY_REJECTED,USER_ERROR
DELETE FROM ice_rest.filter_${uuid0}.orders WHERE id=1;

-- query 24
-- @expect_trino_error=QUERY_REJECTED,USER_ERROR
DELETE FROM ice_rest.filter_${uuid0}.orders;

-- query 25
-- @result_contains=UNCHANGED_OK
SELECT IF(count(*)=1,'UNCHANGED_OK','unexpected writes') FROM ice_rest.filter_${uuid0}."orders$snapshots";

-- query 26
-- @skip_result_check=true
UPDATE ice_rest.filter_${uuid0}.orders SET v=21 WHERE ds='eu';

-- query 27
-- @skip_result_check=true
MERGE INTO ice_rest.filter_${uuid0}.orders AS a USING (SELECT * FROM ice_rest.filter_${uuid0}.updates WHERE ds='us') AS b ON (a.ds=b.ds) WHEN MATCHED THEN UPDATE SET v=b.v;

-- query 28
-- @result_contains=MERGE_OK
SELECT IF(sum(v)=51 AND count(*)=2,'MERGE_OK','wrong writes') FROM ice_rest.filter_${uuid0}.orders WHERE ds IN ('eu','us');

-- query 29
-- @skip_result_check=true
DELETE FROM ice_rest.filter_${uuid0}.orders WHERE ds='us';

-- query 30
-- @skip_result_check=true
ANALYZE ice_rest.filter_${uuid0}.orders;

-- query 31
-- @skip_result_check=true
ANALYZE ice_rest.filter_${uuid0}.updates WITH (columns = ARRAY['id', 'v']);

-- query 32
-- @skip_result_check=true
RESET SESSION ice_rest.query_partition_filter_required;

-- query 33
SELECT id, v FROM ice_rest.filter_${uuid0}.orders ORDER BY id;

-- query 34
-- @cleanup=true
-- @skip_result_check=true
DROP SCHEMA ice_rest.filter_${uuid0} CASCADE;
