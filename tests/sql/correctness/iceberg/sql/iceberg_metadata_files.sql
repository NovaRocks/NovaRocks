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
-- IV3-8: $files lists data files with stats, including typed partition structs.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.iv38f_db_${uuid0};

-- query 2
-- @skip_result_check=true
CREATE TABLE ice_rest.iv38f_db_${uuid0}.t_${uuid0} (id INT, region VARCHAR, v INT) WITH (partitioning = ARRAY['region'], format_version = 3);

-- query 3
-- @skip_result_check=true
INSERT INTO ice_rest.iv38f_db_${uuid0}.t_${uuid0} VALUES ROW(1, 'us', 10);

-- query 4
-- @skip_result_check=true
INSERT INTO ice_rest.iv38f_db_${uuid0}.t_${uuid0} VALUES ROW(2, 'eu', 20);

-- query 5
-- two appends -> two data files, all content=0
SELECT count(*) AS n_data_files
  FROM ice_rest.iv38f_db_${uuid0}."t_${uuid0}$files"
  WHERE content = 0;

-- query 6
-- total record_count across data files == 2 rows inserted
SELECT sum(record_count) AS total_records
  FROM ice_rest.iv38f_db_${uuid0}."t_${uuid0}$files"
  WHERE content = 0;

-- query 7
-- partition is a typed struct derived from the table partition spec.
SELECT f."partition".region AS part_region, sum(record_count) AS records
  FROM ice_rest.iv38f_db_${uuid0}."t_${uuid0}$files" AS f
  WHERE content = 0
  GROUP BY f."partition".region
  ORDER BY part_region;

-- query 8
-- @statement_detail=scope=all,node=scan,metric=readerOpens,distinctBe>=2
SELECT f.lower_bounds."1" AS lower_id, f.upper_bounds."1" AS upper_id,
       typeof(f.readable_metrics) AS metrics_type
  FROM ice_rest.iv38f_db_${uuid0}."t_${uuid0}$files" AS f
 WHERE f.content = 0
 ORDER BY lower_id;

-- query 9
SELECT * FROM ice_rest.iv38f_db_${uuid0}."t_${uuid0}$files" LIMIT 0;

-- query 10
-- @result_contains=FILES_OK
SELECT IF(count(*)=2 AND count(DISTINCT "$path")=2 AND count_if("$partition"=concat('region=',region))=2
 AND count("$file_modified_time")=2 AND min(typeof("$file_modified_time"))='timestamp(3) with time zone',
 'FILES_OK','wrong file facts') FROM ice_rest.iv38f_db_${uuid0}.t_${uuid0};

-- query 11
-- @result_contains=LINEAGE_OK
SELECT IF(count(DISTINCT "$row_id")=2 AND min("$last_updated_sequence_number")=1
 AND max("$last_updated_sequence_number")=2,'LINEAGE_OK','wrong lineage') FROM ice_rest.iv38f_db_${uuid0}.t_${uuid0};

-- query 12
-- @result_contains=FILTER_OK
SELECT IF(count(*)=1,'FILTER_OK','wrong filter') FROM ice_rest.iv38f_db_${uuid0}.t_${uuid0}
 WHERE "$partition"='region=us' AND "$path" LIKE '%/region=us/%' AND "$file_modified_time" IS NOT NULL;

-- query 13
-- @skip_result_check=true
CREATE TABLE ice_rest.iv38f_db_${uuid0}.shadow ("$path" VARCHAR, id INTEGER);

-- query 14
-- @skip_result_check=true
INSERT INTO ice_rest.iv38f_db_${uuid0}.shadow VALUES ('user-value',1);

-- query 15
-- @result_contains=SHADOW_OK
SELECT IF("$path"='user-value' AND id=1,'SHADOW_OK','wrong column') FROM (SELECT * FROM ice_rest.iv38f_db_${uuid0}.shadow);

-- query 16
-- @result_contains=DISCOVERY_OK
SELECT IF(count(*)=1,'DISCOVERY_OK','wrong discovery') FROM ice_rest.system.iceberg_tables
 WHERE table_schema='iv38f_db_${uuid0}' AND table_name='t_${uuid0}';

-- query 17
-- @skip_result_check=true
CREATE TABLE ice_rest.iv38f_db_${uuid0}.buckets (id BIGINT) WITH (partitioning=ARRAY['bucket(id, 16)']);

-- query 18
-- @skip_result_check=true
INSERT INTO ice_rest.iv38f_db_${uuid0}.buckets VALUES (1), (34), (-42);

-- query 19
-- @result_contains=BUCKET_OK
SELECT IF(count_if("$partition"=concat('id_bucket=',CAST(ice_rest.system.bucket(id,16) AS VARCHAR)))=3
 AND ice_rest.system.bucket(34,16)=3 AND ice_rest.system.bucket(CAST(NULL AS BIGINT),16) IS NULL,
 'BUCKET_OK','wrong transform') FROM ice_rest.iv38f_db_${uuid0}.buckets;

-- query 20
-- @result_contains=NULL_BUCKET_OK
SELECT IF(TRY(ice_rest.system.bucket(5,0)) IS NULL AND ice_rest.system.bucket(TIMESTAMP '2020-01-01 00:00:00 UTC',16)=ice_rest.system.bucket(TIMESTAMP '2020-01-01 08:00:00 Asia/Shanghai',16),'NULL_BUCKET_OK','wrong instant');

-- query 21
-- @skip_result_check=true
SET SESSION ice_rest.query_partition_filter_required=true;

-- query 22
-- @skip_result_check=true
SET SESSION ice_rest.query_partition_filter_required_schemas=ARRAY['unrelated'];

-- query 23
-- @result_contains=OUTSIDE_OK
SELECT IF(count(*)=2,'OUTSIDE_OK','wrong rows') FROM ice_rest.iv38f_db_${uuid0}.t_${uuid0};

-- query 24
-- @skip_result_check=true
SET SESSION ice_rest.query_partition_filter_required_schemas=ARRAY[upper('iv38f_db_${uuid0}')];

-- query 25
-- @expect_trino_error=QUERY_REJECTED,USER_ERROR
SELECT * FROM ice_rest.iv38f_db_${uuid0}.t_${uuid0} WHERE id=1;

-- query 26
-- @skip_result_check=true
RESET SESSION ice_rest.query_partition_filter_required_schemas;

-- query 27
-- @result_contains=PROPAGATED_OK
SELECT IF(count(*)=1,'PROPAGATED_OK','join failed') FROM ice_rest.iv38f_db_${uuid0}.t_${uuid0} a JOIN ice_rest.iv38f_db_${uuid0}.t_${uuid0} b ON a.region=b.region WHERE a.region='us';

-- query 28
-- @expect_trino_error=QUERY_REJECTED,USER_ERROR
SELECT * FROM ice_rest.iv38f_db_${uuid0}.t_${uuid0} a JOIN ice_rest.iv38f_db_${uuid0}.t_${uuid0} b ON a.id=b.id WHERE a.region='us';

-- query 29
-- @result_contains=RESIDUAL_OK
SELECT IF(count(*)=1,'RESIDUAL_OK','residual failed') FROM ice_rest.iv38f_db_${uuid0}.t_${uuid0} WHERE lower(region)='eu';

-- query 30
-- @result_contains=EXACT_OK
SELECT IF(count(*)=1,'EXACT_OK','partition failed') FROM ice_rest.iv38f_db_${uuid0}.t_${uuid0} WHERE "$partition"='region=us';

-- query 31
-- @result_contains=UNPARTITIONED_OK
SELECT IF(count(*)=1,'UNPARTITIONED_OK','wrong rows') FROM ice_rest.iv38f_db_${uuid0}.shadow;

-- query 32
-- @expect_trino_error=QUERY_REJECTED,USER_ERROR
ALTER TABLE ice_rest.iv38f_db_${uuid0}.t_${uuid0} EXECUTE optimize;

-- query 33
-- @expect_trino_error=QUERY_REJECTED,USER_ERROR
UPDATE ice_rest.iv38f_db_${uuid0}.t_${uuid0} SET v=30 WHERE id=1;

-- query 34
-- @expect_trino_error=QUERY_REJECTED,USER_ERROR
DELETE FROM ice_rest.iv38f_db_${uuid0}.t_${uuid0};

-- query 35
-- @skip_result_check=true
ANALYZE ice_rest.iv38f_db_${uuid0}.t_${uuid0};

-- query 36
-- @skip_result_check=true
RESET SESSION ice_rest.query_partition_filter_required;

-- query 37
-- @result_contains=RESET_OK
SELECT IF(sum(v)=30 AND count(*)=2,'RESET_OK','unexpected writes') FROM ice_rest.iv38f_db_${uuid0}.t_${uuid0};

-- query 38
-- @skip_result_check=true
UPDATE ice_rest.iv38f_db_${uuid0}.t_${uuid0} SET v=40 WHERE id=1;

-- query 39
-- @result_contains=LINEAGE_AFTER_OK
SELECT IF(count(DISTINCT "$row_id")=2 AND count_if(id=1 AND "$last_updated_sequence_number"=3)=1 AND count_if(id=2 AND "$last_updated_sequence_number"=2)=1,'LINEAGE_AFTER_OK','wrong lineage') FROM ice_rest.iv38f_db_${uuid0}.t_${uuid0};

-- query 40
-- @skip_result_check=true
INSERT INTO ice_rest.iv38f_db_${uuid0}.t_${uuid0} VALUES (3,'uk',11),(4,'uk',12),(5,'uk',13);

-- query 41
-- @skip_result_check=true
DELETE FROM ice_rest.iv38f_db_${uuid0}.t_${uuid0} WHERE id=4;

-- query 42
-- @result_contains=DELETES_OK
SELECT IF((SELECT sum(file_count) FROM ice_rest.iv38f_db_${uuid0}."t_${uuid0}$partitions")=count(*) AND count_if(content=1)>0,'DELETES_OK','wrong delete counts') FROM ice_rest.iv38f_db_${uuid0}."t_${uuid0}$files";

-- query 41
-- @skip_result_check=true
DROP SCHEMA ice_rest.iv38f_db_${uuid0} CASCADE;
