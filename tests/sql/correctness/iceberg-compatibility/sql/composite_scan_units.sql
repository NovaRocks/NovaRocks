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
-- Each INSERT writes one small Parquet file. The
-- native BEs must open and close typed readers for the scheduled splits.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA IF NOT EXISTS ice_rest_add_files.${case_db};
CREATE TABLE ice_rest_add_files.${case_db}.composite_units_${uuid0} (id BIGINT, payload VARCHAR) WITH (format_version = 3);
INSERT INTO ice_rest_add_files.${case_db}.composite_units_${uuid0} VALUES ROW(1, 'small-1');
INSERT INTO ice_rest_add_files.${case_db}.composite_units_${uuid0} VALUES ROW(2, 'small-2');
INSERT INTO ice_rest_add_files.${case_db}.composite_units_${uuid0} VALUES ROW(3, 'small-3');
INSERT INTO ice_rest_add_files.${case_db}.composite_units_${uuid0} VALUES ROW(4, 'small-4');
INSERT INTO ice_rest_add_files.${case_db}.composite_units_${uuid0} VALUES ROW(5, 'small-5');
INSERT INTO ice_rest_add_files.${case_db}.composite_units_${uuid0} VALUES ROW(6, 'small-6');
INSERT INTO ice_rest_add_files.${case_db}.composite_units_${uuid0} VALUES ROW(7, 'small-7');
INSERT INTO ice_rest_add_files.${case_db}.composite_units_${uuid0} VALUES ROW(8, 'small-8');
INSERT INTO ice_rest_add_files.${case_db}.composite_units_${uuid0} VALUES ROW(9, 'small-9');
INSERT INTO ice_rest_add_files.${case_db}.composite_units_${uuid0} VALUES ROW(10, 'small-10');
INSERT INTO ice_rest_add_files.${case_db}.composite_units_${uuid0} VALUES ROW(11, 'small-11');
INSERT INTO ice_rest_add_files.${case_db}.composite_units_${uuid0} VALUES ROW(12, 'small-12');

-- query 2
SELECT count(*) AS n_data_files
FROM ice_rest_add_files.${case_db}."composite_units_${uuid0}$files"
WHERE content = 0;

-- query 3
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum>=12
-- @statement_detail=scope=all,node=scan,metric=readerCloses,sum>=12
SELECT count(*) AS rows
FROM ice_rest_add_files.${case_db}.composite_units_${uuid0};

-- query 4
-- @skip_result_check=true
DROP TABLE ice_rest_add_files.${case_db}.composite_units_${uuid0} ;
