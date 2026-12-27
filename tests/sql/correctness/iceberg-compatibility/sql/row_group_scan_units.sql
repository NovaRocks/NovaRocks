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
-- NovaRocks writes one Parquet data file with deliberately small row groups. The
-- native BEs must service the row-group-sized workload through typed readers.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA IF NOT EXISTS ice_rest_add_files.${case_db};
CREATE TABLE ice_rest_add_files.${case_db}.row_group_units_${uuid0} (id BIGINT, payload VARCHAR)
WITH (format_version = 3, parquet_writer_row_group_size = '64kB');
INSERT INTO ice_rest_add_files.${case_db}.row_group_units_${uuid0}
SELECT id, lower(to_hex(sha256(to_utf8(CAST(id AS VARCHAR)))))
FROM TABLE(sequence(0, 49999)) AS source(id);

-- query 2
SELECT count(*) AS n_data_files
FROM ice_rest_add_files.${case_db}."row_group_units_${uuid0}$files"
WHERE content = 0;

-- query 3
-- @statement_detail=scope=all,node=scan,metric=readerOpens,sum>=19
-- @statement_detail=scope=all,node=scan,metric=readerCloses,sum>=19
SELECT count(*) AS rows
FROM ice_rest_add_files.${case_db}.row_group_units_${uuid0};

-- query 4
-- @skip_result_check=true
DROP TABLE ice_rest_add_files.${case_db}.row_group_units_${uuid0} ;
