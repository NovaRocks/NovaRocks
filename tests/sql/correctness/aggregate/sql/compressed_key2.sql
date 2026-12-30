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

-- Migrated from dev/test/sql/test_agg/R/test_agg_compressed_key2
-- Test Objective:
-- Preserve legacy aggregate coverage in a self-contained SQL test case.
-- query 1
-- @skip_result_check=true
USE ${case_db};

-- name: test_agg_compressed_key2 @mac
-- query 2
-- @skip_result_check=true
USE ${case_db};
CREATE TABLE t3 (
    c_2_0 DECIMAL(38, 0) NOT NULL,
    c_2_1 DECIMAL(38, 0) NOT NULL,
    c_2_2 DECIMAL(38, 0) NOT NULL,
    c_2_3 DECIMAL(38, 0) NOT NULL,
    c_2_4 DECIMAL(38, 0) NOT NULL,
    c_2_5 DECIMAL(38, 0) NOT NULL,
    c_2_6 DECIMAL(38, 0) NOT NULL,
    c_2_7 DECIMAL(38, 0) NOT NULL,
    c_2_8 DECIMAL(38, 0) NOT NULL,
    c_2_9 DECIMAL(38, 0) NOT NULL,
    c_2_10 DECIMAL(38, 0) NOT NULL,
    c_2_11 DECIMAL(38, 0) NOT NULL,
    c_2_12 DECIMAL(38, 0) NOT NULL,
    c_2_13 DECIMAL(38, 0) NOT NULL,
    c_2_14 DECIMAL(38, 0) NOT NULL,
    c_2_15 DECIMAL(38, 0) NOT NULL
) WITH (format_version = 3);

-- query 3
-- @skip_result_check=true
USE ${case_db};
insert into t3 values ROW(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

-- query 4
-- @skip_result_check=true
USE ${case_db};
insert into t3 values ROW(128, 128, 128, 128, 128, 128, 128, 128, 128, 128, 128, 128, 128, 128, 128, 128);

-- query 5
-- @skip_result_check=true
USE ${case_db};
insert into t3 values ROW(1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1);

-- query 6
USE ${case_db};
select distinct c_2_0, c_2_1, c_2_2, c_2_3, c_2_4, c_2_5, c_2_6, c_2_7, c_2_8, c_2_9, c_2_10, c_2_11, c_2_12, c_2_13, c_2_14, c_2_15 from t3 order by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16;

-- query 7
-- @skip_result_check=true
USE ${case_db};
CREATE TABLE t4 (
    c_2_0 DECIMAL(38, 0) NOT NULL
) WITH (format_version = 3);

-- query 8
-- @skip_result_check=true
USE ${case_db};
insert into t4 values ROW(1024), ROW(-2139922094);

-- query 9
-- @expect_error=Column 't4' cannot be resolved.
USE ${case_db};
select distinct c_2_0 from t4 order by t4;
