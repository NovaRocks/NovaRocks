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

-- Migrated from dev/test/sql/test_agg_function/R/test_map_agg
-- Test Objective:
-- Preserve legacy aggregate coverage in a self-contained SQL test case.
-- query 1
-- @skip_result_check=true
USE ${case_db};

-- name: test_map_agg
-- query 2
-- @skip_result_check=true
USE ${case_db};
CREATE TABLE t1 (
    c1 int,
    c2 boolean,
    c3 tinyint,
    c4 int,
    c5 bigint,
    c6 DECIMAL(38, 0),
    c7 VARCHAR,
    c8 double,
    c9 date,
    c10 TIMESTAMP(6),
    c11 ARRAY(INTEGER),
    c12 MAP(VARCHAR(5), DOUBLE),
    c13 ROW(a bigint, b VARCHAR)
    ) WITH (format_version = 3);

-- query 3
-- @skip_result_check=true
USE ${case_db};
INSERT INTO t1 values
    ROW(1, true, 11, 111, 1111, 11111, '111111', 1.1, DATE '2024-09-01', TIMESTAMP '2024-09-01 18:00:00', ARRAY[1, 2, 3], MAP(ARRAY['key'], ARRAY[DOUBLE '5.5']), row(100, 'abc')),
    ROW(2, false, 22, 222, 2222, 22222, '222222', 2.2, DATE '2024-09-02', TIMESTAMP '2024-09-02 11:00:00', ARRAY[3, 4, 5], MAP(ARRAY['key'], ARRAY[DOUBLE '511.2']), row(200, 'bcd')),
    ROW(3, true, 33, 333, 3333, 33333, '333333', 3.3,  DATE '2024-09-03', TIMESTAMP '2024-09-03 00:00:00', ARRAY[4, 1, 2], MAP(ARRAY['key'], ARRAY[DOUBLE '666.6']), row(300, 'cccecd')),
    ROW(4, false, 11, 444, 4444, 44444, '444444', 4.4, DATE '2024-09-04', TIMESTAMP '2024-09-04 12:00:00', ARRAY[7, 7, 5], MAP(ARRAY['key'], ARRAY[DOUBLE '444.4']), row(400, 'efdg')),
    ROW(5, null, null, null, null, null, null, null, null, null, null, null, null);

-- query 4
-- @skip_result_check=true
USE ${case_db};

-- query 5
USE ${case_db};
select cardinality(map_agg(c1, c3)) from t1;

-- query 6
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
USE ${case_db};
select map_agg(c1, c3)[1] from t1;

-- query 7
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
USE ${case_db};
select map_agg(c1, c3)[2] from t1;

-- query 8
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
USE ${case_db};
select map_agg(c1, c3)[3] from t1;

-- query 9
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
USE ${case_db};
select map_agg(c1, c3)[4] from t1;

-- query 10
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
USE ${case_db};
select element_at(map_agg(c1, c3), 5) from t1;

-- query 11
USE ${case_db};
select cardinality(map_agg(c5, c6)) from t1;

-- query 12
USE ${case_db};
select map_agg(c5, c6)[1111] from t1;

-- query 13
USE ${case_db};
select cardinality(map_agg(c6, c10)) from t1;

-- query 14
USE ${case_db};
select map_agg(c6, c10)[DECIMAL '11111'] from t1;

-- query 15
USE ${case_db};
select map_agg(c6, c10)[DECIMAL '22222'] from t1;

-- query 16
USE ${case_db};
select cardinality(map_agg(c8, c5)) from t1;

-- query 17
USE ${case_db};
select map_agg(c8, c5)[DOUBLE '1.1'] from t1;

-- query 18
USE ${case_db};
select map_agg(c8, c5)[DOUBLE '4.4'] from t1;

-- query 19
USE ${case_db};
select c11, map_agg(c10, c11) res from t1 group by c11 order by c11[1];

-- query 20
USE ${case_db};
select c12, map_agg(c9, c12) res from t1 group by c12 order by c12['key'];

-- query 21
USE ${case_db};
select c13, map_agg(c9, c13) res from t1 group by c13 order by c13.a;

-- query 22
-- @skip_result_check=true
USE ${case_db};

-- query 23
USE ${case_db};
select cardinality(map_agg(c1, c3)) from t1;

-- query 24
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
USE ${case_db};
select map_agg(c1, c3)[1] from t1;

-- query 25
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
USE ${case_db};
select map_agg(c1, c3)[2] from t1;

-- query 26
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
USE ${case_db};
select map_agg(c1, c3)[3] from t1;

-- query 27
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
USE ${case_db};
select map_agg(c1, c3)[4] from t1;

-- query 28
-- @non_trino=Trino stores TINYINT and SMALLINT columns as INTEGER.
USE ${case_db};
select element_at(map_agg(c1, c3), 5) from t1;

-- query 29
USE ${case_db};
select cardinality(map_agg(c5, c6)) from t1;

-- query 30
USE ${case_db};
select map_agg(c5, c6)[1111] from t1;

-- query 31
USE ${case_db};
select cardinality(map_agg(c6, c10)) from t1;

-- query 32
USE ${case_db};
select map_agg(c6, c10)[DECIMAL '11111'] from t1;

-- query 33
USE ${case_db};
select map_agg(c6, c10)[DECIMAL '22222'] from t1;

-- query 34
USE ${case_db};
select cardinality(map_agg(c8, c5)) from t1;

-- query 35
USE ${case_db};
select map_agg(c8, c5)[DOUBLE '1.1'] from t1;

-- query 36
USE ${case_db};
select map_agg(c8, c5)[DOUBLE '4.4'] from t1;

-- query 37
USE ${case_db};
select c11, map_agg(c10, c11) res from t1 group by c11 order by c11[1];

-- query 38
USE ${case_db};
select c12, map_agg(c9, c12) res from t1 group by c12 order by c12['key'];

-- query 39
USE ${case_db};
select c13, map_agg(c9, c13) res from t1 group by c13 order by c13.a;
