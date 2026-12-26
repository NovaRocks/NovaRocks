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

-- Migrated from dev/test/sql/test_agg/R/test_agg_split_two_phase
-- Test Objective:
-- Preserve legacy aggregate coverage in a self-contained SQL test case.
-- query 1
-- @skip_result_check=true
USE ${case_db};

-- name: test_agg_split_two_phase @mac
-- query 2
-- @skip_result_check=true
USE ${case_db};
create table t0 (
    c0 VARCHAR,
    c1 VARCHAR
) WITH (format_version = 3);

-- query 3
-- @skip_result_check=true
USE ${case_db};
insert into t0 SELECT CAST(generate_series AS VARCHAR), CAST(generate_series AS VARCHAR) FROM TABLE(sequence(1,  1500)) AS generate_series(generate_series);

-- query 4
-- @skip_result_check=true
USE ${case_db};
insert into t0 SELECT CAST(generate_series AS VARCHAR), NULL FROM TABLE(sequence(1,  1500)) AS generate_series(generate_series);

-- query 5
USE ${case_db};
select c1 from t0 where c1 is null group by c1;

-- query 6
USE ${case_db};
select c1, count(*) from t0 where c1 is null group by c1;

-- query 7
SELECT count(DISTINCT c0) AS unique_keys, to_hex(checksum(c1)) AS digest
FROM ${case_db}.t0;

-- query 8
SELECT element_at(numeric_histogram(2, x, w), 7e0) AS weight
FROM (VALUES (7e0,0.5e0),(7e0,2e0)) t(x,w);

-- query 9
SELECT element_at(numeric_histogram(2, REAL '7', 0e0), REAL '7') AS zero_weight,
       element_at(numeric_histogram(2, 7e0, -2e0), 7e0) AS negative_weight;

-- query 10
SELECT cardinality(numeric_histogram(2, CAST(NULL AS DOUBLE))) AS absent, cardinality(numeric_histogram(1, 2e0) FILTER (WHERE false)) AS skipped;

-- query 11
SELECT i,
       element_at(h, 1e0) AS one,
       element_at(h, 3.5e0) AS mid,
       element_at(r, 0e0) AS zero,
       element_at(r, 3e0) AS three
FROM (SELECT i, numeric_histogram(2,x) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS h,
             numeric_histogram(2,x) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) AS r
      FROM (VALUES (1,0e0),(2,2e0),(3,4e0),(4,3e0),(5,9e0)) t(i,x)) AS hist ORDER BY i;

-- query 12
SELECT i,
       element_at(numeric_histogram(2,x,w) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), 2e0) AS weight
FROM (VALUES (1,0e0,-1e0),(2,1e0,2e0),(3,2e0,4e0)) t(i,x,w) ORDER BY i;

-- query 13
SELECT i,
       element_at(numeric_histogram(2,x) OVER (ORDER BY i ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING),3e0) AS weight
FROM (VALUES (1,3e0),(2,4e0),(3,2e0),(4,0e0)) t(i,x) ORDER BY i;

-- query 14
SELECT element_at(numeric_histogram(DISTINCT 2,x,w),7e0) AS unique_weight,
       element_at(numeric_histogram(2,x,w ORDER BY i DESC),7e0) AS weight
FROM (VALUES (1,7e0,2e0),(2,7e0,2e0),(3,7e0,3e0)) t(i,x,w);

-- query 15
SELECT i,
       element_at(numeric_histogram(DISTINCT 2,x,w) OVER (ORDER BY i),7e0) AS unique_weight,
       element_at(numeric_histogram(2,x,w ORDER BY i DESC) OVER (ORDER BY i),7e0) AS weight
FROM (VALUES (1,7e0,2e0),(2,7e0,2e0),(3,7e0,3e0)) t(i,x,w) ORDER BY i;

-- query 16
SELECT cardinality(h) AS buckets
FROM (SELECT numeric_histogram(2,x,w) AS h
      FROM (VALUES (REAL '0',-0.99999999e0),(REAL '1',2e0),(REAL '2',4e0)) t(x,w)) AS hist;

-- query 17
SELECT cardinality(numeric_histogram(2,7e0 ORDER BY sum(x)) OVER ()) AS buckets
FROM (VALUES (1),(2)) t(x);

-- query 18
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT numeric_histogram(1, 1e0);

-- query 19
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT numeric_histogram(2147483648, 1e0);

-- query 20
-- @expect_trino_error=GENERIC_INTERNAL_ERROR,INTERNAL_ERROR
SELECT numeric_histogram(2147483647, 1e0);

-- query 21
-- @expect_trino_error=NULL_TREATMENT_NOT_ALLOWED,USER_ERROR
SELECT numeric_histogram(2, 1e0) RESPECT NULLS OVER ();

-- query 22
-- @expect_trino_error=NULL_TREATMENT_NOT_ALLOWED,USER_ERROR
SELECT numeric_histogram(2, 1e0) IGNORE NULLS OVER ();

-- query 23
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT numeric_histogram(2, 1e0) FILTER (WHERE true) OVER ();

-- query 24
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT numeric_histogram(2, true);

-- query 25
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT numeric_histogram(2, 1e0 ORDER BY JSON '[]');

-- query 26
-- @expect_trino_error=EXPRESSION_NOT_IN_DISTINCT,USER_ERROR
SELECT numeric_histogram(DISTINCT 2,x ORDER BY i)
FROM (VALUES (1,7e0)) t(i,x);

-- query 27
-- @skip_result_check=true
CREATE TABLE ${case_db}.trc_hist_parts (
    p INTEGER, i BIGINT, x DOUBLE, w DOUBLE
) WITH (format_version = 3, partitioning = ARRAY['p']);
INSERT INTO ${case_db}.trc_hist_parts
SELECT p, i, CASE i WHEN 1 THEN 7e0 WHEN 2 THEN 7e0 WHEN 3 THEN 11e0 WHEN 4 THEN 3e0 WHEN 5 THEN 1e0 ELSE 11e0 END,
       IF(p % 2 = 0, 0.5e0, 2e0)
FROM (VALUES 1,2,3,4,5,6) parts(p)
CROSS JOIN TABLE(sequence(1,2050)) samples(i);

-- query 28
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
-- @explain_contains=HASH AGGREGATE (LOCAL,
-- @explain_contains=HASH AGGREGATE (GLOBAL,
-- @explain_contains=HASH EXCHANGE
SELECT i, element_at(numeric_histogram(2,x,w),7e0) AS weight,
       element_at(numeric_histogram(2,CAST(x AS REAL)), REAL '7') AS frequency,
       element_at(numeric_histogram(2,x,w) FILTER (WHERE p <= 2),7e0) AS subset_weight
FROM ${case_db}.trc_hist_parts WHERE i <= 2 GROUP BY i ORDER BY i;

-- query 29
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT count(DISTINCT i) AS different_rows,
       element_at(numeric_histogram(2,x,w),7e0) AS seven,
       element_at(numeric_histogram(2,x,w),11e0) AS eleven
FROM ${case_db}.trc_hist_parts WHERE i <= 3;

-- query 30
SELECT i, cardinality(numeric_histogram(10,x) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)) AS d,
       cardinality(numeric_histogram(10,x,w) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)) AS dw,
       cardinality(numeric_histogram(10,CAST(x AS REAL)) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)) AS r,
       cardinality(numeric_histogram(10,CAST(x AS REAL),w) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)) AS rw
FROM ${case_db}.trc_hist_parts WHERE i <= 5 AND p = 1 ORDER BY i;

-- query 31
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
SELECT cardinality(h) AS buckets,
       array_min(map_keys(h)) >= 1e0 AND array_max(map_keys(h)) <= 11e0 AS in_range,
       reduce(map_values(h), 0e0, (s,x) -> s + x, s -> s) AS total_weight
FROM (SELECT numeric_histogram(2,x,w) AS h FROM ${case_db}.trc_hist_parts) AS hist;

-- query 32
SELECT i, element_at(numeric_histogram(10,x,w) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), 7e0) AS weight,
       cardinality(numeric_histogram(10,IF(i=3,x,NULL)) OVER
              (ORDER BY i ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING)) AS previous
FROM ${case_db}.trc_hist_parts WHERE i <= 5 AND p = 1 ORDER BY i;
