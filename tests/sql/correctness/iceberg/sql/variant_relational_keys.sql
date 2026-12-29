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
-- query 1
-- @skip_result_check=true
CREATE TABLE ${case_db}.t_variant_relational_keys (id INTEGER, g INTEGER)
WITH (format_version = 3, partitioning = ARRAY['id']);
INSERT INTO ${case_db}.t_variant_relational_keys VALUES (1, 1), (2, 1), (3, 1), (4, 1), (5, 1), (6, 1);
SET SESSION novarocks_pipeline_dop = 3;

-- query 2
WITH source AS (
  SELECT id, CASE id WHEN 1 THEN CAST(1 AS VARIANT)
                     WHEN 2 THEN CAST(DECIMAL '1.0' AS VARIANT)
                     WHEN 3 THEN CAST(CAST('NaN' AS DOUBLE) AS VARIANT)
                     WHEN 4 THEN CAST(CAST('NaN' AS DOUBLE) AS VARIANT)
                     WHEN 5 THEN CAST(NULL AS VARIANT)
                     ELSE CAST(JSON 'null' AS VARIANT) END AS v
  FROM ${case_db}.t_variant_relational_keys
)
SELECT count(*) AS group_size FROM source GROUP BY v ORDER BY group_size;

-- query 3
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
WITH source AS (
  SELECT id, g, CASE id WHEN 1 THEN CAST(1 AS VARIANT)
                        WHEN 2 THEN CAST(DECIMAL '1.0' AS VARIANT)
                        WHEN 3 THEN CAST(CAST('NaN' AS DOUBLE) AS VARIANT)
                        WHEN 4 THEN CAST(CAST('NaN' AS DOUBLE) AS VARIANT)
                        WHEN 5 THEN CAST(NULL AS VARIANT)
                        ELSE CAST(JSON 'null' AS VARIANT) END AS v
  FROM ${case_db}.t_variant_relational_keys
)
SELECT g, count(DISTINCT v) AS distinct_count, sum(1) AS row_count
FROM source GROUP BY g ORDER BY g;

-- query 4
WITH source AS (
  SELECT id, CASE id WHEN 1 THEN CAST(1 AS VARIANT)
                     WHEN 2 THEN CAST(DECIMAL '1.0' AS VARIANT)
                     WHEN 3 THEN CAST(CAST('NaN' AS DOUBLE) AS VARIANT)
                     WHEN 4 THEN CAST(CAST('NaN' AS DOUBLE) AS VARIANT)
                     WHEN 5 THEN CAST(NULL AS VARIANT)
                     ELSE CAST(JSON 'null' AS VARIANT) END AS v
  FROM ${case_db}.t_variant_relational_keys
)
SELECT count(DISTINCT v) AS distinct_count,
       count(DISTINCT ARRAY[v]) AS array_distinct_count,
       count(DISTINCT v) FILTER (WHERE id > 0) AS filtered_count
FROM source;

-- query 5
-- @explain_contains=PARTITIONED
WITH source AS (
  SELECT id, CASE id WHEN 1 THEN CAST(1 AS VARIANT)
                     WHEN 2 THEN CAST(DECIMAL '1.0' AS VARIANT)
                     WHEN 3 THEN CAST(CAST('NaN' AS DOUBLE) AS VARIANT)
                     WHEN 4 THEN CAST(CAST('NaN' AS DOUBLE) AS VARIANT)
                     WHEN 5 THEN CAST(NULL AS VARIANT)
                     ELSE CAST(JSON 'null' AS VARIANT) END AS v
  FROM ${case_db}.t_variant_relational_keys
), targets AS (
  SELECT id, CASE id WHEN 1 THEN CAST(DECIMAL '1.00' AS VARIANT)
                     ELSE CAST(CAST('NaN' AS DOUBLE) AS VARIANT) END AS v
  FROM ${case_db}.t_variant_relational_keys WHERE id <= 2
)
SELECT s.id, t.id AS right_id FROM source s FULL OUTER JOIN targets t ON s.v = t.v
ORDER BY s.id NULLS LAST, t.id NULLS LAST;

-- query 6
WITH source AS (
  SELECT id, CASE id WHEN 1 THEN CAST(1 AS VARIANT)
                     WHEN 2 THEN CAST(DECIMAL '1.0' AS VARIANT)
                     WHEN 3 THEN CAST(CAST('NaN' AS DOUBLE) AS VARIANT)
                     WHEN 4 THEN CAST(CAST('NaN' AS DOUBLE) AS VARIANT)
                     WHEN 5 THEN CAST(NULL AS VARIANT)
                     ELSE CAST(JSON 'null' AS VARIANT) END AS v
  FROM ${case_db}.t_variant_relational_keys
)
SELECT id,
       v IN (SELECT k FROM (VALUES (CAST(1 AS VARIANT)),(CAST(CAST('NaN' AS DOUBLE) AS VARIANT)),(CAST(NULL AS VARIANT))) AS t(k)) AS marked,
       v NOT IN (SELECT CAST(CAST('NaN' AS DOUBLE) AS VARIANT)) AS inverted,
       v IN (SELECT CAST(NULL AS VARIANT) WHERE false) AS empty_mark
FROM source ORDER BY id;

-- query 7
-- @non_trino=Trino treats a NULL inside the compared value as unequal; NovaRocks keeps the NULL result of =.
SELECT ARRAY[CAST(CAST('NaN' AS DOUBLE) AS VARIANT)] IN (
         SELECT ARRAY[CAST(NULL AS VARIANT)]) AS uncertain,
       ARRAY[CAST(CAST('NaN' AS DOUBLE) AS VARIANT)] NOT IN (
         SELECT ARRAY[CAST(NULL AS VARIANT)]) AS inverted,
       ARRAY[CAST(CAST('NaN' AS DOUBLE) AS VARIANT), CAST(2 AS VARIANT)] IN (
         SELECT ARRAY[CAST(NULL AS VARIANT), CAST(1 AS VARIANT)]) AS unequal,
       ARRAY[CAST(1 AS VARIANT)] IN (
         SELECT v FROM (VALUES (ARRAY[CAST(NULL AS VARIANT)]), (ARRAY[CAST(1 AS VARIANT)])) AS t(v)
       ) AS true_wins;

-- query 8
WITH occurrence_keys AS (
  SELECT CASE WHEN n > 0 THEN CAST(CAST('NaN' AS DOUBLE) AS VARIANT) ELSE CAST(id AS VARIANT) END AS v
  FROM ${case_db}.t_variant_relational_keys
  CROSS JOIN UNNEST(sequence(1, 32)) AS items(n)
  WHERE id = 3
)
SELECT count(*) AS independent_groups FROM (SELECT v FROM occurrence_keys GROUP BY v) AS grouped;

-- query 9
-- @skip_result_check=true
-- @normalize_explain_timing=true
-- @result_contains=Profile: tasks=
-- @result_contains=HASH EXCHANGE
-- @result_contains=algorithm=novarocks.variant-grouping.v1
EXPLAIN ANALYZE VERBOSE WITH occurrence_keys AS (
  SELECT CASE WHEN n > 0 THEN CAST(CAST('NaN' AS DOUBLE) AS VARIANT) ELSE CAST(id AS VARIANT) END AS v
  FROM ${case_db}.t_variant_relational_keys
  CROSS JOIN UNNEST(sequence(1, 32)) AS items(n)
  WHERE id = 3
)
SELECT count(*) AS independent_groups FROM (SELECT v FROM occurrence_keys GROUP BY v) AS grouped;

-- query 10
WITH source AS (
  SELECT id, g, CASE id WHEN 1 THEN CAST(1 AS VARIANT)
                        WHEN 2 THEN CAST(DECIMAL '1.0' AS VARIANT)
                        WHEN 3 THEN CAST(CAST('NaN' AS DOUBLE) AS VARIANT)
                        WHEN 4 THEN CAST(CAST('NaN' AS DOUBLE) AS VARIANT)
                        WHEN 5 THEN CAST(NULL AS VARIANT)
                        ELSE CAST(JSON 'null' AS VARIANT) END AS v
  FROM ${case_db}.t_variant_relational_keys
)
SELECT count(DISTINCT v) AS scalar_distinct_count FROM source;

-- query 11
SELECT id, CASE WHEN id <= 2 THEN CAST(id AS VARIANT) IN (
    SELECT CAST(id AS VARIANT) FROM ${case_db}.t_variant_relational_keys WHERE id = 1
) ELSE NULL END AS matched
FROM ${case_db}.t_variant_relational_keys
ORDER BY id;

-- query 12
-- @skip_result_check=true
RESET SESSION novarocks_pipeline_dop;
DROP TABLE ${case_db}.t_variant_relational_keys;
