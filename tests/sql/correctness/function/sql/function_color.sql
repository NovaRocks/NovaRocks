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
SELECT color('RED') AS named, color('#f00') AS expanded, rgb(255,0,0) AS mixed,
       color('whıte') AS upper_name, color('red') = rgb(255,0,0) AS same,
       ARRAY[color('black'), rgb(0,0,0), CAST(NULL AS COLOR)] AS palette;

-- query 2
SELECT color(0.5, color('#f00'), color('#00f')) AS middle,
       color(5, 5, 5, color('#f00'), color('#00f')) AS degenerate,
       color(-1e0, color('#123'), color('#fff')) AS clamped,
       color(5, 10, 0, color('#f00'), color('#00f')) AS descending;

-- query 3
SELECT typeof(render('x',color('red'))) AS text_type,
       typeof(render(BIGINT '1',color('red'))) AS integer_type,
       typeof(render(1e7,color('red'))) AS float_type, typeof(render(true)) AS bool_type,
       typeof(render(CAST('x' AS VARCHAR(2147483640)),color('red'))) AS wide_type;

-- query 4
SELECT to_hex(to_utf8(render('你',rgb(255,0,0)))) AS unicode_text,
       to_hex(to_utf8(render(BIGINT '-8',color('white')))) AS negative,
       to_hex(to_utf8(render(1e7,color('red')))) AS exponent,
       to_hex(to_utf8(render(-0e0,color('red')))) AS negative_zero,
       to_hex(to_utf8(render(true))) AS yes_mark, to_hex(to_utf8(render(false))) AS no_mark;

-- query 5
SELECT TRY(color('#ffffff')) AS invalid_color, TRY(rgb(0,0,-1)) AS invalid_channel,
       TRY(color(0.5,color('blue'),color('#fff'))) AS invalid_endpoint,
       render(CAST(NULL AS BOOLEAN)) AS missing, color(NULL) AS unknown_text;

-- query 6
SELECT cardinality(array_union(ARRAY[color('red'),rgb(255,0,0)],ARRAY[color('red')])) AS colors,
       color('Red') IS NOT DISTINCT FROM color('RED') AS same_color;

-- query 7
SELECT count(DISTINCT c) AS colors, count(DISTINCT ARRAY[c]) AS palettes,
       histogram(c) AS frequencies, to_hex(checksum(c)) AS signed_checksum
FROM (VALUES color('red'),rgb(255,0,0),color('red')) t(c);

-- query 8
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT rgb(256,0,0);

-- query 9
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT color('#abcdef');

-- query 10
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT color('red') = -2;

-- query 11
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT color('red') < color('blue');

-- query 12
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT CAST('red' AS COLOR);

-- query 13
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT CAST(color('red') AS VARCHAR);

-- query 14
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT CAST(ARRAY[] AS ARRAY(COLOR)) ORDER BY 1;

-- query 15
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT ROW(color('red')) ORDER BY 1;

-- query 16
-- @expect_trino_error=AMBIGUOUS_FUNCTION_CALL,USER_ERROR
SELECT render(NULL,color('red'));

-- query 17
-- @skip_result_check=true
CREATE TABLE ${case_db}.color_samples (p INTEGER, name VARCHAR)
WITH (format_version = 3, partitioning = ARRAY['p']);
INSERT INTO ${case_db}.color_samples
SELECT p, IF(p % 3 = 0, '#f00', 'RED')
FROM (VALUES 1,2,3,4,5,6) t(p)
CROSS JOIN TABLE(sequence(1,2050)) samples(i);

-- query 18
-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2
-- @explain_contains=HASH AGGREGATE (LOCAL,
-- @explain_contains=HASH AGGREGATE (GLOBAL,
-- @explain_contains=HASH EXCHANGE
WITH palette AS (SELECT color(name) AS c FROM ${case_db}.color_samples)
SELECT c AS shade, to_hex(to_utf8(render('x',c))) AS ansi, count(*) AS n
FROM palette GROUP BY c ORDER BY n;

-- query 19
WITH palette AS (SELECT color(name) AS c FROM ${case_db}.color_samples)
SELECT count(DISTINCT c) AS colors, count(DISTINCT ARRAY[c]) AS palettes,
       histogram(c) AS frequencies FROM palette;

-- query 20
SELECT cardinality(d) AS n, hash_counts(d) AS hits, hash_counts(d) = hash_counts(b) AS matches_bigint
FROM (SELECT make_set_digest(c) AS d, make_set_digest(i) AS b
      FROM (VALUES (color('red'), BIGINT '-2'), (rgb(255,0,0), BIGINT '16711680'), (color('red'), BIGINT '-2')) t(c, i)) AS sketches;
