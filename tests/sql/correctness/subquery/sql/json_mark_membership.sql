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

-- Fixed 13 probe values: 0..8 match; 9..12 have no TRUE and encounter SQL NULL.
-- Object member order differs, and a duplicate RHS occurrence cannot multiply rows.
CREATE SCHEMA IF NOT EXISTS ${case_db};
USE ${case_db};
CREATE TABLE json_mark_probe (id BIGINT, txt VARCHAR);
CREATE TABLE json_mark_rhs (txt VARCHAR);
INSERT INTO json_mark_probe SELECT generate_series, CONCAT('{"a":',CAST(generate_series AS VARCHAR),',"b":1}') FROM TABLE(sequence(0,12)) AS generate_series(generate_series);
INSERT INTO json_mark_rhs SELECT CONCAT('{"b":1,"a":',CAST(generate_series AS VARCHAR),'}') FROM TABLE(sequence(0,8)) AS generate_series(generate_series);
INSERT INTO json_mark_rhs VALUES ROW(NULL),ROW('{"b":1,"a":0}');
-- Nine TRUE and four NULL markers, one output for each probe occurrence.
SELECT id, json_parse(txt) IN (SELECT json_parse(txt) FROM json_mark_rhs) AS included FROM json_mark_probe ORDER BY id;
-- Nine FALSE and four NULL markers. NOT applies after three-valued reduction.
SELECT id, json_parse(txt) NOT IN (SELECT json_parse(txt) FROM json_mark_rhs) AS excluded FROM json_mark_probe ORDER BY id;
-- Empty RHS returns FALSE/TRUE even for a SQL NULL probe.
SELECT json_parse(NULL) IN (SELECT json_parse(txt) FROM json_mark_rhs WHERE FALSE) AS included, json_parse(NULL) NOT IN (SELECT json_parse(txt) FROM json_mark_rhs WHERE FALSE) AS excluded;
-- JSON text null remains an ordinary JSON value, distinct from SQL NULL.
SELECT json_parse('null') IN (SELECT json_parse('null')) AS json_null, json_parse(NULL) IN (SELECT json_parse('null')) AS sql_null;
-- OR and top-level predicates consume the same three-valued marker.
SELECT id FROM json_mark_probe WHERE id=0 OR json_parse(txt) IN (SELECT json_parse(txt) FROM json_mark_rhs) ORDER BY id;
SELECT MAX(id) AS hi FROM json_mark_probe HAVING FALSE OR json_parse(CAST(MAX(id) AS VARCHAR)) IN (SELECT json_parse('12'));
SELECT id FROM json_mark_probe WHERE json_parse(txt) IN (SELECT json_parse(txt) FROM json_mark_rhs) ORDER BY id;
SELECT id FROM json_mark_probe WHERE NOT (json_parse(txt) IN (SELECT json_parse(txt) FROM json_mark_rhs WHERE txt IS NOT NULL)) ORDER BY id;
-- @expect_error=[sql.analyze.unsupported_query_shape]
SELECT id FROM json_mark_probe WHERE CASE WHEN json_parse(txt) IN (SELECT json_parse(txt) FROM json_mark_rhs) THEN TRUE ELSE FALSE END;
-- @expect_error=[sql.analyze.unsupported_query_shape]
SELECT json_parse(txt) IN (SELECT txt FROM json_mark_rhs) FROM json_mark_probe;
-- @expect_error=[sql.analyze.unsupported_query_shape]
SELECT json_parse(p.txt) IN (SELECT json_parse(r.txt) FROM json_mark_rhs r WHERE r.txt=p.txt) FROM json_mark_probe p;
-- A hit still demands candidate values. A SQL NULL probe skips them.
INSERT INTO json_mark_probe VALUES (99, 'not JSON');
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT JSON '1' IN (JSON '1', json_parse(txt)) FROM json_mark_probe WHERE id = 99;
SELECT json_parse(NULL) IN (json_parse(txt)) AS null_probe FROM json_mark_probe WHERE id = 99;
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT JSON '1' IN (SELECT json_parse(txt) FROM json_mark_probe WHERE id = 99);
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT id FROM json_mark_probe
WHERE id < 99 AND json_parse(txt) NOT IN (SELECT json_parse(txt) FROM json_mark_rhs) ORDER BY id;
SELECT MAX(id) AS hi FROM json_mark_probe WHERE id < 99
HAVING json_parse(CAST(MAX(id) AS VARCHAR)) IN (SELECT JSON '12.00');
SELECT NULL IN (SELECT JSON '1' WHERE FALSE) AS empty_in,
       NULL NOT IN (SELECT JSON '1' WHERE FALSE) AS empty_not_in,
       JSON '1' IN (SELECT NULL) AS unknown_build;
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT id FROM json_mark_probe WHERE id < 99 AND json_parse(txt) IN (
    SELECT DISTINCT json_parse(txt)
    FROM (SELECT txt FROM json_mark_rhs WHERE txt IS NOT NULL ORDER BY txt LIMIT 1) t
) ORDER BY id;
-- A retained probe reads the document before the user connective.
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT id FROM json_mark_probe
WHERE (CASE WHEN id = 99 THEN FALSE ELSE id = 0 END)
  AND json_parse(txt) IN (SELECT json_parse(txt) FROM json_mark_rhs) ORDER BY id;
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT id FROM json_mark_probe
WHERE (CASE WHEN id = 99 THEN CAST(NULL AS BOOLEAN) ELSE id = 0 END)
  AND json_parse(txt) IN (SELECT json_parse(txt) FROM json_mark_rhs) ORDER BY id;
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT id FROM json_mark_probe WHERE id = 99 AND json_parse(txt) IN (SELECT JSON '1');
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT id FROM json_mark_probe WHERE id = 99 AND (id = 99 OR json_parse(txt) IN (SELECT JSON '1'));
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT id FROM json_mark_probe WHERE id = 99
  AND ((CASE WHEN id = 99 THEN CAST(NULL AS BOOLEAN) ELSE TRUE END)
       OR json_parse(txt) IN (SELECT JSON '1'));
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT id, (id <> 99 AND json_parse(txt) IN (SELECT JSON '1')) AS included
FROM json_mark_probe WHERE id = 99;
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT id, ((CASE WHEN id = 99 THEN CAST(NULL AS BOOLEAN) ELSE TRUE END)
    AND json_parse(txt) IN (SELECT JSON '1')) AS included FROM json_mark_probe WHERE id = 99;
-- The conjunction still has its original scalar truth semantics.
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT id FROM json_mark_probe
WHERE ((CASE WHEN id = 99 THEN CAST(NULL AS BOOLEAN) ELSE id = 0 END)
    AND (1 / (99 - id) > 0 OR id = 0))
    AND json_parse(txt) IN (SELECT json_parse(txt) FROM json_mark_rhs) ORDER BY id;
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT id, COUNT(*) AS n FROM json_mark_probe GROUP BY id
HAVING (CASE WHEN id = 99 THEN CAST(NULL AS BOOLEAN) ELSE id = 0 END)
  AND json_parse(MAX(txt)) IN (SELECT json_parse(txt) FROM json_mark_rhs) ORDER BY id;
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT id, COUNT(*) AS n FROM json_mark_probe GROUP BY id
HAVING id = 99 AND json_parse(MAX(txt)) IN (SELECT JSON '1');
-- @expect_error=[sql.analyze.unsupported_query_shape]
SELECT p.id FROM json_mark_probe p WHERE (json_parse(p.txt), p.id) IN (
    SELECT json_parse(r.txt), CAST(0 AS BIGINT) FROM json_mark_rhs r
);
-- @expect_error=[sql.analyze.unsupported_query_shape]
SELECT p.id FROM json_mark_probe p JOIN json_mark_rhs r ON json_parse(p.txt) IN (SELECT JSON '1');
-- An earlier predicate subquery still owns its selected rows after Apply collection.
SELECT p.id FROM json_mark_probe p
WHERE EXISTS (SELECT 1 FROM json_mark_rhs r WHERE r.txt = p.txt)
  AND json_parse(p.txt) IN (SELECT JSON '1');
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT p.id FROM json_mark_probe p WHERE json_parse(p.txt) IN (SELECT JSON '1')
  AND EXISTS (SELECT 1 FROM json_mark_rhs r WHERE r.txt = p.txt);
-- Keep a prefix under its original TRY row-error scope in a prior value position.
SELECT id, TRY(IF(CAST(txt AS BIGINT) = 1, JSON '1' IN (SELECT JSON '1'), TRUE)) AS included
FROM json_mark_probe WHERE id = 99;
DROP TABLE json_mark_probe;
DROP TABLE json_mark_rhs;
