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

-- @order_sensitive=false
-- Test Objective: Validate saved view headers and types, definition contexts, recursion layers, and local and Iceberg view declarations.

-- query 1
-- @skip_result_check=true

CREATE SCHEMA ice_rest.views_${uuid0};
USE ice_rest.views_${uuid0};

-- query 2
CREATE TABLE ice_rest.views_${uuid0}.header_source (a integer, b integer);

-- query 3
INSERT INTO ice_rest.views_${uuid0}.header_source VALUES ROW(1, 2);

-- query 4
CREATE VIEW ice_rest.views_${uuid0}.header_view AS SELECT * FROM ice_rest.views_${uuid0}.header_source;

-- query 5
SELECT * FROM ice_rest.views_${uuid0}.header_view;

-- query 6
DROP TABLE ice_rest.views_${uuid0}.header_source;

-- query 7
CREATE TABLE ice_rest.views_${uuid0}.header_source (b integer, c integer);

-- query 8
INSERT INTO ice_rest.views_${uuid0}.header_source VALUES ROW(20, 30);

-- query 9
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT * FROM ice_rest.views_${uuid0}.header_view;

-- query 10
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT * FROM ice_rest.views_${uuid0}.header_view AS r (a, b);

-- query 11
DROP TABLE ice_rest.views_${uuid0}.header_source;

-- query 12
-- @expect_trino_error=INVALID_VIEW,USER_ERROR
SELECT * FROM ice_rest.views_${uuid0}.header_view;

-- query 13
CREATE TABLE ice_rest.views_${uuid0}.type_source (a bigint);

-- query 14
INSERT INTO ice_rest.views_${uuid0}.type_source VALUES ROW(CAST(1 AS integer));

-- query 15
CREATE VIEW ice_rest.views_${uuid0}.type_bigint AS SELECT * FROM ice_rest.views_${uuid0}.type_source;

-- query 16
DROP TABLE ice_rest.views_${uuid0}.type_source;

-- query 17
CREATE TABLE ice_rest.views_${uuid0}.type_source (a integer);

-- query 18
INSERT INTO ice_rest.views_${uuid0}.type_source VALUES ROW(2);

-- query 19
SELECT * FROM ice_rest.views_${uuid0}.type_bigint;

-- query 20
CREATE VIEW ice_rest.views_${uuid0}.type_integer AS SELECT * FROM ice_rest.views_${uuid0}.type_source;

-- query 21
DROP TABLE ice_rest.views_${uuid0}.type_source;

-- query 22
CREATE TABLE ice_rest.views_${uuid0}.type_source (a bigint);

-- query 23
INSERT INTO ice_rest.views_${uuid0}.type_source VALUES ROW(3);

-- query 24
DROP TABLE ice_rest.views_${uuid0}.type_source;

-- query 25
CREATE TABLE ice_rest.views_${uuid0}.type_source (a varchar);

-- query 26
INSERT INTO ice_rest.views_${uuid0}.type_source VALUES ROW('4');

-- query 27
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT * FROM ice_rest.views_${uuid0}.type_integer;

-- query 28
-- @expect_trino_error=TABLE_NOT_FOUND,USER_ERROR
CREATE VIEW ice_rest.views_${uuid0}.self_new AS SELECT * FROM ice_rest.views_${uuid0}.self_new;

-- query 29
CREATE VIEW ice_rest.views_${uuid0}.self_existing AS SELECT CAST(1 AS integer) AS a;

-- query 30
-- @expect_trino_error=VIEW_IS_RECURSIVE,USER_ERROR
CREATE OR REPLACE VIEW ice_rest.views_${uuid0}.self_existing AS SELECT * FROM ice_rest.views_${uuid0}.self_existing;

-- query 31
CREATE VIEW ice_rest.views_${uuid0}.indirect_a AS SELECT CAST(1 AS integer) AS a;

-- query 32
CREATE VIEW ice_rest.views_${uuid0}.indirect_b AS SELECT * FROM ice_rest.views_${uuid0}.indirect_a;

-- query 33
-- @expect_trino_error=INVALID_VIEW,USER_ERROR
CREATE OR REPLACE VIEW ice_rest.views_${uuid0}.indirect_a AS SELECT * FROM ice_rest.views_${uuid0}.indirect_b;

-- query 34
SELECT * FROM ice_rest.views_${uuid0}.self_existing;

-- query 35
CREATE VIEW ice_rest.views_${uuid0}.depth_1 AS SELECT CAST(7 AS integer) AS a;

-- query 36
CREATE VIEW ice_rest.views_${uuid0}.depth_2 AS SELECT * FROM ice_rest.views_${uuid0}.depth_1;

-- query 37
CREATE VIEW ice_rest.views_${uuid0}.depth_3 AS SELECT * FROM ice_rest.views_${uuid0}.depth_2;

-- query 38
CREATE VIEW ice_rest.views_${uuid0}.depth_4 AS SELECT * FROM ice_rest.views_${uuid0}.depth_3;

-- query 39
CREATE VIEW ice_rest.views_${uuid0}.depth_5 AS SELECT * FROM ice_rest.views_${uuid0}.depth_4;

-- query 40
CREATE VIEW ice_rest.views_${uuid0}.depth_6 AS SELECT * FROM ice_rest.views_${uuid0}.depth_5;

-- query 41
CREATE VIEW ice_rest.views_${uuid0}.depth_7 AS SELECT * FROM ice_rest.views_${uuid0}.depth_6;

-- query 42
SELECT * FROM ice_rest.views_${uuid0}.depth_7;

-- query 43
-- @expect_trino_error=MISSING_COLUMN_NAME,USER_ERROR
CREATE VIEW ice_rest.views_${uuid0}.values_body AS VALUES ROW(CAST(1 AS integer));

-- query 44
CREATE VIEW ice_rest.views_${uuid0}.values_body AS SELECT * FROM (VALUES ROW(CAST(1 AS integer))) AS t (a);

-- query 45
SELECT * FROM ice_rest.views_${uuid0}.values_body;

-- query 46
CREATE VIEW ice_rest.views_${uuid0}.set_body AS SELECT CAST(1 AS integer) AS a UNION ALL SELECT CAST(2 AS integer) AS b;

-- query 47
SELECT * FROM ice_rest.views_${uuid0}.set_body ORDER BY a;

-- query 48
CREATE TABLE ice_rest.views_${uuid0}.local_header_source (a integer, b integer);

-- query 49
INSERT INTO ice_rest.views_${uuid0}.local_header_source VALUES ROW(1, 2);

-- query 50
-- @skip_trino=default_catalog exists only in NovaRocks.
CREATE VIEW default_catalog.default.trc_local_header_${uuid0} AS SELECT * FROM ice_rest.views_${uuid0}.local_header_source;

-- query 51
-- @skip_trino=default_catalog exists only in NovaRocks.
SELECT * FROM default_catalog.default.trc_local_header_${uuid0};

-- query 52
DROP TABLE ice_rest.views_${uuid0}.local_header_source;

-- query 53
CREATE TABLE ice_rest.views_${uuid0}.local_header_source (b integer, c integer);

-- query 54
INSERT INTO ice_rest.views_${uuid0}.local_header_source VALUES ROW(20, 30);

-- query 55
-- @skip_trino=default_catalog exists only in NovaRocks.
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT * FROM default_catalog.default.trc_local_header_${uuid0};

-- query 56
-- @skip_trino=default_catalog exists only in NovaRocks.
-- @expect_trino_error=VIEW_IS_STALE,USER_ERROR
SELECT * FROM default_catalog.default.trc_local_header_${uuid0} AS r (a, b);

-- query 57
DROP TABLE ice_rest.views_${uuid0}.local_header_source;

-- query 58
-- @skip_trino=default_catalog exists only in NovaRocks.
-- @expect_trino_error=INVALID_VIEW,USER_ERROR
SELECT * FROM default_catalog.default.trc_local_header_${uuid0};

-- query 59
-- @skip_result_check=true
CREATE SCHEMA ice_rest.saved_${uuid0};
CREATE SCHEMA ice_rest.caller_${uuid0};

-- query 60
CREATE TABLE ice_rest.saved_${uuid0}.context_source AS SELECT CAST(11 AS integer) AS v;

-- query 61
CREATE TABLE ice_rest.caller_${uuid0}.context_source AS SELECT CAST(22 AS integer) AS v;

-- query 62
-- @skip_result_check=true
USE saved_${uuid0};

-- query 63
CREATE VIEW ice_rest.saved_${uuid0}.context_view AS SELECT (SELECT max(v) FROM context_source) AS x;

-- query 64
CREATE VIEW ice_rest.saved_${uuid0}.context_exists AS SELECT v FROM context_source WHERE EXISTS (SELECT 1 FROM context_source s WHERE s.v = 11);

-- query 65
-- @skip_result_check=true
USE caller_${uuid0};

-- query 66
SELECT * FROM ice_rest.saved_${uuid0}.context_view;

-- query 67
WITH context_source(v) AS (VALUES ROW(CAST(99 AS integer))) SELECT * FROM ice_rest.saved_${uuid0}.context_view;

-- query 68
SELECT * FROM ice_rest.saved_${uuid0}.context_exists;

-- query 69
-- @skip_result_check=true
USE saved_${uuid0};

-- query 70
-- @skip_trino=default_catalog exists only in NovaRocks.
CREATE VIEW default_catalog.default.trc_local_context_${uuid0} AS SELECT (SELECT max(v) FROM context_source) AS x;

-- query 71
-- @skip_trino=default_catalog exists only in NovaRocks.
CREATE VIEW default_catalog.default.trc_local_exists_${uuid0} AS SELECT v FROM context_source WHERE EXISTS (SELECT 1 FROM context_source s WHERE s.v = 11);

-- query 72
-- @skip_result_check=true
USE caller_${uuid0};

-- query 73
-- @skip_trino=default_catalog exists only in NovaRocks.
SELECT * FROM default_catalog.default.trc_local_context_${uuid0};

-- query 74
-- @skip_trino=default_catalog exists only in NovaRocks.
WITH context_source(v) AS (VALUES ROW(CAST(99 AS integer))) SELECT * FROM default_catalog.default.trc_local_context_${uuid0};

-- query 75
-- @skip_trino=default_catalog exists only in NovaRocks.
SELECT * FROM default_catalog.default.trc_local_exists_${uuid0};

-- query 76
-- @skip_result_check=true
USE views_${uuid0};

-- query 77
CREATE VIEW ice_rest.views_${uuid0}.bounded_characters AS
SELECT CAST('aaa' AS VARCHAR(6)) AS s, ARRAY[CAST('one' AS VARCHAR(6))] AS items;

-- query 78
SELECT * FROM ice_rest.views_${uuid0}.bounded_characters;

-- query 79
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
CREATE VIEW ice_rest.views_${uuid0}.rejected_character AS SELECT CAST('aaa' AS CHAR(3)) AS s;

-- query 80
-- @expect_trino_error=TABLE_NOT_FOUND,USER_ERROR
SELECT * FROM ice_rest.views_${uuid0}.rejected_character;

-- query 81
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
CREATE OR REPLACE VIEW ice_rest.views_${uuid0}.bounded_characters AS SELECT CAST('aaa' AS CHAR(3)) AS s;

-- query 82
SELECT * FROM ice_rest.views_${uuid0}.bounded_characters;

-- query 83
-- @skip_result_check=true
USE saved_${uuid0};
CREATE VIEW ice_rest.saved_${uuid0}.caller_context_view AS
SELECT v, CURRENT_USER AS caller_user, CURRENT_CATALOG AS caller_catalog, CURRENT_SCHEMA AS caller_schema
FROM context_source;

-- query 84
-- @skip_result_check=true
USE caller_${uuid0};

-- query 85
SELECT v, caller_user = CURRENT_USER AS same_user,
       caller_catalog = CURRENT_CATALOG AS same_catalog,
       caller_schema = CURRENT_SCHEMA AS uses_caller_schema
FROM ice_rest.saved_${uuid0}.caller_context_view;

-- query 86
CREATE VIEW ice_rest.views_${uuid0}.recursive_numbers AS
WITH RECURSIVE numbers(n) AS (
    SELECT v - 10 FROM ice_rest.saved_${uuid0}.context_source
    UNION ALL
    SELECT n + 1 FROM numbers WHERE n < 4
)
SELECT n FROM numbers;

-- query 87
CREATE VIEW ice_rest.views_${uuid0}.nested_recursive_numbers AS
SELECT n FROM ice_rest.views_${uuid0}.recursive_numbers;

-- query 88
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
WITH SESSION max_recursion_depth = 2
SELECT n FROM ice_rest.views_${uuid0}.recursive_numbers;

-- query 89
WITH SESSION max_recursion_depth = 3
SELECT n FROM ice_rest.views_${uuid0}.recursive_numbers ORDER BY n;

-- query 90
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
WITH SESSION max_recursion_depth = 2
SELECT n FROM ice_rest.views_${uuid0}.nested_recursive_numbers;

-- query 91
WITH SESSION max_recursion_depth = 3
SELECT n FROM ice_rest.views_${uuid0}.nested_recursive_numbers ORDER BY n;

-- query 92
-- @skip_trino=default_catalog exists only in NovaRocks.
CREATE VIEW default_catalog.default.trc_local_recursive_${uuid0} AS
WITH RECURSIVE numbers(n) AS (
    SELECT v - 10 FROM ice_rest.saved_${uuid0}.context_source
    UNION ALL
    SELECT n + 1 FROM numbers WHERE n < 4
)
SELECT n FROM numbers;

-- query 93
-- @skip_trino=default_catalog exists only in NovaRocks.
CREATE VIEW default_catalog.default.trc_local_nested_recursive_${uuid0} AS
SELECT n FROM default_catalog.default.trc_local_recursive_${uuid0};

-- query 94
-- @skip_trino=default_catalog exists only in NovaRocks.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
WITH SESSION max_recursion_depth = 2
SELECT n FROM default_catalog.default.trc_local_recursive_${uuid0};

-- query 95
-- @skip_trino=default_catalog exists only in NovaRocks.
WITH SESSION max_recursion_depth = 3
SELECT n FROM default_catalog.default.trc_local_recursive_${uuid0} ORDER BY n;

-- query 96
-- @skip_trino=default_catalog exists only in NovaRocks.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
WITH SESSION max_recursion_depth = 2
SELECT n FROM default_catalog.default.trc_local_nested_recursive_${uuid0};

-- query 97
-- @skip_trino=default_catalog exists only in NovaRocks.
WITH SESSION max_recursion_depth = 3
SELECT n FROM default_catalog.default.trc_local_nested_recursive_${uuid0} ORDER BY n;

-- query 98
-- @skip_result_check=true
CREATE SCHEMA ice_rest_mv.views_${uuid0};
USE ice_rest_mv.views_${uuid0};

-- query 99
-- @skip_trino=Trino does not support materialized views in a REST catalog.
-- @skip_result_check=true
CREATE MATERIALIZED VIEW ice_rest_mv.views_${uuid0}.mv_with_recursive_cte AS
WITH RECURSIVE numbers(n) AS (
    SELECT v - 10 FROM ice_rest.saved_${uuid0}.context_source
    UNION ALL
    SELECT n + 1 FROM numbers WHERE n < 4
)
SELECT n FROM numbers;

CREATE MATERIALIZED VIEW ice_rest_mv.views_${uuid0}.mv_saved_recursive_view AS SELECT n FROM ice_rest.views_${uuid0}.nested_recursive_numbers;

-- query 100
-- @skip_trino=default_catalog exists only in NovaRocks.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
-- @expect_error=[sql.analyze.unsupported_expression] Materialized view definition cannot reference session view
CREATE MATERIALIZED VIEW ice_rest_mv.views_${uuid0}.mv_with_recursive_view AS
SELECT n FROM default_catalog.default.trc_local_nested_recursive_${uuid0};

-- query 101
-- @skip_result_check=true
shell: set -eu
python3 - '${iceberg_rest_mv_uri}' 'views_${uuid0}' <<'PY'
import json
import sys
from urllib.request import urlopen

rest, namespace = sys.argv[1:]
for kind in ("views", "tables"):
    with urlopen(f"{rest}/v1/namespaces/{namespace}/{kind}", timeout=20) as response:
        identifiers = json.load(response)["identifiers"]
    actual = {item["name"] for item in identifiers}
    if kind == "views":
        assert actual == {"mv_with_recursive_cte", "mv_saved_recursive_view"}, actual
    else:
        assert len(actual) == 2 and all(n.startswith("__novarocks_mv_storage_") for n in actual), actual
PY

-- query 102
-- @skip_result_check=true
SET SESSION max_recursion_depth = 2;

-- query 103
-- @skip_trino=Trino does not support materialized views in a REST catalog.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
REFRESH MATERIALIZED VIEW ice_rest_mv.views_${uuid0}.mv_with_recursive_cte;

-- query 104
-- @skip_trino=Trino does not support materialized views in a REST catalog.
-- @skip_result_check=true
SET SESSION max_recursion_depth = 3;
REFRESH MATERIALIZED VIEW ice_rest_mv.views_${uuid0}.mv_with_recursive_cte;
REFRESH MATERIALIZED VIEW ice_rest_mv.views_${uuid0}.mv_saved_recursive_view;

-- query 105
-- @skip_trino=Trino does not support materialized views in a REST catalog.
SELECT n FROM ice_rest_mv.views_${uuid0}.mv_with_recursive_cte ORDER BY n;

-- query 106
-- @skip_trino=Trino does not support materialized views in a REST catalog.
SELECT n FROM ice_rest_mv.views_${uuid0}.mv_saved_recursive_view ORDER BY n;

-- query 107
-- @skip_result_check=true
SET SESSION max_recursion_depth = 2;
SET SESSION ice_rest_mv.incremental_refresh_enabled = false;

-- query 108
-- @skip_trino=Trino does not support materialized views in a REST catalog.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
REFRESH MATERIALIZED VIEW ice_rest_mv.views_${uuid0}.mv_saved_recursive_view;

-- query 109
-- @skip_trino=Trino does not support materialized views in a REST catalog.
SELECT n FROM ice_rest_mv.views_${uuid0}.mv_saved_recursive_view ORDER BY n;

-- query 110
-- @skip_trino=Trino does not support materialized views in a REST catalog.
-- @skip_result_check=true
SET SESSION max_recursion_depth = 3;
INSERT INTO ice_rest.saved_${uuid0}.context_source VALUES 14;
REFRESH MATERIALIZED VIEW ice_rest_mv.views_${uuid0}.mv_with_recursive_cte;
REFRESH MATERIALIZED VIEW ice_rest_mv.views_${uuid0}.mv_saved_recursive_view;

-- query 111
-- @skip_trino=Trino does not support materialized views in a REST catalog.
SELECT n FROM ice_rest_mv.views_${uuid0}.mv_with_recursive_cte ORDER BY n;

-- query 112
-- @skip_trino=Trino does not support materialized views in a REST catalog.
SELECT n FROM ice_rest_mv.views_${uuid0}.mv_saved_recursive_view ORDER BY n;

-- query 113
-- @skip_result_check=true
RESET SESSION max_recursion_depth;
RESET SESSION ice_rest_mv.incremental_refresh_enabled;
DROP MATERIALIZED VIEW IF EXISTS ice_rest_mv.views_${uuid0}.mv_with_recursive_cte;
DROP MATERIALIZED VIEW IF EXISTS ice_rest_mv.views_${uuid0}.mv_saved_recursive_view;
USE ice_rest.views_${uuid0};
CREATE VIEW ice_rest.views_${uuid0}.security_contract COMMENT 'saved' AS SELECT 1 AS marker;

-- query 114
-- @result_contains=COMMENT 'saved' SECURITY DEFINER AS
-- @result_contains=SELECT 1 AS marker
-- @result_not_contains=NewOwner
SHOW CREATE VIEW security_contract;

-- query 115
CREATE VIEW IF NOT EXISTS ice_rest.views_${uuid0}.security_contract SECURITY INVOKER AS SELECT * FROM ice_rest.views_${uuid0}.missing_source;

-- query 116
-- @result_contains=COMMENT 'saved' SECURITY DEFINER AS
-- @result_contains=SELECT 1 AS marker
-- @result_not_contains=NewOwner
SHOW CREATE VIEW security_contract;

-- query 117
CREATE OR REPLACE VIEW ice_rest.views_${uuid0}.security_contract COMMENT 'saved' SECURITY INVOKER AS SELECT 2 AS marker;

-- query 118
-- @result_contains=COMMENT 'saved' SECURITY INVOKER AS
-- @result_contains=SELECT 2 AS marker
-- @result_not_contains=NewOwner
SHOW CREATE VIEW security_contract;

-- query 119
CREATE OR REPLACE VIEW ice_rest.views_${uuid0}.security_contract COMMENT 'saved' SECURITY DEFINER AS SELECT 3 AS marker;

-- query 120
-- @result_contains=COMMENT 'saved' SECURITY DEFINER AS
-- @result_contains=SELECT 3 AS marker
-- @result_not_contains=NewOwner
SHOW CREATE VIEW security_contract;

-- query 121
-- @skip_result_check=true
ALTER VIEW security_contract SET AUTHORIZATION USER NewOwner;

-- query 122
-- @result_contains=COMMENT 'saved' SECURITY DEFINER AS
-- @result_contains=SELECT 3 AS marker
-- @result_not_contains=NewOwner
SHOW CREATE VIEW security_contract;

-- query 123
SELECT marker FROM ice_rest.views_${uuid0}.security_contract;

-- query 124
-- @skip_trino=default_catalog exists only in NovaRocks.
CREATE VIEW default_catalog.default.trc_local_security_${uuid0} COMMENT 'saved' AS SELECT 1 AS marker;

-- query 125
-- @skip_trino=default_catalog exists only in NovaRocks.
-- @result_contains=COMMENT 'saved' SECURITY DEFINER AS
-- @result_contains=SELECT 1 AS marker
-- @result_not_contains=NewOwner
SHOW CREATE VIEW default_catalog.default.trc_local_security_${uuid0};

-- query 126
-- @skip_trino=default_catalog exists only in NovaRocks.
CREATE VIEW IF NOT EXISTS default_catalog.default.trc_local_security_${uuid0} SECURITY INVOKER AS SELECT * FROM ice_rest.views_${uuid0}.missing_source;

-- query 127
-- @skip_trino=default_catalog exists only in NovaRocks.
-- @result_contains=COMMENT 'saved' SECURITY DEFINER AS
-- @result_contains=SELECT 1 AS marker
-- @result_not_contains=NewOwner
SHOW CREATE VIEW default_catalog.default.trc_local_security_${uuid0};

-- query 128
-- @skip_trino=default_catalog exists only in NovaRocks.
CREATE OR REPLACE VIEW default_catalog.default.trc_local_security_${uuid0} COMMENT 'saved' SECURITY INVOKER AS SELECT 2 AS marker;

-- query 129
-- @skip_trino=default_catalog exists only in NovaRocks.
-- @result_contains=COMMENT 'saved' SECURITY INVOKER AS
-- @result_contains=SELECT 2 AS marker
-- @result_not_contains=NewOwner
SHOW CREATE VIEW default_catalog.default.trc_local_security_${uuid0};

-- query 130
-- @skip_trino=default_catalog exists only in NovaRocks.
CREATE OR REPLACE VIEW default_catalog.default.trc_local_security_${uuid0} COMMENT 'saved' SECURITY DEFINER AS SELECT 3 AS marker;

-- query 131
-- @skip_trino=default_catalog exists only in NovaRocks.
-- @result_contains=COMMENT 'saved' SECURITY DEFINER AS
-- @result_contains=SELECT 3 AS marker
-- @result_not_contains=NewOwner
SHOW CREATE VIEW default_catalog.default.trc_local_security_${uuid0};

-- query 132
-- @skip_trino=default_catalog exists only in NovaRocks.
-- @skip_result_check=true
ALTER VIEW default_catalog.default.trc_local_security_${uuid0} SET AUTHORIZATION USER NewOwner;

-- query 133
-- @skip_trino=default_catalog exists only in NovaRocks.
-- @result_contains=COMMENT 'saved' SECURITY DEFINER AS
-- @result_contains=SELECT 3 AS marker
-- @result_not_contains=NewOwner
SHOW CREATE VIEW default_catalog.default.trc_local_security_${uuid0};

-- query 134
-- @skip_trino=default_catalog exists only in NovaRocks.
SELECT marker FROM default_catalog.default.trc_local_security_${uuid0};

-- query 135
CREATE VIEW ice_rest.views_${uuid0}.row_elements SECURITY INVOKER AS
SELECT pos, x IS NULL AS missing
FROM (VALUES (CAST(ARRAY[ROW(7), ROW(NULL), NULL] AS ARRAY(ROW(n INTEGER))))) t(a)
CROSS JOIN UNNEST(a) WITH ORDINALITY AS u(x,pos);

-- query 136
CREATE VIEW ice_rest.views_${uuid0}.row_reader SECURITY INVOKER AS
SELECT * FROM ice_rest.views_${uuid0}.row_elements;

-- query 137
SELECT * FROM ice_rest.views_${uuid0}.row_reader ORDER BY pos;

-- query 138
CREATE OR REPLACE VIEW ice_rest.views_${uuid0}.row_elements SECURITY INVOKER AS
SELECT pos, x IS NULL AS missing
FROM (VALUES (CAST(ARRAY[ROW(7), ROW(NULL), NULL] AS ARRAY(ROW(n INTEGER))))) t(a)
CROSS JOIN UNNEST(transform(a, e -> ROW(e))) WITH ORDINALITY AS u(x,pos);

-- query 139
SELECT pos,missing FROM ice_rest.views_${uuid0}.row_elements ORDER BY pos;

-- query 140
SELECT * FROM ice_rest.views_${uuid0}.row_reader ORDER BY pos;

-- query 141
-- @cleanup=true
-- @skip_result_check=true
DROP VIEW IF EXISTS ice_rest.views_${uuid0}.row_reader;
DROP VIEW IF EXISTS ice_rest.views_${uuid0}.row_elements;
DROP VIEW IF EXISTS ice_rest.views_${uuid0}.security_contract;
DROP VIEW IF EXISTS default_catalog.default.trc_local_security_${uuid0};
DROP MATERIALIZED VIEW IF EXISTS ice_rest_mv.views_${uuid0}.mv_with_recursive_view;
DROP MATERIALIZED VIEW IF EXISTS ice_rest_mv.views_${uuid0}.mv_with_recursive_cte;
DROP VIEW IF EXISTS default_catalog.default.trc_local_nested_recursive_${uuid0};
DROP VIEW IF EXISTS default_catalog.default.trc_local_recursive_${uuid0};
DROP VIEW IF EXISTS ice_rest.views_${uuid0}.nested_recursive_numbers;
DROP VIEW IF EXISTS ice_rest.views_${uuid0}.recursive_numbers;
DROP VIEW IF EXISTS ice_rest.views_${uuid0}.bounded_characters;
DROP VIEW IF EXISTS ice_rest.views_${uuid0}.header_view;
DROP VIEW IF EXISTS ice_rest.views_${uuid0}.type_bigint;
DROP VIEW IF EXISTS ice_rest.views_${uuid0}.type_integer;
DROP VIEW IF EXISTS ice_rest.views_${uuid0}.self_new;
DROP VIEW IF EXISTS ice_rest.views_${uuid0}.self_existing;
DROP VIEW IF EXISTS ice_rest.views_${uuid0}.indirect_a;
DROP VIEW IF EXISTS ice_rest.views_${uuid0}.indirect_b;
DROP VIEW IF EXISTS ice_rest.views_${uuid0}.values_body;
DROP VIEW IF EXISTS ice_rest.views_${uuid0}.set_body;
DROP VIEW IF EXISTS ice_rest.views_${uuid0}.depth_1;
DROP VIEW IF EXISTS ice_rest.views_${uuid0}.depth_2;
DROP VIEW IF EXISTS ice_rest.views_${uuid0}.depth_3;
DROP VIEW IF EXISTS ice_rest.views_${uuid0}.depth_4;
DROP VIEW IF EXISTS ice_rest.views_${uuid0}.depth_5;
DROP VIEW IF EXISTS ice_rest.views_${uuid0}.depth_6;
DROP VIEW IF EXISTS ice_rest.views_${uuid0}.depth_7;
DROP VIEW IF EXISTS default_catalog.default.trc_local_header_${uuid0};
DROP VIEW IF EXISTS ice_rest.saved_${uuid0}.caller_context_view;
DROP VIEW IF EXISTS ice_rest.saved_${uuid0}.context_view;
DROP VIEW IF EXISTS ice_rest.saved_${uuid0}.context_exists;
DROP VIEW IF EXISTS default_catalog.default.trc_local_context_${uuid0};
DROP VIEW IF EXISTS default_catalog.default.trc_local_exists_${uuid0};
DROP TABLE IF EXISTS ice_rest.views_${uuid0}.header_source;
DROP TABLE IF EXISTS ice_rest.views_${uuid0}.type_source;
DROP TABLE IF EXISTS ice_rest.views_${uuid0}.local_header_source;
DROP TABLE IF EXISTS ice_rest.saved_${uuid0}.context_source;
DROP TABLE IF EXISTS ice_rest.caller_${uuid0}.context_source;
DROP SCHEMA IF EXISTS ice_rest.saved_${uuid0};
DROP SCHEMA IF EXISTS ice_rest.caller_${uuid0};

-- query 142
-- @cleanup=true
-- @skip_result_check=true

USE ice_rest.${case_db};
DROP SCHEMA IF EXISTS ice_rest.views_${uuid0};
DROP SCHEMA IF EXISTS ice_rest_mv.views_${uuid0};
