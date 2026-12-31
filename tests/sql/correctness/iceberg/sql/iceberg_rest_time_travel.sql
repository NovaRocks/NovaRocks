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
-- Validate FOR VERSION AS OF '<ref>' time-travel against a REST catalog
-- table. Uses branch names (not snapshot ids) so the recorded result is
-- deterministic across runs.

-- query 1
-- @skip_result_check=true
CREATE SCHEMA ice_rest.iceberg_rest_tt_db_${uuid0};

-- query 2
-- @skip_result_check=true
CREATE TABLE ice_rest.iceberg_rest_tt_db_${uuid0}.t_tt_${uuid0} (id INT, v INT);

-- query 3
-- @skip_result_check=true
INSERT INTO ice_rest.iceberg_rest_tt_db_${uuid0}.t_tt_${uuid0} VALUES ROW(1, 10), ROW(2, 20);

-- query 4
-- @skip_trino=Trino cannot create Iceberg branches.
-- @skip_result_check=true
-- Pin the current state under a backup branch.
CREATE BRANCH backup IN TABLE ice_rest.iceberg_rest_tt_db_${uuid0}.t_tt_${uuid0};

-- query 5
-- @skip_result_check=true
-- Advance main with a third row.
INSERT INTO ice_rest.iceberg_rest_tt_db_${uuid0}.t_tt_${uuid0} VALUES ROW(3, 30);

-- query 6
-- Default SELECT sees latest main: 3 rows.
SELECT id, v
  FROM ice_rest.iceberg_rest_tt_db_${uuid0}.t_tt_${uuid0}
  ORDER BY id;

-- query 7
-- FOR VERSION AS OF 'main': 3 rows.
SELECT id, v
  FROM ice_rest.iceberg_rest_tt_db_${uuid0}.t_tt_${uuid0}
  FOR VERSION AS OF 'main' ORDER BY id;

-- query 8
-- @skip_trino=The branch or tag exists only in NovaRocks.
-- FOR VERSION AS OF 'backup': only the pre-third-row state (2 rows).
SELECT id, v
  FROM ice_rest.iceberg_rest_tt_db_${uuid0}.t_tt_${uuid0}
  FOR VERSION AS OF 'backup' ORDER BY id;

-- query 9
-- @skip_trino=The branch or tag exists only in NovaRocks.
-- Cross-ref join: main (3 rows) LEFT JOIN backup (2 rows) on id.
SELECT
  m.id AS main_id, m.v AS main_v,
  b.id AS bak_id, b.v AS bak_v
  FROM ice_rest.iceberg_rest_tt_db_${uuid0}.t_tt_${uuid0}
       FOR VERSION AS OF 'main' m
  LEFT JOIN ice_rest.iceberg_rest_tt_db_${uuid0}.t_tt_${uuid0}
       FOR VERSION AS OF 'backup' b
    ON m.id = b.id
  ORDER BY m.id;

-- query 10
-- @skip_result_check=true
PREPARE tt_prepared FROM SELECT id, v FROM ice_rest.iceberg_rest_tt_db_${uuid0}.t_tt_${uuid0} FOR VERSION AS OF ? ORDER BY id;

-- query 11
-- @skip_trino=The branch or tag exists only in NovaRocks.
EXECUTE tt_prepared USING 'backup';

-- query 12
EXECUTE tt_prepared USING 'main';

-- query 13
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
DESCRIBE OUTPUT tt_prepared;

-- query 14
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
DESCRIBE INPUT tt_prepared;

-- query 15
-- @skip_result_check=true
DEALLOCATE PREPARE tt_prepared;

-- query 16
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' iceberg_rest_tt_db_${uuid0} t_tt_${uuid0} register-history clocked 1704038280000 1704038340000 1704038460000
python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' iceberg_rest_tt_db_${uuid0} t_tt_${uuid0} register-history tied 1704038400000 1704038400000 1704038399999

-- query 17
-- @skip_result_check=true
SET TIME ZONE 'Asia/Shanghai';

-- query 18
-- @result_contains=CLOCK_OK
SELECT IF(
  (SELECT count(*) FROM ice_rest.iceberg_rest_tt_db_${uuid0}.clocked FOR TIMESTAMP AS OF DATE '2024-01-01')=2 AND
  (SELECT count(*) FROM ice_rest.iceberg_rest_tt_db_${uuid0}.clocked FOR TIMESTAMP AS OF CAST('2024-01-01 00:00:00' AS TIMESTAMP))=2 AND
  (SELECT count(*) FROM ice_rest.iceberg_rest_tt_db_${uuid0}.clocked FOR TIMESTAMP AS OF TIMESTAMP '2023-12-31 16:00:00 UTC')=2,
  'CLOCK_OK','wrong snapshot');

-- query 19
-- @skip_result_check=true
SET TIME ZONE 'UTC';

-- query 20
-- @result_contains=CLOCK_OK
SELECT IF(
  (SELECT count(*) FROM ice_rest.iceberg_rest_tt_db_${uuid0}.clocked FOR TIMESTAMP AS OF DATE '2024-01-01')=3 AND
  (SELECT count(*) FROM ice_rest.iceberg_rest_tt_db_${uuid0}.clocked FOR TIMESTAMP AS OF CAST('2024-01-01 00:00:00' AS TIMESTAMP))=3 AND
  (SELECT count(*) FROM ice_rest.iceberg_rest_tt_db_${uuid0}.clocked FOR TIMESTAMP AS OF TIMESTAMP '2023-12-31 16:00:00 UTC')=2,
  'CLOCK_OK','wrong snapshot');

-- query 21
-- @skip_result_check=true
PREPARE at_time FROM SELECT IF(count(*)=2,'BOUND_OK','bad clock') FROM ice_rest.iceberg_rest_tt_db_${uuid0}.clocked
FOR TIMESTAMP AS OF (? - INTERVAL '1' MINUTE);

-- query 22
-- @result_contains=BOUND_OK
EXECUTE at_time USING TIMESTAMP '2023-12-31 16:01:00 UTC';

-- query 23
-- @skip_result_check=true
DEALLOCATE PREPARE at_time;

-- query 24
-- @result_contains=ORDER_OK
SELECT IF(
  (SELECT count(*) FROM ice_rest.iceberg_rest_tt_db_${uuid0}.tied FOR TIMESTAMP AS OF TIMESTAMP '2023-12-31 16:00:00 UTC')=0 AND
  (SELECT count(*) FROM ice_rest.iceberg_rest_tt_db_${uuid0}.tied FOR TIMESTAMP AS OF TIMESTAMP '2023-12-31 15:59:59.999999 UTC')=3,
  'ORDER_OK','wrong switch');

-- query 25
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
SELECT * FROM ice_rest.iceberg_rest_tt_db_${uuid0}.clocked FOR TIMESTAMP AS OF CAST(NULL AS TIMESTAMP);

-- query 26
-- @expect_trino_error=INVALID_ARGUMENTS,USER_ERROR
SELECT * FROM ice_rest.iceberg_rest_tt_db_${uuid0}.clocked FOR TIMESTAMP AS OF TIMESTAMP '2999-01-01 00:00:00 UTC';

-- query 27
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT * FROM ice_rest.iceberg_rest_tt_db_${uuid0}.clocked FOR TIMESTAMP AS OF TRUE;

-- query 28
-- @result_contains=ICEBERG_TABLE_CHANGED
shell: set -eu
python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' iceberg_rest_tt_db_${uuid0} tied drop
python3 "${NOVAROCKS_WORKSPACE_ROOT:-.}/tests/sql/fixtures/iceberg_table.py" '${iceberg_rest_uri}' iceberg_rest_tt_db_${uuid0} clocked drop

-- query 29
-- @skip_result_check=true
SET TIME ZONE LOCAL;

-- query 30
-- @skip_trino=Trino cannot create Iceberg branches.
-- @skip_result_check=true
DROP BRANCH backup IN TABLE ice_rest.iceberg_rest_tt_db_${uuid0}.t_tt_${uuid0};

-- query 31
-- @skip_result_check=true
DROP TABLE ice_rest.iceberg_rest_tt_db_${uuid0}.t_tt_${uuid0};

-- query 32
-- @skip_result_check=true
DROP SCHEMA ice_rest.iceberg_rest_tt_db_${uuid0};
