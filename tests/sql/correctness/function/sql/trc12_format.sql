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
SELECT format('%s', 7), format('%2$s %03d %<d %s %%', 7, 'A'),
       format('%b/%s', NULL, NULL), TRY(format('%d', '7'));

-- query 2
SELECT id, TRY(format(pattern, n, label)) AS rendered
FROM (VALUES (1, '%2$s-%03d', 7, 'A'), (2, '%d %<x', 26, 'B'),
             (3, '%q', 3, 'C'), (4, NULL, 4, 'D'), (5, '%d %2$S', NULL, 'last'))
     AS t(id, pattern, n, label)
ORDER BY id;

-- query 3
SELECT format('%d/%d/%<x', count(*), sum(n)) FROM (VALUES 10, 5) AS t(n);

-- query 4
SELECT TRY(format('%s', 'unused', 1 / 0)), format(CAST(NULL AS VARCHAR), 1 / 0),
       IF(FALSE, format('%q', 1), 'ok'), TRY(format('%s %d', 1));

-- query 5
SELECT format('%,d | %+.2f | %04x', 12345, DECIMAL '1.235', SMALLINT '10'),
       format('%S/%B/%s', 'hello', TRUE, DECIMAL '12.00');

-- query 6
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT format('%s %d', 7);

-- query 7
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT format('%d', DECIMAL '7.0');

-- query 8
-- @expect_trino_error=TYPE_MISMATCH,USER_ERROR
SELECT TRY(format(7, 'text'));

-- query 9
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT TRY(format('%s', 'ok', ARRAY[1]));

-- query 10
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
SELECT format('%s');

-- query 11
-- @expect_trino_error=INVALID_FUNCTION_ARGUMENT,USER_ERROR
SELECT format('%q', 7);
