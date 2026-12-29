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

-- Hidden scalars stay private. Unknown calls check ordinary arguments before
-- reporting the missing function, without resolving an untyped lambda body.

-- query 1
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT assert_true(TRUE);

-- query 2
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT assert_true(FALSE, 'internal check');

-- query 3
-- @non_trino=Trino refuses this with FUNCTION_NOT_FOUND.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
-- @statement_stats=nodes=0
SELECT assert_true(TRUE) OVER ();

-- query 4
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT assert_true(missing_col, x -> x);

-- query 5
-- @expect_trino_error=COLUMN_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT not_registered(missing_col, x -> x);

-- query 6
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
-- @statement_stats=nodes=0
SELECT not_registered(ARRAY[1], x -> missing_body);
