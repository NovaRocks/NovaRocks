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
-- Required typed session values, bounded evaluation and retired syntax.
-- Expected rules come from fixed Trino source and approved NovaRocks differences.

-- query 1
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION trc_unknown_property = 1;

-- query 2
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION query_timeout = 1;

-- query 3
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION enable_dynamic_filtering = 'true';

-- query 4
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION enable_dynamic_filtering = 1;

-- query 5
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION task_concurrency = '4';

-- query 6
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION task_concurrency = 8.5;

-- query 7
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION task_concurrency = 2147483648;

-- query 8
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION task_concurrency = 2e0;

-- query 9
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION task_concurrency = NULL;

-- query 10
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION task_concurrency = (SELECT 1);

-- query 11
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION task_concurrency = DEFAULT;

-- query 12
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION enable_dynamic_filtering = off;

-- query 13
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION novarocks_global_runtime_filter_build_max_size = -1;

-- query 14
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION autocommit = true;

-- query 15
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION catalog = 'x';

-- query 16
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION time_zone = 'UTC';

-- query 17
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION autocommit = 1;

-- query 18
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
SET PASSWORD = 'x';

-- query 19
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
SET ROLE = admin;

-- query 20
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION max_recursion_depth = 0;

-- query 21
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION query_max_memory_per_node = 0;

-- query 22
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION query_max_memory_per_node = '-1B';

-- query 23
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
SET SESSION enable_dynamic_filtering = on;

-- query 24
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
SET GLOBAL task_concurrency = 1;

-- query 25
-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR
SET GLOBAL trc_unknown_property = 1;

-- query 26
SET SESSION task_concurrency = 2 + 2;

-- query 27
SET SESSION task_concurrency = CAST(4 AS tinyint);

-- query 28
SET SESSION novarocks_global_runtime_filter_probe_min_selectivity = 1;

-- query 29
SET SESSION novarocks_global_runtime_filter_probe_min_selectivity = CAST(1 AS bigint);

-- query 30
SET SESSION enable_dynamic_filtering = CAST('true' AS boolean);

-- query 31
SET SESSION enable_dynamic_filtering = NOT false;

-- query 32
SET SESSION novarocks_sql_mode = concat('3', '2');

-- query 33
SET SESSION query_max_memory_per_node = '1073741824B';

-- query 34
SET SESSION max_recursion_depth = 10;

-- query 35
-- Disable optional folding; every following SET still requires the original compiled constant evaluator.
SET SESSION novarocks_disable_optimizer_rules = 'FoldConstant';

-- query 36
SET SESSION task_concurrency = 2 + 2;

-- query 37
SET SESSION novarocks_sql_mode = concat('3', '2');

-- query 38
SET SESSION task_concurrency = CASE WHEN true THEN 4 ELSE 1 / 0 END;

-- query 39
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION task_concurrency = CASE WHEN false THEN 4 ELSE 1 / 0 END;

-- query 40
SET SESSION enable_dynamic_filtering = false AND (1 / 0 = 1);

-- query 41
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION enable_dynamic_filtering = true AND (1 / 0 = 1);

-- query 42
SET SESSION enable_dynamic_filtering = true OR (1 / 0 = 1);

-- query 43
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION enable_dynamic_filtering = false OR (1 / 0 = 1);

-- query 44
SET SESSION task_concurrency = COALESCE(4, 1 / 0);

-- query 45
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION task_concurrency = COALESCE(CAST(NULL AS integer), 1 / 0);

-- query 46
SET SESSION novarocks_disable_optimizer_rules = '';

-- query 47
SET SESSION max_recursion_depth = 2;

-- query 48
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
WITH RECURSIVE numbers(n) AS (
    SELECT 1
    UNION ALL
    SELECT n + 1 FROM numbers WHERE n < 10
)
SELECT n FROM numbers ORDER BY n;

-- query 49
-- The statement override leaves the connection depth unchanged.
WITH SESSION max_recursion_depth = 4 WITH RECURSIVE numbers(n) AS (
    SELECT 1
    UNION ALL
    SELECT n + 1 FROM numbers WHERE n < 5
)
SELECT n FROM numbers ORDER BY n;

-- query 50
SET SESSION max_recursion_depth = 5;

-- query 51
WITH RECURSIVE numbers(n) AS (
    SELECT 1
    UNION ALL
    SELECT n + 1 FROM numbers WHERE n < 6
)
SELECT n FROM numbers ORDER BY n;

-- query 52
WITH SESSION query_max_memory_per_node = '1073741824B' SELECT 1;

-- query 53
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION decimal_overflow_to_double = true;

-- query 54
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
RESET SESSION decimal_overflow_to_double;

-- query 55
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
WITH SESSION decimal_overflow_to_double = true SELECT 1;

-- query 56
SET SESSION novarocks_disable_optimizer_rules = 'FoldConstant';

-- query 57
SET SESSION max_recursion_depth = CAST(regexp_count('aba', 'a') AS INTEGER);

-- query 58
WITH RECURSIVE numbers(n) AS (
    SELECT 1
    UNION ALL
    SELECT n + 1 FROM numbers WHERE n < 3
)
SELECT n FROM numbers ORDER BY n;

-- query 59
SET SESSION novarocks_disable_optimizer_rules = '';

-- query 60
SET SESSION query_max_memory_per_node = '0B';

-- query 61
-- @expect_update_count=NULL
RESET SESSION query_max_memory_per_node;

-- query 62
-- @skip_result_check=true
-- @result_contains=enable_dynamic_filtering
-- @result_contains=Enable dynamic filtering for joins
SHOW SESSION LIKE 'enable!_dynamic!_filtering' ESCAPE '!';

-- query 63
SET SESSION max_recursion_depth = 2;

-- query 64
-- The current recursion contract rejects overflow at the session depth.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
WITH RECURSIVE numbers(n) AS (
    SELECT 1
    UNION ALL
    SELECT n + 1 FROM numbers WHERE n < 5
)
SELECT n FROM numbers ORDER BY n;

-- query 65
-- A retired SET_VAR comment leaves the session depth at 2.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
WITH RECURSIVE numbers(n) AS (
    SELECT 1
    UNION ALL
    SELECT n + 1 FROM numbers WHERE n < 5
)
SELECT /*+ SET_VAR(max_recursion_depth = 4) */ n FROM numbers ORDER BY n;

-- query 66
-- The Trino statement override lets the same recursion finish.
WITH SESSION max_recursion_depth = 4 WITH RECURSIVE numbers(n) AS (
    SELECT 1
    UNION ALL
    SELECT n + 1 FROM numbers WHERE n < 5
)
SELECT n FROM numbers ORDER BY n;

-- query 67
-- The next statement still observes the original session limit.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
WITH RECURSIVE numbers(n) AS (
    SELECT 1
    UNION ALL
    SELECT n + 1 FROM numbers WHERE n < 5
)
SELECT n FROM numbers ORDER BY n;

-- query 68
SET SESSION query_max_memory = '1GB';

-- query 69
SET SESSION query_max_total_memory = '2GB';

-- query 70
-- @skip_result_check=true
-- @result_contains=enable_dynamic_filtering
-- @result_not_contains=query_max_memory
-- @result_not_contains=query_max_total_memory
SHOW SESSION;

-- query 71
WITH SESSION query_max_memory = '2GB', query_max_total_memory = '1GB' SELECT 73;

-- query 72
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION query_max_memory = 1;

-- query 73
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION query_max_total_memory = '-1B';

-- query 74
-- @expect_update_count=NULL
RESET SESSION query_max_memory;

-- query 75
-- @expect_update_count=NULL
RESET SESSION query_max_total_memory;

-- query 76
-- @skip_result_check=true
-- @result_contains=query_priority	1	1	integer
SHOW SESSION LIKE 'query!_priority' ESCAPE '!';

-- query 77
SET SESSION query_priority = 1;

-- query 78
WITH SESSION query_priority = 1 SELECT 78;

-- query 79
SET SESSION query_priority = 0;

-- query 80
-- @skip_result_check=true
-- @result_contains=query_priority	0	1	integer
SHOW SESSION LIKE 'query!_priority' ESCAPE '!';

-- query 81
-- @expect_update_count=NULL
RESET SESSION query_priority;

-- query 82
-- @skip_result_check=true
-- @result_contains=query_priority	1	1	integer
SHOW SESSION LIKE 'query!_priority' ESCAPE '!';

-- query 83
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
WITH SESSION query_priority = 2147483648 SELECT 1;

-- query 84
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION task_concurrency = 3;

-- query 85
SET SESSION task_concurrency = 4;

-- query 86
-- @skip_result_check=true
-- @result_contains=task_concurrency	4		integer
SHOW SESSION LIKE 'task!_concurrency' ESCAPE '!';

-- query 87
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION max_drivers_per_task = 0;

-- query 88
SET SESSION max_drivers_per_task = 3;

-- query 89
-- @skip_result_check=true
-- @result_contains=max_drivers_per_task	3		integer
SHOW SESSION LIKE 'max!_drivers!_per!_task' ESCAPE '!';

-- query 90
-- @expect_update_count=NULL
RESET SESSION task_concurrency;

-- query 91
-- @expect_update_count=NULL
RESET SESSION max_drivers_per_task;

-- query 92
-- @skip_result_check=true
-- @result_contains=task_concurrency			integer
SHOW SESSION LIKE 'task!_concurrency' ESCAPE '!';

-- query 93
-- @skip_result_check=true
-- @result_contains=max_drivers_per_task			integer
SHOW SESSION LIKE 'max!_drivers!_per!_task' ESCAPE '!';

-- query 94
-- @skip_result_check=true
-- @result_not_contains=use_partial_topn
SHOW SESSION LIKE 'use!_partial!_topn' ESCAPE '!';

-- query 95
SET SESSION use_partial_topn = false;

-- query 96
-- @skip_result_check=true
-- @result_not_contains=use_partial_topn
SHOW SESSION LIKE 'use!_partial!_topn' ESCAPE '!';

-- query 97
-- @expect_update_count=NULL
RESET SESSION use_partial_topn;

-- query 98
-- @skip_result_check=true
-- @result_not_contains=use_partial_topn
SHOW SESSION LIKE 'use!_partial!_topn' ESCAPE '!';

-- query 99
-- @skip_result_check=true
-- @result_contains=skip_redundant_sort	true	true	boolean
SHOW SESSION LIKE 'skip!_redundant!_sort' ESCAPE '!';

-- query 100
SET SESSION skip_redundant_sort = false;

-- query 101
-- @skip_result_check=true
-- @result_contains=skip_redundant_sort	false	true	boolean
SHOW SESSION LIKE 'skip!_redundant!_sort' ESCAPE '!';

-- query 102
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION skip_redundant_sort = 1;

-- query 103
-- The statement value ends with its statement.
WITH SESSION skip_redundant_sort = true SELECT 103;

-- query 104
-- @skip_result_check=true
-- @result_contains=skip_redundant_sort	false	true	boolean
SHOW SESSION LIKE 'skip!_redundant!_sort' ESCAPE '!';

-- query 105
-- @expect_update_count=NULL
RESET SESSION skip_redundant_sort;

-- query 106
-- @skip_result_check=true
-- @result_contains=skip_redundant_sort	true	true	boolean
SHOW SESSION LIKE 'skip!_redundant!_sort' ESCAPE '!';

-- query 107
-- @skip_result_check=true
-- @result_contains=distributed_sort	true	true	boolean
SHOW SESSION LIKE 'distributed!_sort' ESCAPE '!';

-- query 108
SET SESSION distributed_sort = false;

-- query 109
-- @skip_result_check=true
-- @result_contains=distributed_sort	false	true	boolean
SHOW SESSION LIKE 'distributed!_sort' ESCAPE '!';

-- query 110
-- @expect_trino_error=INVALID_SESSION_PROPERTY,USER_ERROR
SET SESSION distributed_sort = 1;

-- query 111
-- The statement value ends with its statement.
WITH SESSION distributed_sort = true SELECT 111;

-- query 112
-- @skip_result_check=true
-- @result_contains=distributed_sort	false	true	boolean
SHOW SESSION LIKE 'distributed!_sort' ESCAPE '!';

-- query 113
-- @expect_update_count=NULL
RESET SESSION distributed_sort;

-- query 114
-- @skip_result_check=true
-- @result_contains=distributed_sort	true	true	boolean
SHOW SESSION LIKE 'distributed!_sort' ESCAPE '!';
