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

-- Migrated from dev/test/sql/test_cte/T/test_recursive_cte
-- @sequential=true
-- Recursive CTE static unrolling is sensitive to suite-wide concurrent CTE
-- planning against the same standalone-server; keep this case isolated.
-- Test Objective:
-- 1. Basic recursive CTE: org hierarchy traversal with path concatenation.
-- 2. Recursive CTE with explicit column names in header.
-- 3. Recursive CTE generating numeric sequences within the default depth.
-- 4. Multiple recursive CTEs in one WITH clause.
-- 5. Recursive CTE with JOIN in outer query.
-- 6. Recursive CTE with aggregation in final query.
-- 7. Recursive CTE with WHERE in recursive part (level limit).
-- 8. Mixed UNION quantifiers are rejected during shape admission.
-- 9. A nonempty probe fails even when DISTINCT would remove its rows.
-- 10. Fibonacci with the default depth.
-- 11. Fibonacci with an explicit statement depth.
-- 12. Manager chain traversal (upward walk).
-- 13. Error case: recursive reference in non-recursive anchor → error.
-- 14. Non-recursive CTE with RECURSIVE keyword (no UNION) → returns result normally.
-- 15. Mixed: non-recursive const CTE + recursive manager_chain CTE.
-- 16. Every definition in a WITH RECURSIVE list needs column names.
-- 17. A recursive reference inside a CORRESPONDING operation is rejected.

-- query 1
-- @skip_result_check=true
DROP TABLE IF EXISTS ${case_db}.employees;
CREATE TABLE ${case_db}.employees (
  "employee_id" INTEGER,
  "name" varchar(100),
  "manager_id" INTEGER,
  "title" varchar(50)
) WITH (format_version = 3);
INSERT INTO ${case_db}.employees VALUES
ROW(1, 'Alicia', NULL, 'CEO'),
ROW(2, 'Bob', 1, 'CTO'),
ROW(3, 'Carol', 1, 'CFO'),
ROW(4, 'David', 2, 'VP of Engineering'),
ROW(5, 'Eve', 2, 'VP of Research'),
ROW(6, 'Frank', 3, 'VP of Finance'),
ROW(7, 'Grace', 4, 'Engineering Manager'),
ROW(8, 'Heidi', 4, 'Tech Lead'),
ROW(9, 'Ivan', 5, 'Research Manager'),
ROW(10, 'Judy', 7, 'Senior Engineer'),
ROW(11, 'Kevin', 6, 'Finance Manager'),
ROW(12, 'Laura', 6, 'Accountant'),
ROW(13, 'Mike', 8, 'Senior Engineer'),
ROW(14, 'Nancy', 8, 'Engineer'),
ROW(15, 'Oscar', 7, 'Software Engineer'),
ROW(16, 'Peter', 7, 'QA Engineer'),
ROW(17, 'Quinn', 9, 'Research Scientist'),
ROW(18, 'Rachel', 9, 'Data Scientist'),
ROW(19, 'Steve', 11, 'Financial Analyst'),
ROW(20, 'Tina', 13, 'Engineer'),
ROW(21, 'Uma', 13, 'Junior Engineer'),
ROW(22, 'Victor', 15, 'Junior Developer'),
ROW(23, 'Wendy', 17, 'Research Associate'),
ROW(24, 'Xavier', 18, 'ML Engineer'),
ROW(25, 'Yolanda', 14, 'Junior Engineer');

-- query 2
-- @order_sensitive=true
-- Basic recursive CTE: org hierarchy with path, ordered by employee_id
WITH RECURSIVE org_hierarchy(employee_id, name, manager_id, title, "level", path) AS (
    SELECT employee_id, name, manager_id, title, cast(1 as bigint), CAST(name AS varchar)
    FROM ${case_db}.employees
    WHERE manager_id IS NULL
    UNION ALL
    SELECT e.employee_id, e.name, e.manager_id, e.title, oh."level" + 1, CONCAT(oh.path, ' -> ', e.name)
    FROM ${case_db}.employees e
    INNER JOIN org_hierarchy oh ON e.manager_id = oh.employee_id
)
SELECT  employee_id, name, title, "level", path
FROM org_hierarchy
ORDER BY employee_id;

-- query 3
-- @order_sensitive=true
-- Recursive CTE with explicit column names in header; same hierarchy, same result
WITH RECURSIVE org_hierarchy(emp_id, emp_name, mgr_id, emp_title, emp_level, emp_path) AS (
    SELECT employee_id, name, manager_id, title, cast(1 as bigint), CAST(name AS varchar)
    FROM ${case_db}.employees
    WHERE manager_id IS NULL
    UNION ALL
    SELECT e.employee_id, e.name, e.manager_id, e.title, oh.emp_level + 1, CONCAT(oh.emp_path, ' -> ', e.name)
    FROM ${case_db}.employees e
    INNER JOIN org_hierarchy oh ON e.manager_id = oh.emp_id
)
SELECT  emp_id, emp_name, emp_title, emp_level, emp_path
FROM org_hierarchy
ORDER BY emp_id;

-- query 4
-- @order_sensitive=true
-- The final recursive application is empty after the sequence reaches ten.
WITH RECURSIVE numbers(n, square, cc) AS (
    SELECT cast(1 as bigint), cast(1 as bigint), cast(1 as bigint)
    UNION ALL
    SELECT n + 1, (n + 1) * (n + 1), (n + 1) * (n + 1) * (n + 1)
    FROM numbers
    WHERE n < 10
)
SELECT  n, square, cc
FROM numbers
ORDER BY n;

-- query 5
-- @order_sensitive=true
-- The two recursive CTEs converge independently.
WITH RECURSIVE
cte1(n) AS (
    SELECT cast(1 as bigint)
    UNION ALL
    SELECT n + 1 FROM cte1 WHERE n < 5
),
cte2(n) AS (
    SELECT cast(10 as bigint)
    UNION ALL
    SELECT n + 1 FROM cte2 WHERE n < 15
)
SELECT  'cte1' AS source, n FROM cte1
UNION ALL
SELECT  'cte2' AS source, n FROM cte2
ORDER BY source, n;

-- query 6
-- @order_sensitive=true
-- Recursive CTE with JOIN in outer query: direct subordinates of Bob (emp_id=2)
WITH RECURSIVE subordinates(employee_id, name, manager_id, title) AS (
    SELECT employee_id, name, manager_id, title
    FROM ${case_db}.employees
    WHERE employee_id = 2
    UNION ALL
    SELECT e.employee_id, e.name, e.manager_id, e.title
    FROM ${case_db}.employees e
    INNER JOIN subordinates s ON e.manager_id = s.employee_id
)
SELECT  s.employee_id, s.name, s.title, e.name AS manager_name
FROM subordinates s
LEFT JOIN ${case_db}.employees e ON s.manager_id = e.employee_id
ORDER BY s.employee_id;

-- query 7
-- @order_sensitive=true
-- Aggregation over recursive CTE: employee count per org level
WITH RECURSIVE org_hierarchy(employee_id, name, manager_id, title, "level") AS (
    SELECT employee_id, name, manager_id, title, cast(1 as bigint)
    FROM ${case_db}.employees
    WHERE manager_id IS NULL
    UNION ALL
    SELECT e.employee_id, e.name, e.manager_id, e.title, oh."level" + 1
    FROM ${case_db}.employees e
    INNER JOIN org_hierarchy oh ON e.manager_id = oh.employee_id
)
SELECT  "level", COUNT(*) AS employee_count
FROM org_hierarchy
GROUP BY "level"
ORDER BY "level";

-- query 8
-- @order_sensitive=true
-- Recursive CTE with WHERE in recursive part limiting depth to 3
WITH RECURSIVE parent_cte(employee_id, name, manager_id, "level") AS (
    SELECT employee_id, name, manager_id, cast(1 as bigint)
    FROM ${case_db}.employees
    WHERE manager_id IS NULL
    UNION ALL
    SELECT e.employee_id, e.name, e.manager_id, p."level" + 1
    FROM ${case_db}.employees e
    INNER JOIN parent_cte p ON e.manager_id = p.employee_id
    WHERE p."level" < 3
)
SELECT  employee_id, name, "level"
FROM parent_cte
ORDER BY employee_id;

-- query 9
-- Recursive CTE with mixed UNION ALL + UNION is rejected by the parser; it
-- must not reach catalog lookup.
-- @expect_error=unsupported recursive CTE shape: mixed UNION quantifiers
WITH RECURSIVE numbers(n, category) AS (
    SELECT cast(1 as bigint), cast(1 as bigint)
    UNION ALL
    SELECT n + 1, 1 FROM numbers WHERE n < 5
    UNION
    SELECT n, 2 FROM numbers
)
SELECT  DISTINCT n, category
FROM numbers
ORDER BY n, category;

-- query 10
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
WITH SESSION max_recursion_depth = 2 WITH RECURSIVE numbers(n, category) AS (
    SELECT cast(1 as bigint), cast(1 as bigint)
    UNION
    SELECT n + 1, 1 FROM numbers WHERE n < 5
    UNION
    SELECT n, 2 FROM numbers
)
SELECT  DISTINCT n, category
FROM numbers
ORDER BY n, category;

-- query 11
-- @order_sensitive=true
-- Fibonacci converges under the configured default.
WITH RECURSIVE fibonacci(n, fib_n, fib_n_plus_1) AS (
    SELECT cast(1 as bigint), cast(0 as bigint), cast(1 as bigint)
    UNION ALL
    SELECT n + 1, fib_n_plus_1, fib_n + fib_n_plus_1
    FROM fibonacci
    WHERE n < 10
)
SELECT  n, fib_n AS fibonacci_number
FROM fibonacci
ORDER BY n;

-- query 12
-- @order_sensitive=true
-- An explicit statement depth also admits the full Fibonacci sequence.
WITH SESSION max_recursion_depth = 10 WITH RECURSIVE fibonacci(n, fib_n, fib_n_plus_1) AS (
    SELECT cast(1 as bigint), cast(0 as bigint), cast(1 as bigint)
    UNION ALL
    SELECT n + 1, fib_n_plus_1, fib_n + fib_n_plus_1
    FROM fibonacci
    WHERE n < 10
)
SELECT n, fib_n AS fibonacci_number
FROM fibonacci
ORDER BY n;

-- query 13
-- @order_sensitive=true
-- Manager chain: upward walk from employee_id=10 (Judy) to CEO
WITH RECURSIVE manager_chain(employee_id, name, manager_id, title, steps) AS (
    SELECT employee_id, name, manager_id, title, cast(0 as bigint)
    FROM ${case_db}.employees
    WHERE employee_id = 10
    UNION ALL
    SELECT e.employee_id, e.name, e.manager_id, e.title, mc.steps + 1
    FROM ${case_db}.employees e
    INNER JOIN manager_chain mc ON mc.manager_id = e.employee_id
)
SELECT  employee_id, name, title, steps
FROM manager_chain
ORDER BY steps;

-- query 14
-- Error case: a recursive reference in the non-recursive anchor is rejected
-- by parser/rewrite admission, before any metadata lookup.
-- @expect_error=unknown table: invalid_cte
WITH RECURSIVE invalid_cte(employee_id, name) AS (
    SELECT employee_id, name FROM ${case_db}.employees WHERE employee_id IN (SELECT employee_id FROM invalid_cte)
    UNION ALL
    SELECT employee_id, name FROM ${case_db}.employees WHERE manager_id = 1
)
SELECT  * FROM invalid_cte;

-- query 15
-- @order_sensitive=true
-- CTE with RECURSIVE keyword but no UNION ALL → behaves as regular non-recursive CTE
-- Result: single row for employee_id=1 (Alicia)
WITH RECURSIVE invalid_cte(employee_id, name) AS (
    SELECT employee_id, name FROM ${case_db}.employees WHERE employee_id = 1
)
SELECT  * FROM invalid_cte;

-- query 16
-- @order_sensitive=true
-- Mixed: non-recursive const_cte + recursive manager_chain; both reference const_cte in outer query
WITH RECURSIVE const_cte(id) AS (
    SELECT cast(10 as bigint)
),
manager_chain(employee_id, name, manager_id, title, steps) AS (
    SELECT employee_id, name, manager_id, title, cast(0 as bigint)
    FROM ${case_db}.employees, const_cte
    WHERE employee_id = const_cte.id
    UNION ALL
    SELECT e.employee_id, e.name, e.manager_id, e.title, mc.steps + 1
    FROM ${case_db}.employees e
    INNER JOIN manager_chain mc ON mc.manager_id = e.employee_id
)
SELECT  employee_id, name, title, steps, id
FROM manager_chain, const_cte
ORDER BY steps;

-- query 17
-- The first round is empty when the anchor has no rows.
WITH SESSION max_recursion_depth = 2 WITH RECURSIVE numbers(n) AS (
    SELECT employee_id FROM ${case_db}.employees WHERE employee_id = -1
    UNION ALL
    SELECT n + 1 FROM numbers
)
SELECT n FROM numbers;

-- query 18
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
WITH SESSION max_recursion_depth = 2 WITH RECURSIVE numbers(n) AS (
    SELECT 1
    UNION ALL
    SELECT n + 1 FROM numbers
)
SELECT n FROM numbers WHERE n < 0;

-- query 19
WITH SESSION max_recursion_depth = 2 WITH RECURSIVE numbers(n) AS (
    SELECT 1
    UNION ALL
    SELECT n + 1 FROM numbers
)
SELECT n FROM numbers OFFSET 1 LIMIT 0;

-- query 20
-- @expect_trino_error=MISSING_COLUMN_ALIASES,USER_ERROR
WITH RECURSIVE numbers AS (
    SELECT 1 AS n
    UNION ALL
    SELECT n + 1 FROM numbers WHERE n < 3
)
SELECT n FROM numbers;

-- query 21
-- A definition that does not read itself needs them too.
-- @expect_trino_error=MISSING_COLUMN_ALIASES,USER_ERROR
WITH RECURSIVE one AS (SELECT 1 AS n) SELECT n FROM one;

-- query 22
-- @expect_trino_error=MISSING_COLUMN_ALIASES,USER_ERROR
WITH RECURSIVE one(n) AS (SELECT 1), two AS (SELECT 2 AS n) SELECT n FROM one;

-- query 23
-- The missing names are reported before the tables of the definition.
-- @expect_trino_error=MISSING_COLUMN_ALIASES,USER_ERROR
SELECT (WITH RECURSIVE one AS (SELECT n FROM ${case_db}.missing_table) SELECT n FROM one);

-- query 24
-- @non_trino=Trino ignores CORRESPONDING here and pairs the columns by position.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
WITH RECURSIVE numbers(n) AS (
    SELECT 1 AS n
    UNION ALL CORRESPONDING
    SELECT n + 1 AS n FROM numbers WHERE n < 3
)
SELECT n FROM numbers;

-- query 25
-- @skip_result_check=true
CREATE TABLE ${case_db}.numbers (n INTEGER);
INSERT INTO ${case_db}.numbers VALUES 100;

-- query 26
-- A table with the name of the definition does not take the place of the recursive reference.
-- @non_trino=Trino ignores CORRESPONDING here and pairs the columns by position.
-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
WITH RECURSIVE numbers(n) AS (
    SELECT 1 AS n
    UNION ALL CORRESPONDING
    SELECT n + 1 AS n FROM numbers WHERE n < 3
)
SELECT n FROM numbers;

-- query 27
-- The definition does not read itself.
WITH RECURSIVE pairs(a, b) AS (
    SELECT 1 AS a, 2 AS b
    UNION ALL CORRESPONDING
    SELECT 3 AS b, 4 AS a
)
SELECT a, b FROM pairs ORDER BY a;

-- query 28
-- @skip_result_check=true
DROP TABLE ${case_db}.numbers;
