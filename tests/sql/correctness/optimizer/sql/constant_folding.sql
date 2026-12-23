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

-- Test Objective:
-- 1. FoldConstant evaluates constant scalar sub-trees during LogicalNormalize,
--    so the plan carries literals instead of arithmetic / cast / function nodes.
-- 2. An explicitly cast string compared against a DATE column folds to the same scan
--    predicate and connector constraint the typed DATE literal produces.
--    The declared nullability still determines whether SQL retains its filter.
-- 3. Volatile builtins and environment-sensitive builtins are never folded.
-- 4. SET disable_optimizer_rules = 'FoldConstant' restores the unfolded plan
--    while the results stay identical.
--
-- Note on labels: the output column label is rendered from the parsed
-- statement, so it still shows the original expression text after folding.
-- The assertions below therefore target the projection *expression* position
-- (`[<expr> AS <label>]`), not the label.
DROP TABLE IF EXISTS ${case_db}.t_fold_dates;
CREATE TABLE ${case_db}.t_fold_dates (id INT, dt DATE);
INSERT INTO ${case_db}.t_fold_dates VALUES
    ROW(1, DATE '2019-12-31'),
    ROW(2, DATE '2020-01-01'),
    ROW(3, DATE '2020-01-02');

-- ---------------------------------------------------------------------------
-- 1. Constant arithmetic collapses to one literal.
-- ---------------------------------------------------------------------------
-- @explain_contains=[42096 AS int_sum]
-- @explain_not_contains=40000 + 2000
SELECT 40000 + 2000 + 96 AS int_sum;

-- ---------------------------------------------------------------------------
-- 2. A constant function call collapses to its result literal. The DATE cast
--    folds first, followed by the function call.
-- ---------------------------------------------------------------------------
-- @explain_contains=['2020-01' AS
-- @explain_not_contains=[date_format(
SELECT date_format(CAST('2020-01-01' AS DATE), '%Y-%m');

-- ---------------------------------------------------------------------------
-- 3. An explicit CAST against a DATE column folds to a DATE constant,
--    rendered as a calendar date with no CAST left in the scan predicate.
-- ---------------------------------------------------------------------------
-- @explain_contains=predicates: dt = 2020-01-01
-- @explain_contains=connector-filter scan=cr0 disposition=pruning-only
-- @explain_contains=values=[2020-01-01,2020-01-01] null_allowed=false
-- @explain_not_contains=CAST(
SELECT id FROM ${case_db}.t_fold_dates WHERE dt = CAST('2020-01-01' AS DATE);

-- ---------------------------------------------------------------------------
-- 4. The typed DATE literal must produce exactly the same scan predicate.
-- ---------------------------------------------------------------------------
-- @explain_contains=predicates: dt = 2020-01-01
-- @explain_contains=connector-filter scan=cr0 disposition=pruning-only
-- @explain_contains=values=[2020-01-01,2020-01-01] null_allowed=false
-- @explain_not_contains=CAST(
SELECT id FROM ${case_db}.t_fold_dates WHERE dt = DATE '2020-01-01';

-- ---------------------------------------------------------------------------
-- 5. A volatile call stays in the plan.
-- ---------------------------------------------------------------------------
-- @skip_result_check=true
-- @result_contains=[rand()]
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE' SELECT rand();

-- ---------------------------------------------------------------------------
-- 6. Explicit epoch inputs can use the same frozen folding path as date_format.
--    A failing selected epoch call keeps its original runtime data reason.
-- ---------------------------------------------------------------------------
-- @skip_result_check=true
-- @result_not_contains=[from_unixtime(
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'
SELECT from_unixtime(DOUBLE '1577836800', 'UTC');

-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR
SELECT TRY(from_unixtime(DOUBLE '0', 'Not/AZone'));

-- ---------------------------------------------------------------------------
-- 7. Integer division by zero is a typed error in folded and runtime paths.
--    Constant folding must preserve the same DIVISION_BY_ZERO outcome.
-- ---------------------------------------------------------------------------
-- @expect_trino_error=DIVISION_BY_ZERO,USER_ERROR
SELECT 1 / 0;

-- ---------------------------------------------------------------------------
-- 8. Disabling the rule restores the unfolded plan; results are unchanged.
-- ---------------------------------------------------------------------------
SET SESSION novarocks_disable_optimizer_rules = 'FoldConstant';

-- @explain_contains=40000 + 2000
SELECT 40000 + 2000 + 96 AS int_sum;

-- The unfolded cast moves with its original filter to the scan and supplies no domain.
-- @explain_contains=predicates: dt = CAST('2020-01-01' AS Date32)
-- @explain_contains=connector-filter scan=cr0 disposition=not-offered
SELECT id FROM ${case_db}.t_fold_dates WHERE dt = CAST('2020-01-01' AS DATE);

-- ---------------------------------------------------------------------------
-- 9. Each supported folding family keeps its value and constant plan shape.
--    The matching FoldConstant-disabled block below exercises today's compiled
--    runtime as an independent result oracle. Keep explicit aliases so plan
--    assertions cannot accidentally match a parsed expression in a column label.
-- ---------------------------------------------------------------------------
SET SESSION novarocks_disable_optimizer_rules = '';
SET SESSION novarocks_sql_mode = '32';

-- @explain_contains=['MIXED' AS folded_upper]
SELECT upper('MiXeD') AS folded_upper;

-- @explain_contains=[7 AS folded_abs]
SELECT abs(7) AS folded_abs;

-- @explain_contains=[10 AS folded_if]
SELECT if(true, 10, 20) AS folded_if;

-- @explain_contains=[8 AS folded_coalesce]
SELECT coalesce(CAST(NULL AS INT), 8) AS folded_coalesce;

-- @explain_contains=[9 AS folded_typed_coalesce]
SELECT coalesce(CAST(NULL AS INT), 9) AS folded_typed_coalesce;

-- @explain_contains=[NULL AS folded_nullif]
SELECT nullif(9, 9) AS folded_nullif;

-- @explain_contains=[NULL AS folded_and]
SELECT CAST(NULL AS BOOLEAN) AND true AS folded_and;

-- @explain_contains=[true AS folded_or]
SELECT CAST(NULL AS BOOLEAN) OR true AS folded_or;

-- @explain_contains=[NULL AS folded_not]
SELECT NOT CAST(NULL AS BOOLEAN) AS folded_not;

-- @explain_contains=[true AS folded_decimal_compare]
SELECT CAST(12.30 AS DECIMAL(4,2)) = CAST(12.3 AS DECIMAL(3,1)) AS folded_decimal_compare;

-- @explain_contains=[true AS folded_temporal_compare]
SELECT CAST('2020-01-01' AS DATE) = DATE '2020-01-01' AS folded_temporal_compare;

-- @explain_contains=[true AS folded_nullsafe_equal]
SELECT CAST(NULL AS INT)  IS NOT DISTINCT FROM  CAST(NULL AS INT) AS folded_nullsafe_equal;

-- @explain_contains=[false AS folded_nullsafe_distinct]
SELECT CAST(NULL AS INT)  IS NOT DISTINCT FROM  CAST(1 AS INT) AS folded_nullsafe_distinct;

-- @explain_contains=[12 AS folded_narrow]
SELECT CAST(12 AS TINYINT) AS folded_narrow;

-- @explain_contains=[42 AS folded_integer_parse]
SELECT CAST('42' AS INT) AS folded_integer_parse;

-- @explain_contains=[2020-01-02 AS folded_date_parse]
SELECT CAST('2020-01-02' AS DATE) AS folded_date_parse;

-- @explain_contains=[12.35 AS folded_decimal_rounding]
SELECT CAST(CAST(12.345 AS DECIMAL(5,3)) AS DECIMAL(4,2)) AS folded_decimal_rounding;

-- @explain_contains=[NULL AS folded_decimal_overflow]
SELECT TRY_CAST(1000 AS DECIMAL(3,0)) AS folded_decimal_overflow;

-- ---------------------------------------------------------------------------
-- 10. Disable folding and require the original operation to remain visible.
--     Every result must match the corresponding folded query above.
-- ---------------------------------------------------------------------------
SET SESSION novarocks_disable_optimizer_rules = 'FoldConstant';

-- @explain_contains=[upper(
SELECT upper('MiXeD') AS folded_upper;

-- @explain_contains=[abs(
SELECT abs(7) AS folded_abs;

-- @explain_contains=[if(
SELECT if(true, 10, 20) AS folded_if;

-- @explain_contains=[coalesce(
SELECT coalesce(CAST(NULL AS INT), 8) AS folded_coalesce;

-- @explain_contains=[coalesce(
SELECT coalesce(CAST(NULL AS INT), 9) AS folded_typed_coalesce;

-- @explain_contains=[nullif(
SELECT nullif(9, 9) AS folded_nullif;

-- @explain_contains= AND true AS folded_and]
SELECT CAST(NULL AS BOOLEAN) AND true AS folded_and;

-- @explain_contains= OR true AS folded_or]
SELECT CAST(NULL AS BOOLEAN) OR true AS folded_or;

-- The selected strict NULL contract is resolved before the optional folding pass.
-- @explain_contains=[NULL AS folded_not]
SELECT NOT CAST(NULL AS BOOLEAN) AS folded_not;

-- @explain_contains= = CAST(
SELECT CAST(12.30 AS DECIMAL(4,2)) = CAST(12.3 AS DECIMAL(3,1)) AS folded_decimal_compare;

-- @explain_contains=[CAST('2020-01-01' AS Date32) = 2020-01-01 AS folded_temporal_compare]
SELECT CAST('2020-01-01' AS DATE) = DATE '2020-01-01' AS folded_temporal_compare;

-- @explain_contains=IS NOT DISTINCT FROM
SELECT CAST(NULL AS INT)  IS NOT DISTINCT FROM  CAST(NULL AS INT) AS folded_nullsafe_equal;

-- @explain_contains=IS NOT DISTINCT FROM
SELECT CAST(NULL AS INT)  IS NOT DISTINCT FROM  CAST(1 AS INT) AS folded_nullsafe_distinct;

-- @explain_contains=[CAST(12 AS
SELECT CAST(12 AS TINYINT) AS folded_narrow;

-- @explain_contains=[CAST('42' AS
SELECT CAST('42' AS INT) AS folded_integer_parse;

-- @explain_contains=[CAST('2020-01-02' AS
SELECT CAST('2020-01-02' AS DATE) AS folded_date_parse;

-- @explain_contains=[CAST(CAST(12.345 AS
SELECT CAST(CAST(12.345 AS DECIMAL(5,3)) AS DECIMAL(4,2)) AS folded_decimal_rounding;

-- @explain_contains=[CAST(1000 AS Decimal128(3, 0)) AS folded_decimal_overflow]
SELECT TRY_CAST(1000 AS DECIMAL(3,0)) AS folded_decimal_overflow;

-- ---------------------------------------------------------------------------
-- 11. ERROR_IF_OVERFLOW still folds successful rounding, and an actual row
--     error stays unfolded so execution owns the same error in both modes.
-- ---------------------------------------------------------------------------
SET SESSION novarocks_disable_optimizer_rules = '';
SET SESSION novarocks_sql_mode = 'ERROR_IF_OVERFLOW';

-- @explain_contains=[12.35 AS checked_decimal_rounding]
SELECT CAST(CAST(12.345 AS DECIMAL(5,3)) AS DECIMAL(4,2)) AS checked_decimal_rounding;

-- @skip_result_check=true
-- @result_contains=[CAST(1000 AS
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'  SELECT CAST(1000 AS DECIMAL(3,0)) AS checked_decimal_overflow;

-- @skip_result_check=true
-- @expect_sql_code=query.execution.numeric_out_of_range
SELECT CAST(1000 AS DECIMAL(3,0)) AS checked_decimal_overflow;

SET SESSION novarocks_disable_optimizer_rules = 'FoldConstant';

-- @explain_contains=[CAST(CAST(12.345 AS
SELECT CAST(CAST(12.345 AS DECIMAL(5,3)) AS DECIMAL(4,2)) AS checked_decimal_rounding;

-- @skip_result_check=true
-- @result_contains=[CAST(1000 AS
EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'  SELECT CAST(1000 AS DECIMAL(3,0)) AS checked_decimal_overflow;

-- @skip_result_check=true
-- @expect_sql_code=query.execution.numeric_out_of_range
SELECT CAST(1000 AS DECIMAL(3,0)) AS checked_decimal_overflow;

SET SESSION novarocks_sql_mode = '32';
SET SESSION novarocks_disable_optimizer_rules = '';

-- Prove the installed interval field author runs in folding and in scan projections.
CREATE TABLE ${case_db}.t_fold_intervals (
    id INTEGER, month_text VARCHAR, months_text VARCHAR, compact_text VARCHAR, wide_text VARCHAR
);
INSERT INTO ${case_db}.t_fold_intervals VALUES
    (1, '25', '2-1', '36', '-0 23:59:59.999999999999'),
    (2, NULL, NULL, NULL, NULL);

-- @explain_contains=[25 AS leading_month, 1 AS month_component, 36 AS leading_hour, -59 AS second_component]
SELECT month(INTERVAL '25' MONTH) AS leading_month,
       month(INTERVAL '2-1' YEAR TO MONTH) AS month_component,
       EXTRACT(HOUR FROM INTERVAL '36' HOUR) AS leading_hour,
       EXTRACT(SECOND FROM INTERVAL '-0 23:59:59.999999999999' DAY TO SECOND(12)) AS second_component;

-- @explain_contains=STAGE PLACEMENT: scan-work
-- @explain_contains=t_fold_intervals
-- @explain_contains=month(__value_domain_conversion(month_text)) AS leading_month
-- @explain_contains=month(__value_domain_conversion(months_text)) AS month_component
-- @explain_contains=hour(__value_domain_conversion(compact_text)) AS leading_hour
-- @explain_contains=second(__value_domain_conversion(wide_text)) AS second_component
SELECT id, month(CAST(month_text AS INTERVAL MONTH)) AS leading_month,
       month(CAST(months_text AS INTERVAL YEAR TO MONTH)) AS month_component,
       EXTRACT(HOUR FROM CAST(compact_text AS INTERVAL HOUR)) AS leading_hour,
       EXTRACT(SECOND FROM CAST(wide_text AS INTERVAL DAY TO SECOND(12))) AS second_component
FROM ${case_db}.t_fold_intervals
ORDER BY id;

-- Both orientations include the last day before the epoch.
INSERT INTO ${case_db}.t_fold_dates VALUES ROW(4, DATE '1969-12-31');

-- @explain_contains=connector-filter scan=cr0 disposition=pruning-only
-- @explain_contains=values=(-inf,1969-12-31] null_allowed=false
SELECT id FROM ${case_db}.t_fold_dates WHERE dt <= DATE '1969-12-31';

-- @explain_contains=connector-filter scan=cr0 disposition=pruning-only
-- @explain_contains=values=(-inf,1969-12-31] null_allowed=false
SELECT id FROM ${case_db}.t_fold_dates WHERE CAST('1969-12-31' AS DATE) >= dt;

-- @explain_contains=connector-filter scan=cr0 disposition=pruning-only
-- @explain_contains=values=[2020-01-01,2020-01-01] null_allowed=false exact_eligible=false sql_guarantee=pruning-only
SELECT id FROM ${case_db}.t_fold_dates WHERE dt = TRY_CAST('2020-01-01' AS DATE);

-- Identity partitions let Iceberg enforce both columns. SQL may remove
-- the original filter only if every term of the offer is eligible.
CREATE TABLE ${case_db}.t_fold_identity (p INT, d DATE, v INT)
WITH (partitioning = ARRAY['p', 'd']);
INSERT INTO ${case_db}.t_fold_identity VALUES
  ROW(1, DATE '1995-01-01', 10), ROW(1, DATE '1995-01-02', 20),
  ROW(2, DATE '1995-01-01', 30);

-- @skip_result_check=true
-- @result_contains=connector-filter scan=cr0 disposition=exact
-- @result_contains=values=[1,1] null_allowed=false exact_eligible=true sql_guarantee=exact
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
SELECT count(*) AS cnt FROM ${case_db}.t_fold_identity WHERE p = 1;

SELECT count(*) AS cnt FROM ${case_db}.t_fold_identity WHERE p = 1;

-- @skip_result_check=true
-- @result_contains=connector-filter scan=cr0 disposition=exact
-- @result_contains=values=[1,1] null_allowed=false exact_eligible=true sql_guarantee=exact
-- @result_contains=values=[1995-01-01,1995-01-01] null_allowed=false exact_eligible=true sql_guarantee=exact
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
SELECT count(*) AS cnt FROM ${case_db}.t_fold_identity WHERE p = 1 AND d = CAST('1995-01-01' AS DATE);

SELECT count(*) AS cnt FROM ${case_db}.t_fold_identity WHERE p = 1 AND d = CAST('1995-01-01' AS DATE);

-- @skip_result_check=true
-- @result_contains=connector-filter scan=cr0 disposition=exact
-- @result_contains=values=[1,1] null_allowed=false exact_eligible=true sql_guarantee=pruning-only
-- @result_contains=values=[1995-01-01,1995-01-01] null_allowed=false exact_eligible=false sql_guarantee=pruning-only
EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'
SELECT count(*) AS cnt FROM ${case_db}.t_fold_identity WHERE p = 1 AND d = TRY_CAST('1995-01-01' AS DATE);

SELECT count(*) AS cnt FROM ${case_db}.t_fold_identity WHERE p = 1 AND d = TRY_CAST('1995-01-01' AS DATE);
