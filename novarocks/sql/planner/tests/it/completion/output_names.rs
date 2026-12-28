// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! What a name in ORDER BY reads, and how often the plan computes each key.

use std::sync::{Arc, LazyLock};

use arrow::datatypes::{DataType, Field};
use novarocks_expression_types::ExprKind;
use novarocks_functions::PureEngineFunctionCatalog;
use novarocks_physical_plan::NodeKind;
use novarocks_scalar_types::OperatorFunction;
use novarocks_sql::analyze_error::{AnalyzeError, AnalyzeErrorKind};
use novarocks_sql::compiler::{SqlAuthoredPhysicalPlan, SqlCompileError, SqlCompileProgressError};
use novarocks_sql_testkit::try_sql_source_with_declared_fields_in;

use crate::fixtures::expression_sources;

fn compile(sql: &str) -> Result<SqlAuthoredPhysicalPlan, SqlCompileProgressError> {
    static INSTALLATION: LazyLock<Arc<PureEngineFunctionCatalog>> =
        LazyLock::new(|| installed![Numeric, Value, Aggregate, Window, Collection, Conversion]);
    try_sql_source_with_declared_fields_in(
        Arc::clone(&INSTALLATION),
        sql,
        &[
            Field::new("k", DataType::Int64, true),
            Field::new("v", DataType::Int64, true),
        ],
    )
}

fn plan(sql: &str) -> SqlAuthoredPhysicalPlan {
    compile(sql).unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn rejection(sql: &str) -> AnalyzeError {
    match compile(sql) {
        Err(SqlCompileProgressError::Compile(SqlCompileError::Analyze(error))) => error,
        Err(error) => panic!("{sql}: expected an analysis error, got {error}"),
        Ok(_) => panic!("{sql}: expected an analysis error"),
    }
}

fn calls(plan: &SqlAuthoredPhysicalPlan, function_id: &str) -> usize {
    expression_sources(plan)
        .filter(|(_, _, source)| {
            matches!(&source.kind, ExprKind::FunctionCall { function, .. }
                if function.function_id.as_str() == function_id)
        })
        .count()
}

fn additions(sql: &str) -> usize {
    calls(&plan(sql), OperatorFunction::Add.function_id_text())
}

fn width(plan: &SqlAuthoredPhysicalPlan) -> usize {
    plan.plan().result_port().expect("result port").fields.len()
}

#[test]
fn a_sort_key_reuses_a_select_item_only_when_both_read_the_same_columns() {
    for (sql, expected) in [
        ("SELECT k + 1 AS n FROM t ORDER BY k + 1", 1),
        ("SELECT k + 1 AS n FROM t ORDER BY t.k + 1", 1),
        ("SELECT k + 1 AS n FROM t ORDER BY n", 1),
        ("SELECT k + 1 AS n FROM t ORDER BY 1", 1),
        // The key reads the output column k.
        ("SELECT -k AS k, k + 1 AS n FROM t ORDER BY k + 1", 2),
        ("SELECT -k AS k, k + 1 AS n FROM t ORDER BY t.k + 1", 1),
        // The key reads both an output and an input column.
        ("SELECT -k AS a FROM t ORDER BY a + v", 1),
    ] {
        assert_eq!(additions(sql), expected, "{sql}");
    }
}

#[test]
fn a_nondeterministic_sort_key_is_computed_on_its_own() {
    let random = |sql: &str| {
        expression_sources(&plan(sql))
            .filter(|(_, _, source)| {
                matches!(&source.kind, ExprKind::FunctionCall { function, .. }
                    if function.function_id.as_str().starts_with("builtin.scalar/random"))
            })
            .count()
    };
    assert_eq!(random("SELECT random() AS r FROM t ORDER BY r"), 1);
    assert_eq!(random("SELECT random() AS r FROM t ORDER BY random()"), 2);
}

#[test]
fn sort_inputs_do_not_become_query_outputs() {
    for (sql, columns) in [
        ("SELECT k FROM t ORDER BY v", 1),
        ("SELECT k FROM t ORDER BY v LIMIT 3", 1),
        ("SELECT k, -v AS n FROM t ORDER BY n + v, k", 2),
        ("SELECT k FROM t GROUP BY k ORDER BY sum(v)", 1),
        ("SELECT k FROM t GROUP BY k ORDER BY max(v) - k", 1),
        ("SELECT count(*) FROM t ORDER BY sum(v)", 1),
        (
            "SELECT k FROM t GROUP BY ROLLUP (k) ORDER BY grouping(t.k), k",
            1,
        ),
        ("SELECT k FROM t UNION ALL SELECT v FROM t ORDER BY -k", 1),
        ("(SELECT k, v FROM t LIMIT 9) ORDER BY k + v LIMIT 1", 2),
        ("VALUES (1, 2), (3, 4) ORDER BY 2", 2),
        ("TABLE t ORDER BY t.v", 2),
    ] {
        assert_eq!(width(&plan(sql)), columns, "{sql}");
    }
}

#[test]
fn work_done_before_the_select_list_cannot_read_an_output_column() {
    const ARGUMENT: &str =
        "Invalid reference to output projection attribute from ORDER BY aggregation";
    const INNER_ORDER: &str =
        "ORDER BY clause in aggregation function must not reference query output columns";
    const GROUPING: &str =
        "Invalid reference to output of SELECT clause from grouping() expression in ORDER BY";
    for (sql, qualified, kind, message) in [
        (
            "SELECT k, sum(v) AS v FROM t GROUP BY k ORDER BY sum(v)",
            "SELECT k, sum(v) AS v FROM t GROUP BY k ORDER BY sum(t.v)",
            AnalyzeErrorKind::UnknownColumn,
            ARGUMENT,
        ),
        (
            "SELECT k, sum(v) AS s FROM t GROUP BY k ORDER BY sum(v) FILTER (WHERE k > 0)",
            "SELECT k, sum(v) AS s FROM t GROUP BY k ORDER BY sum(v) FILTER (WHERE t.k > 0)",
            AnalyzeErrorKind::UnknownColumn,
            ARGUMENT,
        ),
        (
            "SELECT k, sum(v) AS s FROM t GROUP BY k ORDER BY cardinality(array_agg(v ORDER BY k))",
            "SELECT k, sum(v) AS s FROM t GROUP BY k ORDER BY cardinality(array_agg(v ORDER BY t.k))",
            AnalyzeErrorKind::UnknownColumn,
            INNER_ORDER,
        ),
        (
            "SELECT k FROM t GROUP BY k ORDER BY grouping(k)",
            "SELECT k FROM t GROUP BY k ORDER BY grouping(t.k)",
            AnalyzeErrorKind::InvalidArgument,
            GROUPING,
        ),
        (
            "SELECT k, sum(v) AS v FROM t GROUP BY k ORDER BY row_number() OVER (ORDER BY sum(v))",
            "SELECT k, sum(v) AS v FROM t GROUP BY k ORDER BY row_number() OVER (ORDER BY sum(t.v))",
            AnalyzeErrorKind::UnknownColumn,
            ARGUMENT,
        ),
    ] {
        let error = rejection(sql);
        assert_eq!(error.kind(), kind, "{sql}: {error}");
        assert!(error.to_string().contains(message), "{sql}: {error}");
        plan(qualified);
    }
}

fn window_nodes(sql: &str) -> usize {
    plan(sql)
        .plan()
        .fragments()
        .values()
        .flat_map(|fragment| fragment.nodes().values())
        .filter(|node| matches!(node.kind, NodeKind::Window { .. }))
        .count()
}

#[test]
fn a_window_in_a_sort_key_runs_after_the_select_list() {
    for (sql, windows) in [
        (
            "SELECT -k AS k FROM t ORDER BY row_number() OVER (ORDER BY k)",
            1,
        ),
        (
            "SELECT -k AS a FROM t ORDER BY row_number() OVER (ORDER BY v)",
            1,
        ),
        (
            "SELECT -k AS a FROM t ORDER BY sum(a) OVER (PARTITION BY v ORDER BY a)",
            1,
        ),
        (
            "SELECT k, sum(v) AS s FROM t GROUP BY k ORDER BY row_number() OVER (ORDER BY sum(v))",
            1,
        ),
        // One window for the item that the key names or repeats.
        (
            "SELECT v, row_number() OVER (ORDER BY k) AS n FROM t ORDER BY n",
            1,
        ),
        (
            "SELECT v, row_number() OVER (ORDER BY k) AS n FROM t ORDER BY row_number() OVER (ORDER BY k)",
            1,
        ),
        // The key orders its window by the output column k.
        (
            "SELECT -k AS k, row_number() OVER (ORDER BY k) AS n FROM t ORDER BY row_number() OVER (ORDER BY k)",
            2,
        ),
    ] {
        assert_eq!(window_nodes(sql), windows, "{sql}");
    }
}

#[test]
fn select_distinct_sorts_only_by_its_items() {
    for sql in [
        "SELECT DISTINCT k + 1 AS n FROM t ORDER BY k + 1",
        "SELECT DISTINCT k + 1 AS n FROM t ORDER BY n",
        "SELECT DISTINCT k, v FROM t ORDER BY t.v",
        "SELECT DISTINCT CAST(k AS varchar) AS s FROM t ORDER BY CAST(k AS varchar)",
        "SELECT DISTINCT transform(ARRAY[k], x -> x + v) AS a FROM t ORDER BY transform(ARRAY[k], x -> x + v)",
        "SELECT DISTINCT (SELECT max(s.v) FROM t s WHERE s.k = t.k) AS m FROM t ORDER BY (SELECT max(s.v) FROM t s WHERE s.k = t.k)",
    ] {
        assert_eq!(
            width(&plan(sql)),
            if sql.contains("k, v FROM") { 2 } else { 1 },
            "{sql}"
        );
    }
    for sql in [
        // The key reads the output column k, the item reads t.k.
        "SELECT DISTINCT k, k + 1 AS p FROM t ORDER BY k + 1",
        "SELECT DISTINCT k AS a FROM t ORDER BY v",
        "SELECT DISTINCT k AS a FROM t ORDER BY a + 1",
        "SELECT DISTINCT random() AS r FROM t ORDER BY random()",
        // Lambda parameters are compared by their names.
        "SELECT DISTINCT transform(ARRAY[k], x -> x + 1) AS a FROM t ORDER BY transform(ARRAY[k], y -> y + 1)",
    ] {
        let error = rejection(sql);
        assert_eq!(
            error.kind(),
            AnalyzeErrorKind::ExpressionNotInDistinct,
            "{sql}: {error}"
        );
        assert!(
            error
                .to_string()
                .contains("For SELECT DISTINCT, ORDER BY expressions must appear in select list"),
            "{sql}: {error}"
        );
    }
}

#[test]
fn a_subquery_sorts_only_when_it_repeats_a_select_item() {
    let item = "SELECT (SELECT max(s.v) FROM t s WHERE s.k = t.k) AS m FROM t ORDER BY ";
    plan(&format!("{item}(SELECT max(s.v) FROM t s WHERE s.k = t.k)"));
    for key in [
        "(SELECT max(u.v) FROM t u WHERE u.k = t.k)",
        "(SELECT min(s.v) FROM t s WHERE s.k = t.k)",
    ] {
        let error = rejection(&format!("{item}{key}"));
        assert_eq!(
            error.kind(),
            AnalyzeErrorKind::UnsupportedQueryShape,
            "{key}: {error}"
        );
    }
}

#[test]
fn repeated_output_names_and_ordinals_grow_the_plan_with_the_query_text() {
    const COUNT: usize = 400;
    let wide = |column: &str| {
        let terms: Vec<_> = (1..=COUNT)
            .map(|n| format!("{column} IS DISTINCT FROM {n}"))
            .collect();
        terms.join(" AND ")
    };
    let nodes = |sql: &str| expression_sources(&plan(sql)).count();
    let key = nodes(&format!("SELECT k AS b FROM t ORDER BY {}", wide("v")));
    let item = nodes(&format!("SELECT {} AS b FROM t", wide("k")));
    let sorted = nodes(&format!(
        "SELECT if({}, 1, 2) AS b FROM t ORDER BY {}",
        wide("k"),
        wide("b")
    ));
    assert!(sorted <= 2 * (key + item), "{sorted} for {key} and {item}");

    let grouped = nodes(&format!(
        "SELECT {}, count(*) FROM t GROUP BY {}",
        wide("k"),
        vec!["1"; COUNT].join(", ")
    ));
    assert!(grouped <= 4 * item, "{grouped} for {item}");
}

#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "A long join chain compiles on a bounded planning stack and the test joins the thread."
)]
fn a_full_join_computes_each_using_column_once() {
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(check_using_columns_are_computed_once)
        .expect("spawn")
        .join()
        .expect("planning thread");
}

fn check_using_columns_are_computed_once() {
    const JOINS: usize = 40;
    let mut from = String::from("t t0");
    for n in 1..=JOINS {
        from += &format!(" FULL JOIN t t{n} USING (k)");
    }
    let terms: Vec<_> = (0..1600).map(|n| format!("k <> {n}")).collect();
    let coalesces = |sql: &str| calls(&plan(sql), "builtin.scalar/coalesce/v1");
    assert_eq!(
        coalesces(&format!(
            "SELECT k FROM {from} WHERE {}",
            terms.join(" OR ")
        )),
        JOINS
    );
    assert_eq!(
        coalesces(
            "SELECT k, count(*) FROM t a FULL JOIN t b USING (k) GROUP BY k HAVING k > 0 ORDER BY k"
        ),
        1
    );
    assert_eq!(
        coalesces("SELECT * FROM t a FULL JOIN t b USING (k, v) ORDER BY k, v"),
        2
    );
}

#[test]
fn a_nested_subquery_reads_the_merged_using_column() {
    for sql in [
        "SELECT k FROM t a FULL JOIN t b USING (k) WHERE EXISTS (SELECT 1 FROM t c WHERE c.v = k)",
        "SELECT v FROM t WHERE k IN (SELECT k FROM t a FULL JOIN t b USING (k) WHERE k IN (SELECT v FROM t))",
        "SELECT k FROM t a LEFT JOIN t b USING (k) RIGHT JOIN t c USING (k) FULL JOIN t d USING (k)",
        "SELECT x.xk FROM (t a FULL JOIN t b USING (k)) JOIN t x(xk,xv) ON x.xk = k",
        "SELECT k, e FROM t a FULL JOIN t b USING (k) CROSS JOIN UNNEST(ARRAY[k]) AS u(e)",
    ] {
        plan(sql);
    }
    // The merged k and the new right input's k are both visible to ON.
    let error = rejection("SELECT x.k FROM (t a FULL JOIN t b USING (k)) JOIN t x ON x.k = k");
    assert_eq!(error.kind(), AnalyzeErrorKind::AmbiguousName, "{error}");
    let error = rejection("SELECT a.k FROM t a FULL JOIN t b USING (k)");
    assert_eq!(error.kind(), AnalyzeErrorKind::UnknownColumn, "{error}");
}
