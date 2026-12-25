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

//! Exercise expression depth and width through a full, source-free SQL request.

use crate::explain::completed::{complete_sql_progress, completed_sql};
use novarocks_sql::compiler::{
    SqlCancellationObservation, SqlCompileControl, SqlCompileError, SqlCompileIntent,
    SqlCompileProgress, SqlCompileProgressError, SqlCompiler,
};
use novarocks_sql::testkit::completion::display_request;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, LazyLock};

/// Nesting that every expression shape and statement position must survive.
const DEPTH: usize = 5_000;

/// Every deep compilation runs on this stack, so an unguarded recursion fails.
const DEEP_STACK: usize = 2 * 1024 * 1024;

/// One expression of [`DEPTH`] levels over the integer column `x`.
pub(super) fn deep_expression(shape: &str) -> String {
    let around =
        |open: &str, close: &str| format!("{}x{}", open.repeat(DEPTH), close.repeat(DEPTH));
    match shape {
        "add" => format!("x{}", " + x".repeat(DEPTH)),
        "abs" => around("abs(", ")"),
        "concat" => format!("CAST(x AS VARCHAR){}", " || 'a'".repeat(DEPTH)),
        "case" => around("CASE WHEN x > 0 THEN ", " ELSE 0 END"),
        "if" => around("if(x > 0, ", ", 0)"),
        "cast" => format!(
            "{}x{}",
            "CAST(CAST(".repeat(DEPTH / 2),
            " AS BIGINT) AS INTEGER)".repeat(DEPTH / 2)
        ),
        "coalesce" => around("coalesce(", ", 0)"),
        "negation" => around("-abs(", ")"),
        "parentheses" => around("(", ")"),
        _ => unreachable!("unknown shape {shape}"),
    }
}

fn on_scoped_deep_stack<'scope>(
    scope: &'scope std::thread::Scope<'scope, '_>,
    check: impl FnOnce() + Send + 'scope,
) {
    std::thread::Builder::new()
        .stack_size(DEEP_STACK)
        .spawn_scoped(scope, check)
        .expect("spawn");
}

pub(super) fn on_deep_stack(check: impl FnOnce() + Send) {
    std::thread::scope(|scope| on_scoped_deep_stack(scope, check));
}

fn start_deep(
    sql: &str,
    control: &SqlCompileControl,
) -> Result<SqlCompileProgress, SqlCompileProgressError> {
    static INSTALLATION: LazyLock<Arc<novarocks_functions::PureEngineFunctionCatalog>> =
        LazyLock::new(|| installed![Numeric, Value, Aggregate, Text, Conversion]);
    // A self-contained query already compiles while the request is prepared.
    let request = display_request(
        Arc::clone(&INSTALLATION),
        sql,
        SqlCompileIntent::Query,
        7,
        control.clone(),
    )
    .try_into_completion()
    .map_err(SqlCompileProgressError::Compile)?;
    SqlCompiler::start(request, control)
}

pub(super) fn assert_complete(
    name: &str,
    result: Result<SqlCompileProgress, SqlCompileProgressError>,
) {
    let completed = match result {
        Ok(SqlCompileProgress::Complete(completed)) => completed,
        Ok(SqlCompileProgress::Incomplete(_)) => panic!("{name} requires no external facts"),
        Err(error) => panic!("{name}: {error}"),
    };
    let port = completed.plan().result_port().expect("deep result port");
    assert_eq!(port.fields.len(), 1, "{name}");
}

/// Cancels at one exact observation and counts how many were made.
struct CancelAt {
    observations: AtomicUsize,
    limit: usize,
}

impl SqlCancellationObservation for CancelAt {
    fn is_cancelled(&self) -> bool {
        self.observations.fetch_add(1, Relaxed) >= self.limit
    }
}

fn cancel_at(limit: usize) -> (Arc<CancelAt>, SqlCompileControl) {
    let cancellation = Arc::new(CancelAt {
        observations: AtomicUsize::new(0),
        limit,
    });
    let control = SqlCompileControl::new(None, Arc::clone(&cancellation) as _);
    (cancellation, control)
}

/// Compile one shape, then stop the same compilation at several stages so
/// that every partially built tree is released on the same small stack.
fn check_deep_shape(shape: &str) {
    on_deep_stack(|| {
        let sql = format!(
            "SELECT {} AS result FROM (VALUES (1)) AS t(x)",
            deep_expression(shape)
        );
        let (observed, control) = cancel_at(usize::MAX);
        assert_complete(shape, start_deep(&sql, &control));
        let total = observed.observations.load(Relaxed);
        for quarter in 0..4 {
            let (_, control) = cancel_at(total * quarter / 4);
            assert!(
                matches!(
                    start_deep(&sql, &control),
                    Err(SqlCompileProgressError::Compile(SqlCompileError::Cancelled))
                ),
                "{shape} cancelled after {quarter}/4 of {total} observations"
            );
        }
    });
}

macro_rules! deep_shapes {
    ($($test:ident => $shape:literal,)+) => {
        $(#[test]
        fn $test() {
            check_deep_shape($shape);
        })+
    };
}

deep_shapes! {
    deep_addition_compiles_on_a_small_stack => "add",
    deep_function_calls_compile_on_a_small_stack => "abs",
    deep_concatenation_compiles_on_a_small_stack => "concat",
    deep_case_compiles_on_a_small_stack => "case",
    deep_if_compiles_on_a_small_stack => "if",
    deep_casts_compile_on_a_small_stack => "cast",
    deep_coalesce_compiles_on_a_small_stack => "coalesce",
    deep_negations_compile_on_a_small_stack => "negation",
    deep_parentheses_compile_on_a_small_stack => "parentheses",
}

/// Each statement position reaches different analysis and planning code.
fn check_deep_positions(shape: &str) {
    const POSITIONS: [(&str, &str); 7] = [
        ("WHERE", "SELECT x FROM (VALUES (1)) AS t(x) WHERE {} > 0"),
        (
            "JOIN ON",
            "SELECT x FROM (VALUES (1)) AS t(x) JOIN (VALUES (1)) AS s(y) ON {} = y",
        ),
        (
            "GROUP BY",
            "SELECT count(*) FROM (VALUES (1)) AS t(x) GROUP BY {}",
        ),
        (
            "HAVING",
            "SELECT x FROM (VALUES (1)) AS t(x) GROUP BY x HAVING {} > 0",
        ),
        ("ORDER BY", "SELECT x FROM (VALUES (1)) AS t(x) ORDER BY {}"),
        (
            "window partition",
            "SELECT sum(x) OVER (PARTITION BY {}) FROM (VALUES (1)) AS t(x)",
        ),
        (
            "window order",
            "SELECT sum(x) OVER (ORDER BY {}) FROM (VALUES (1)) AS t(x)",
        ),
    ];
    let expression = deep_expression(shape);
    std::thread::scope(|scope| {
        for (position, template) in POSITIONS {
            let sql = template.replace("{}", &expression);
            on_scoped_deep_stack(scope, move || {
                assert_complete(position, start_deep(&sql, &SqlCompileControl::unbounded()));
            });
        }
    });
}

#[test]
fn deep_addition_compiles_in_every_query_position() {
    check_deep_positions("add");
}

#[test]
fn deep_case_compiles_in_every_query_position() {
    check_deep_positions("case");
}

/// Shapes that generated SQL actually produces at scale.
///
/// Every structural bound that can refuse a plan needs the symmetric
/// evidence: not only that it rejects what it should, but that no
/// legitimate query trips it. A dashboard filter panel, an ORM `IN`
/// expansion and a wide `UNION ALL` are ordinary queries, and a bound that
/// refuses one is a user-visible loss of function rather than a slow path.
fn generated_sql_corpus() -> Vec<(&'static str, String)> {
    let conjuncts = (0..512)
        .map(|i| format!("c0 <> {i}"))
        .collect::<Vec<_>>()
        .join(" AND ");
    let disjuncts = (0..512)
        .map(|i| format!("(c0 = {i} AND c1 = {i})"))
        .collect::<Vec<_>>()
        .join(" OR ");
    let in_list = (0..4096)
        .map(|i| i.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let union_all = (0..256)
        .map(|i| format!("SELECT {i} AS c0"))
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
    let wide_projection = (0..1024)
        .map(|i| format!("c0 + {i} AS p{i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut nested = "SELECT c0 FROM (VALUES (1)) AS t(c0)".to_string();
    for _ in 0..64 {
        nested = format!("SELECT c0 FROM ({nested}) AS s");
    }
    vec![
        (
            "wide filter panel",
            format!("SELECT c0 FROM (VALUES (1, 2)) AS t(c0, c1) WHERE {conjuncts}"),
        ),
        (
            "generated disjunction",
            format!("SELECT c0 FROM (VALUES (1, 2)) AS t(c0, c1) WHERE {disjuncts}"),
        ),
        (
            "orm in expansion",
            format!("SELECT c0 FROM (VALUES (1, 2)) AS t(c0, c1) WHERE c0 IN ({in_list})"),
        ),
        ("wide union all", union_all),
        (
            "wide projection",
            format!("SELECT {wide_projection} FROM (VALUES (1, 2)) AS t(c0, c1)"),
        ),
        ("deeply nested subqueries", nested),
    ]
}

/// Ordinary wide AND/OR chains complete on a bounded planning stack.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "The test compiles SQL on a bounded stack and joins the thread before returning."
)]
fn wide_boolean_chains_compile_through_the_original_complete_pipeline() {
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(check_wide_boolean_chains_compile)
        .expect("spawn")
        .join()
        .expect("wide Boolean compilation thread");
}

fn check_wide_boolean_chains_compile() {
    let baseline = completed_sql(
        "SELECT c0 FROM (VALUES (1, 2)) AS t(c0, c1)",
        SqlCompileIntent::Query,
        7,
    );
    let expected = baseline.plan().result_port().expect("baseline result port");
    assert_eq!(expected.fields.len(), 1);
    for (keyword, count) in [("AND", 4_097), ("OR", 4_097), ("OR", 20_000)] {
        let conditions = (0..count)
            .map(|index| format!("c0 <> {index}"))
            .collect::<Vec<_>>()
            .join(&format!(" {keyword} "));
        let sql = format!("SELECT c0 FROM (VALUES (1, 2)) AS t(c0, c1) WHERE {conditions}");
        let completed = match complete_sql_progress(&sql, SqlCompileIntent::Query, 7) {
            Ok(SqlCompileProgress::Complete(completed)) => completed,
            _ => panic!("expected a completed {keyword} plan at {count} terms"),
        };
        let physical = completed.plan();
        assert!(!physical.fragments().is_empty(), "{keyword}");
        let actual = physical.result_port().expect("wide result port");
        assert_eq!(actual.fields.len(), expected.fields.len(), "{keyword}");
        assert_eq!(actual.fields[0].name, expected.fields[0].name, "{keyword}");
        assert_eq!(actual.fields[0].ty, expected.fields[0].ty, "{keyword}");
        // Both the completed product and its intermediate owners must exit.
        drop(completed);
    }
}

#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "The corpus runs on a bounded planning stack and the test joins the thread."
)]
fn generated_sql_shapes_produce_valid_plans_on_the_planning_stack() {
    // Match a bounded production planning stack instead of masking deep
    // recursive walks with the former 64 MiB test-only stack.
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(check_generated_sql_shapes)
        .expect("spawn")
        .join()
        .expect("corpus thread");
}

fn check_generated_sql_shapes() {
    for (name, sql) in generated_sql_corpus() {
        let plan = completed_sql(&sql, SqlCompileIntent::Query, 7);
        let physical = plan.plan();
        novarocks_physical_plan::validate_plan(physical)
            .unwrap_or_else(|error| panic!("invalid completed plan for {name}: {error}"));
    }
}
