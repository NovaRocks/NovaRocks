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
    SqlCompileError, SqlCompileIntent, SqlCompileProgress, SqlCompileProgressError,
};

/// Deep legal source must exit through the original compiler result or its
/// existing physical expression-depth admission, including ordinary drop.
#[test]
fn deep_scalar_source_returns_a_plan_or_the_existing_physical_depth_error() {
    use novarocks_expression_types::UnitError;
    use novarocks_failure_types::{FailureClass, FailureProjection, domain};
    use novarocks_physical_plan::{ValidationErrorCategory, ValidationErrors};
    use novarocks_scalar_types::ExpressionControlFlowError;
    use novarocks_sql::compiler::CompletionProtocolError;

    fn original_depth_rejection(message: &str) -> bool {
        let prefix = "physical plan retains 1 validation error(s); [resource-limit] fragments[";
        let Some(rest) = message.strip_prefix(prefix) else {
            return false;
        };
        let Some((fragment, detail)) = rest.split_once("].expressions: ") else {
            return false;
        };
        !fragment.is_empty()
            && fragment.bytes().all(|byte| byte.is_ascii_digit())
            && detail
                == format!(
                    "expression semantic depth exceeds {}",
                    novarocks_physical_plan::PlanLimits::FROZEN.expression_semantic_depth
                )
    }

    const DEPTH: usize = 5_000;
    let baseline = completed_sql(
        "SELECT abs(x) AS result FROM (VALUES (1)) AS t(x)",
        SqlCompileIntent::Query,
        7,
    );
    let expected = baseline.plan().result_port().expect("baseline result port");
    assert_eq!(expected.fields.len(), 1);
    assert_eq!(expected.fields[0].alias.as_deref(), Some("result"));
    let sql = format!(
        "SELECT {}x{} AS result FROM (VALUES (1)) AS t(x)",
        "abs(".repeat(DEPTH),
        ")".repeat(DEPTH),
    );
    // A self-contained query can reach physical validation while preparing
    // the first completion step, before start consumes that step.
    let result = complete_sql_progress(&sql, SqlCompileIntent::Query, 7);
    match result {
        Ok(SqlCompileProgress::Complete(completed)) => {
            let actual = completed.plan().result_port().expect("deep result port");
            assert_eq!(actual.fields.len(), expected.fields.len());
            assert_eq!(actual.fields[0].alias, expected.fields[0].alias);
            assert_eq!(actual.fields[0].ty, expected.fields[0].ty);
            eprintln!(
                "Deep source completed with {} fragment(s)",
                completed.plan().fragments().len()
            );
            drop(completed);
        }
        Err(SqlCompileProgressError::Compile(SqlCompileError::CompilationSource(source))) => {
            let unit_depth = ExpressionControlFlowError::TooDeep.failure_fact();
            if source.failure_fact() == unit_depth {
                return;
            }
            if matches!(
                source.downcast_ref::<UnitError>(),
                Some(UnitError::Resource(
                    "expression semantic depth exceeds the caller limit"
                ))
            ) {
                assert_eq!(source.failure_fact().class(), FailureClass::Resource);
                assert_eq!(
                    source.failure_fact().reason().domain(),
                    domain::EXPRESSION_CONTRACT.get()
                );
                return;
            }
            let errors = source
                .downcast_ref::<ValidationErrors>()
                .unwrap_or_else(|| panic!("unexpected deep-source compiler cause: {source:?}"));
            let [error] = errors.errors() else {
                panic!("expected one original physical depth refusal: {errors}");
            };
            assert_eq!(error.category(), ValidationErrorCategory::ResourceLimit);
            assert_eq!(source.failure_fact().class(), FailureClass::Resource);
            assert_eq!(
                source.failure_fact().reason().domain(),
                domain::PHYSICAL_PLAN.get()
            );
            assert!(original_depth_rejection(&errors.to_string()), "{errors}");
        }
        Err(SqlCompileProgressError::Protocol(CompletionProtocolError::PlanValidation(
            message,
        ))) => {
            assert!(original_depth_rejection(&message), "{message}");
            eprintln!("Deep source rejected at original physical admission: {message}");
        }
        Ok(SqlCompileProgress::Incomplete(_)) => {
            panic!("self-contained source requires no external facts")
        }
        Err(error) => panic!("unexpected deep-source compiler error: {error}"),
    }
    drop(baseline);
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
/// The 20,000-term witness also reaches the original typed control limit
/// when its physical expression unit exceeds the reference budget.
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
    use novarocks_failure_types::FailureProjection;
    use novarocks_scalar_types::ExpressionControlFlowError;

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
            Err(SqlCompileProgressError::Compile(SqlCompileError::CompilationSource(source)))
                if count == 20_000 =>
            {
                assert_eq!(
                    source.failure_fact(),
                    ExpressionControlFlowError::TooManyItems.failure_fact()
                );
                continue;
            }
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
fn generated_sql_shapes_are_not_refused_by_a_structural_bound() {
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
        // Record the headroom, so a future bound change shows which shape
        // is closest to it rather than only that something broke.
        let nodes = physical
            .fragments()
            .values()
            .map(|fragment| fragment.nodes().len())
            .max()
            .unwrap_or(0);
        let expressions = physical
            .fragments()
            .values()
            .map(|fragment| {
                fragment
                    .nodes()
                    .values()
                    .filter_map(|node| node.expressions.as_ref())
                    .map(|unit| unit.definitions().len())
                    .sum::<usize>()
            })
            .max()
            .unwrap_or(0);
        let values = physical
            .fragments()
            .values()
            .map(|fragment| fragment.values().len())
            .max()
            .unwrap_or(0);
        println!(
            "{name}: fragments={}, max_nodes={nodes}, max_values={values}, max_expressions={expressions}",
            physical.fragments().len(),
        );
        assert!(
            nodes <= novarocks_physical_plan::PlanLimits::FROZEN.fragment_nodes,
            "{name}: {nodes} nodes"
        );
        assert!(
            values <= novarocks_physical_plan::PlanLimits::FROZEN.fragment_values,
            "{name}: {values} values"
        );
        assert!(
            expressions <= novarocks_physical_plan::PlanLimits::FROZEN.fragment_expressions,
            "{name}: {expressions} expressions"
        );
    }
}
