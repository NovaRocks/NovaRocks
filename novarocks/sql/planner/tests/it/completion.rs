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

//! Observe the public completion protocol before handing any external facts to SQL.

mod output_names;
mod packages;
mod query_shapes;
mod views;

use std::sync::Arc;

use novarocks_sql::compiler::{
    DEFAULT_COMPLETION_LIMITS, SqlCancellationObservation, SqlCompileControl, SqlCompileIntent,
    SqlCompileProgress, SqlCompiler, SqlDisplayIntent, SqlFactBatch, SqlFinalPlanCompileRequest,
    SqlNeedBatch,
};
use novarocks_sql::testkit::completion::{driver_request, request};

fn request_with_control(
    authors: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
    intent: SqlCompileIntent,
    mv_enabled: bool,
    control: SqlCompileControl,
) -> SqlFinalPlanCompileRequest {
    driver_request(
        authors,
        sql,
        intent,
        mv_enabled,
        control,
        DEFAULT_COMPLETION_LIMITS,
    )
}

#[test]
fn query_observation_timing_reports_only_stages_the_original_compiler_enters() {
    use novarocks_sql::compiler::SqlFinalPlanEvent::*;
    use std::sync::Mutex;

    for (sql, expected) in [
        (
            "SELECT 1",
            &[
                AnalysisStarted,
                AnalysisFinished,
                PlanningStarted,
                PlanningFinished,
            ][..],
        ),
        (
            "SELECT unbound_column",
            &[AnalysisStarted, AnalysisFinished][..],
        ),
    ] {
        let observed = Arc::new(Mutex::new(Vec::new()));
        let events = Arc::clone(&observed);
        let control =
            SqlCompileControl::unbounded().with_final_plan_observer(Arc::new(move |event| {
                events.lock().unwrap().push(event);
            }));
        let result = request_with_control(
            crate::fixtures::without_builtins(),
            sql,
            SqlCompileIntent::Query,
            false,
            control.clone(),
        )
        .try_into_completion();
        assert_eq!(result.is_ok(), expected.len() == 4, "{sql}");
        if result.is_ok() {
            control.observe_planning_finished();
        }
        assert_eq!(observed.lock().unwrap().as_slice(), expected, "{sql}");
    }
}

#[test]
fn a_query_without_relations_still_ends_binding_before_planning_starts() {
    use novarocks_sql::compiler::SqlFinalPlanEvent::PlanningStarted;
    use std::sync::Mutex;

    let observed = Arc::new(Mutex::new(Vec::new()));
    let events = Arc::clone(&observed);
    let control = SqlCompileControl::unbounded().with_final_plan_observer(Arc::new(move |event| {
        events.lock().unwrap().push(event);
    }));
    let seed = request_with_control(
        crate::fixtures::without_builtins(),
        "SELECT 1",
        SqlCompileIntent::Query,
        false,
        control.clone(),
    )
    .require_relation_access()
    .try_into_completion()
    .unwrap();
    let SqlCompileProgress::Incomplete(compilation) = SqlCompiler::start(seed, &control).unwrap()
    else {
        panic!("a required access step was skipped");
    };
    let SqlNeedBatch::RelationAccess { id, relations } = compilation.needs() else {
        panic!("binding ended without the access step");
    };
    assert!(relations.is_empty());
    assert!(!observed.lock().unwrap().contains(&PlanningStarted));

    let facts = SqlFactBatch::RelationAccess(*id);
    assert!(matches!(
        SqlCompiler::finish(compilation, facts, &control).unwrap(),
        SqlCompileProgress::Complete(_)
    ));
    assert!(observed.lock().unwrap().contains(&PlanningStarted));
}

struct NeverCancelled;

impl SqlCancellationObservation for NeverCancelled {
    fn is_cancelled(&self) -> bool {
        false
    }
}

#[test]
fn values_query_completes_without_an_observation_round() {
    let seed = request(
        crate::fixtures::without_builtins(),
        "select 1",
        SqlCompileIntent::Query,
    )
    .try_into_completion()
    .expect("completion seed");

    let progress = SqlCompiler::start(
        seed,
        &novarocks_sql::compiler::SqlCompileControl::unbounded(),
    )
    .expect("completed values plan");

    assert!(matches!(progress, SqlCompileProgress::Complete(_)));
}

#[test]
fn explain_uses_the_same_completion_path_and_records_only_display_intent() {
    let seed = request(
        crate::fixtures::without_builtins(),
        "select 1",
        SqlCompileIntent::Explain {
            level: novarocks_sql::compiler::ExplainLevel::Verbose,
            analyze: false,
        },
    )
    .try_into_completion()
    .expect("completion seed");

    let SqlCompileProgress::Complete(completed) = SqlCompiler::start(
        seed,
        &novarocks_sql::compiler::SqlCompileControl::unbounded(),
    )
    .expect("completed explain plan") else {
        panic!("values explain must not request external observations");
    };
    assert_eq!(
        completed.display_intent(),
        SqlDisplayIntent::Explain {
            level: novarocks_sql::compiler::ExplainLevel::Verbose,
            analyze: false,
        }
    );
}

#[test]
fn external_read_cannot_complete_without_its_catalog_fact() {
    let seed = request(
        crate::fixtures::without_builtins(),
        "select order_key from orders",
        SqlCompileIntent::Query,
    )
    .try_into_completion()
    .expect("completion seed");

    let progress = SqlCompiler::start(
        seed,
        &novarocks_sql::compiler::SqlCompileControl::unbounded(),
    )
    .expect("catalog need");

    assert!(matches!(
        &progress,
        SqlCompileProgress::Incomplete(compilation)
            if matches!(compilation.needs(), SqlNeedBatch::CatalogRelations(_))
    ));
    assert!(progress.into_complete().is_err());
}

#[test]
fn completion_state_does_not_retain_initial_runtime_control() {
    let cancellation = Arc::new(NeverCancelled);
    let weak = Arc::downgrade(&cancellation);
    let seed = request_with_control(
        crate::fixtures::without_builtins(),
        "select order_key from orders",
        SqlCompileIntent::Query,
        false,
        SqlCompileControl::new(
            None,
            Arc::clone(&cancellation) as Arc<dyn SqlCancellationObservation>,
        ),
    )
    .try_into_completion()
    .expect("completion seed");

    drop(cancellation);

    assert!(
        weak.upgrade().is_none(),
        "the completion request must release its initial runtime control"
    );
    let _ = SqlCompiler::start(
        seed,
        &novarocks_sql::compiler::SqlCompileControl::unbounded(),
    )
    .expect("the pure completion state remains usable");
}

#[test]
fn distinct_keys_follow_separate_outputs_through_distributed_topn() {
    let sql = "WITH pairs(a, b) AS (VALUES (1, 1), (1, 2), (2, 1))
        SELECT DISTINCT a AS x, a AS y
        FROM (SELECT DISTINCT a, b FROM pairs) unique_pairs
        ORDER BY x, y LIMIT 2";
    let input = request(installed![Value], sql, SqlCompileIntent::Query);
    let SqlCompileProgress::Complete(completed) = SqlCompiler::start(
        input.try_into_completion().unwrap(),
        &SqlCompileControl::unbounded(),
    )
    .expect("compile distinct aliases across hash distribution") else {
        panic!("values query requires no external inputs");
    };
    let port = completed.plan().result_port().expect("result port");
    assert_eq!(port.fields.len(), 2);
    assert_eq!(port.fields[0].alias.as_deref(), Some("x"));
    assert_eq!(port.fields[1].alias.as_deref(), Some("y"));
}

#[test]
fn expression_join_keys_allow_checked_arithmetic_and_casts() {
    let source =
        "SELECT TRY_CAST(sequential_number AS INTEGER) AS k FROM TABLE(sequence(1, 10000))";
    for (predicate, join) in [
        (
            "-CAST(lhs.k AS DECIMAL(10, 0)) = CAST(rhs.k AS DECIMAL(10, 0))",
            "HASH JOIN",
        ),
        (
            "lhs.k = rhs.k AND CAST(lhs.k AS BIGINT) + 1 = CAST(rhs.k AS BIGINT) + 1",
            "HASH JOIN",
        ),
        (
            "-CAST(lhs.k AS DECIMAL(9, 0)) = CAST(rhs.k AS DECIMAL(9, 0))",
            "HASH JOIN",
        ),
    ] {
        let sql = format!(
            "SELECT count(lhs.k), count(rhs.k) FROM ({source}) lhs JOIN ({source}) rhs ON {predicate}"
        );
        let request = request(
            installed![Numeric, Value, Aggregate],
            &sql,
            SqlCompileIntent::Explain {
                level: novarocks_sql::compiler::ExplainLevel::Normal,
                analyze: false,
            },
        );
        let control = SqlCompileControl::unbounded();
        let completed = SqlCompiler::start(request.try_into_completion().expect("seed"), &control)
            .expect("source-free compilation")
            .into_complete()
            .expect("no catalog/statistics/connector needs");
        let text = novarocks_sql::compiler::render_completed_plan_tree(
            completed.plan(),
            novarocks_sql::compiler::ExplainLevel::Normal,
            &control,
        )
        .expect("completed physical plan");
        assert!(
            text.iter().any(|line| line.contains(join)),
            "{predicate}: {text:?}"
        );
    }
}

#[test]
fn m07_scalar_root_identity_survives_owned_final_completion() {
    use novarocks_physical_plan::ResultValueDomain as D;
    use novarocks_scalar_types::{ValueKind as V, ValueLogicalType as L};
    for (sql, domain, value) in [
        (
            "select json_object('k': 1 RETURNING JSON) as j",
            D::Json,
            V::Nominal(L::Json),
        ),
        (
            "select coalesce(json_object('k': 1 RETURNING JSON), null) as j",
            D::Json,
            V::Nominal(L::Json),
        ),
        (
            "select if(true, json_object('k': 1 RETURNING JSON), null) as j",
            D::Json,
            V::Nominal(L::Json),
        ),
        (
            "select case when true then json_object('k': 1 RETURNING JSON) else null end as j",
            D::Json,
            V::Nominal(L::Json),
        ),
        (
            "with q as (select json_object('k': 1 RETURNING JSON) as j) select j from q",
            D::Json,
            V::Nominal(L::Json),
        ),
        (
            "select cast(json_object('k': 1 RETURNING JSON) as varchar) as j",
            D::Plain,
            V::String,
        ),
        (
            "select coalesce(cast(json_object('k': 1 RETURNING JSON) as varchar), 'plain') as j",
            D::Plain,
            V::String,
        ),
        (
            "select json_object('k': 1 RETURNING JSON) as j union all select null",
            D::Json,
            V::Nominal(L::Json),
        ),
    ] {
        let progress = SqlCompiler::start(
            request(installed![Value, Json], sql, SqlCompileIntent::Query)
                .try_into_completion()
                .unwrap(),
            &novarocks_sql::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
        let SqlCompileProgress::Complete(completed) = progress else {
            panic!("source-free scalar unexpectedly needs observations: {sql}");
        };
        let result = completed.plan().result_port().unwrap();
        assert_eq!(result.fields[0].domain, domain, "{sql}");
        assert_eq!(*result.fields[0].ty.value_type().kind(), value, "{sql}");
        novarocks_physical_plan::validate_plan(completed.plan()).unwrap();
    }
}
