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
//! Real SQL fact/resume sources and complete BY window compilation oracles.
use crate::compiler_results::compiler_results_with_declared_read_fields;
use arrow::datatypes::{DataType, Field};
use novarocks_physical_plan::{
    AnnotationSubject, Fragment, NodeKind, PhysicalPlan, ValueId, ValueOrigin, expression_value,
};
use novarocks_sql::compiler::SqlAuthoredPhysicalPlan;
use novarocks_sql_testkit::sql_source_with_declared_fields_in;

fn fields(nullable: bool) -> Vec<Field> {
    vec![
        Field::new("c0", DataType::Int32, nullable),
        Field::new("c1", DataType::Int32, nullable),
        Field::new("c2", DataType::Decimal128(7, 2), nullable),
        Field::new("c3", DataType::Utf8, nullable),
    ]
}
fn running_fields() -> Vec<Field> {
    vec![
        Field::new("seq", DataType::Int32, true),
        Field::new("v", DataType::Int32, true),
        Field::new("k", DataType::Decimal128(18, 9), true),
        Field::new("neg_k", DataType::Decimal128(18, 9), true),
        Field::new("d", DataType::Decimal128(18, 9), true),
    ]
}
fn column_name<'a>(plan: &'a PhysicalPlan, fragment: &Fragment, value: ValueId) -> &'a str {
    plan.annotations()
        .iter()
        .find(|annotation| {
            annotation.subject == AnnotationSubject::Value(fragment.id(), value)
                && annotation.key.as_ref() == "sql.display_name"
        })
        .expect("named source column")
        .value
        .rsplit('.')
        .next()
        .unwrap()
}

#[derive(Clone, Copy)]
enum Key {
    Column(&'static str),
    Computed,
}

fn check_key<'a>(plan: &'a PhysicalPlan, mut fragment: &'a Fragment, mut value: ValueId, key: Key) {
    while let ValueOrigin::ExchangeImport { edge, source_value } = fragment.values()[&value].origin
    {
        let edge = &plan.edges()[&edge];
        assert!(
            edge.destination
                .receive_mapping
                .contains(&(source_value, value))
        );
        fragment = &plan.fragments()[&edge.source.fragment];
        value = source_value;
    }
    match (key, &fragment.values()[&value].origin) {
        (Key::Column(name), ValueOrigin::ConnectorField { .. }) => {
            assert_eq!(column_name(plan, fragment, value), name);
        }
        (Key::Computed, ValueOrigin::Expr { node, root }) => {
            let NodeKind::Project { expressions } = &fragment.nodes()[node].kind else {
                panic!("expected the BY key to be evaluated by a Project");
            };
            assert!(expressions.contains(&(*root, value)));
            let definition = fragment.root_expression(*node, *root).unwrap();
            assert!(definition.kind.input_value().is_none());
        }
        (_, origin) => panic!("unexpected BY key producer: {origin:?}"),
    }
}

fn inspect(source: &SqlAuthoredPhysicalPlan, key: Key) -> usize {
    let plan = source.plan();
    let mut n = 0;
    for (fragment_id, fragment) in plan.fragments() {
        for node in fragment.nodes().values() {
            let NodeKind::Window(spec) = &node.kind else {
                continue;
            };
            for source in &spec.calls {
                let function = &source.binding;
                let Some(binding) = &source.aggregate_binding else {
                    continue;
                };
                let args = &source.arguments;
                let frame = &source.frame;
                let function_order_by = &source.order_by;
                if !matches!(
                    function.function_id.as_str(),
                    "builtin.aggregate/max_by/v1" | "builtin.aggregate/min_by/v1"
                ) {
                    continue;
                }
                n += 1;
                println!(
                    "actual BY window fragment={fragment_id:?} node={:?} function={function:?} binding={binding:?} args={args:?} frame={frame:?} function_order={function_order_by:?} result={:?}",
                    node.id, function.result_type
                );
                assert_eq!(args.len(), 2);
                let key_value = expression_value(fragment, node.id, args[1])
                    .expect("the window reads its BY key from an input column");
                check_key(plan, fragment, key_value, key);
                assert_eq!(function.kind, novarocks_functions::FunctionKind::Aggregate);
                assert_eq!(
                    binding.phase,
                    novarocks_physical_plan::AggregatePhase::Single
                );
                assert!(function_order_by.is_empty());
                assert!(function.result_type.nullable());
            }
        }
    }
    n
}
fn compile(sql: &str, fields: &[Field], read_names: &[&str], key: Key) {
    let source =
        sql_source_with_declared_fields_in(crate::fixtures::product_functions(), sql, fields);
    assert_eq!(inspect(&source, key), 2);
    // Analyze against the complete table, then freeze the exact scan columns
    // from the independent declarations, including their original nullability.
    let plan = source.plan();
    let mut scans = plan.fragments().values().flat_map(|fragment| {
        fragment
            .nodes()
            .values()
            .filter_map(move |node| match &node.kind {
                NodeKind::Scan {
                    connector_outputs, ..
                } => Some((fragment, connector_outputs)),
                _ => None,
            })
    });
    let (fragment, outputs) = scans.next().expect("one original table scan");
    assert!(scans.next().is_none());
    let actual = outputs
        .iter()
        .map(|(_, value)| column_name(plan, fragment, *value))
        .collect::<Vec<_>>();
    assert_eq!(actual, read_names);
    let read_fields = read_names
        .iter()
        .map(|&name| {
            fields
                .iter()
                .find(|field| field.name() == name)
                .unwrap()
                .clone()
        })
        .collect::<Vec<_>>();
    let functions = novarocks_builtin_functions::testkit::installed_builtin_owner_catalogue();
    let programs = compiler_results_with_declared_read_fields(&source, &read_fields, &functions)
        .into_iter()
        .map(|(id, result)| (id, result.unwrap()))
        .collect::<std::collections::BTreeMap<_, _>>();
    assert!(!programs.is_empty());
    assert!(programs.values().any(
        |program| program.graph().nodes().iter().any(|node| matches!(
            node.kind(),
            novarocks_local_program::ProgramNodeKind::Analytic { .. }
        ))
    ));
}

const RUNNING: &str = "SELECT seq,\n       max_by(v,k) OVER (ORDER BY seq ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS max_v,\n       min_by(v,k) OVER (ORDER BY seq ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS min_v\nFROM fixture.max_min_by_null_value ORDER BY seq;";
const TEXT_KEY: &str = "WITH SESSION new_planner_agg_stage = '1' select /*+ SET_VAR(new_planner_agg_stage='1') */\n  c0, max_by(c2, concat(coalesce(CAST(c2 AS VARCHAR),'NULL'), c3)) over(partition by c1) a, min_by(c2, concat(coalesce(CAST(c2 AS VARCHAR),'NULL'), c3)) over(partition by c1) b from t0;";
const NONNULL_INT: &str = "WITH SESSION new_planner_agg_stage = '1' select /*+ SET_VAR(new_planner_agg_stage='1') */\n  c2, max_by(c0, coalesce(c0,0) * 1000 + c1) over(partition by c2) a, min_by(c0, coalesce(c0,0) * 1000 + c1) over(partition by c2) b from t0;";

#[test]
fn by_window_sql_source_required_three_case_full_binding_receipts() {
    for (sql, fields, key) in [
        (RUNNING, running_fields(), Key::Column("k")),
        (TEXT_KEY, fields(true), Key::Computed),
        (NONNULL_INT, fields(false), Key::Computed),
    ] {
        let source =
            sql_source_with_declared_fields_in(crate::fixtures::product_functions(), sql, &fields);
        assert_eq!(inspect(&source, key), 2);
    }
}
#[test]
fn by_window_actual_compiler_required_running_int32_decimal_key() {
    compile(
        RUNNING,
        &running_fields(),
        &["seq", "v", "k"],
        Key::Column("k"),
    );
}
#[test]
fn by_window_actual_compiler_required_nullable_decimal_value_utf8_key() {
    compile(
        TEXT_KEY,
        &fields(true),
        &["c0", "c1", "c2", "c3"],
        Key::Computed,
    );
}
#[test]
fn by_window_actual_compiler_required_nonnull_int_expression_key() {
    compile(
        NONNULL_INT,
        &fields(false),
        &["c0", "c1", "c2"],
        Key::Computed,
    );
}

#[test]
fn count_windows_keep_distinct_separate_from_input_order() {
    use novarocks_local_program::{ProgramNodeKind, WindowFunctionKind};

    let source = novarocks_sql_testkit::sql_source_with_folding_in(
        crate::fixtures::product_functions(),
        "SELECT count(k) OVER w, count(DISTINCT k ORDER BY k + 1) OVER w,
                count_if(DISTINCT k > 0) OVER w
         FROM fixture.source WINDOW w AS (ORDER BY k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
        DataType::Int64,
    );
    let catalog = novarocks_builtin_functions::testkit::installed_builtin_owner_catalogue();
    let programs = crate::programs::programs_with_checked_catalogue(&source, &catalog);
    let mut distinct = Vec::new();
    for program in programs.values() {
        for node in program.graph().nodes() {
            if let ProgramNodeKind::Analytic { functions, .. } = node.kind() {
                for function in functions {
                    let WindowFunctionKind::Prepared {
                        aggregate_order: Some(order),
                    } = &function.kind
                    else {
                        panic!("expected a prepared aggregate window");
                    };
                    assert!(function.function_order_by.is_empty());
                    assert_eq!(function.return_type, DataType::Int64);
                    assert_eq!(function.args.len(), 1);
                    distinct.push(order.is_distinct);
                }
            }
        }
    }
    distinct.sort_unstable();
    assert_eq!(distinct, [false, true, true]);
}

#[test]
fn row_extrema_admit_the_window_carrier_only_with_over() {
    use novarocks_local_program::ProgramNodeKind;
    use novarocks_sql::analyze_error::AnalyzeErrorKind;
    use novarocks_sql::compiler::{SqlCompileError, SqlCompileProgressError};
    use novarocks_sql_testkit::{
        sql_source_with_folding_in, try_sql_source_with_declared_fields_in,
    };

    let input = "FROM (SELECT k, CAST(ROW(k, k + 1) AS ROW(a BIGINT, b BIGINT)) AS r FROM fixture.source) t";
    let source = sql_source_with_folding_in(
        crate::fixtures::product_functions(),
        &format!(
            "SELECT min(r) OVER w, max(r) OVER w {input} WINDOW w AS (ORDER BY k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)"
        ),
        DataType::Int64,
    );
    let catalog = novarocks_builtin_functions::testkit::installed_builtin_owner_catalogue();
    let programs = crate::programs::programs_with_checked_catalogue(&source, &catalog);
    let mut calls = 0;
    for program in programs.values() {
        for node in program.graph().nodes() {
            if let ProgramNodeKind::Analytic { functions, .. } = node.kind() {
                calls += functions.len();
            }
        }
    }
    assert_eq!(calls, 2);

    for name in ["min", "max"] {
        let failure = try_sql_source_with_declared_fields_in(
            crate::fixtures::product_functions(),
            &format!("SELECT {name}(r) {input}"),
            &[Field::new("k", DataType::Int64, false)],
        )
        .unwrap_err();
        let SqlCompileProgressError::Compile(SqlCompileError::Analyze(error)) = failure else {
            panic!("expected ordinary aggregate carrier refusal: {failure:?}")
        };
        assert_eq!(error.kind(), AnalyzeErrorKind::UnavailableImplementation);
        assert!(
            error
                .message()
                .contains(&format!("builtin.aggregate/{name}/"))
        );
    }
}
