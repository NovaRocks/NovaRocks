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
fn inspect(source: &SqlAuthoredPhysicalPlan) -> usize {
    let mut n = 0;
    for (fragment_id, fragment) in source.plan().fragments() {
        for node in fragment.nodes().values() {
            let novarocks_physical_plan::NodeKind::Window(spec) = &node.kind else {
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
fn compile(sql: &str, fields: &[Field], expected_reads: &[&str]) {
    let source =
        sql_source_with_declared_fields_in(crate::fixtures::product_functions(), sql, fields);
    assert_eq!(inspect(&source), 2);
    let functions = novarocks_builtin_functions::testkit::installed_builtin_owner_catalogue();
    // Plan against the entire table, then check the frozen scan against
    // the columns used by the result, window arguments and ordering.
    let reads = expected_reads
        .iter()
        .map(|&name| {
            fields
                .iter()
                .find(|field| field.name() == name)
                .expect("declared window input")
                .clone()
        })
        .collect::<Vec<_>>();
    let programs = compiler_results_with_declared_read_fields(&source, &reads, &functions)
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
    for (sql, fields) in [
        (RUNNING, running_fields()),
        (TEXT_KEY, fields(true)),
        (NONNULL_INT, fields(false)),
    ] {
        let source =
            sql_source_with_declared_fields_in(crate::fixtures::product_functions(), sql, &fields);
        assert_eq!(inspect(&source), 2);
    }
}
#[test]
fn by_window_actual_compiler_required_running_int32_decimal_key() {
    compile(RUNNING, &running_fields(), &["seq", "v", "k"]);
}
#[test]
fn by_window_actual_compiler_required_nullable_decimal_value_utf8_key() {
    compile(TEXT_KEY, &fields(true), &["c0", "c1", "c2", "c3"]);
}
#[test]
fn by_window_actual_compiler_required_nonnull_int_expression_key() {
    compile(NONNULL_INT, &fields(false), &["c0", "c1", "c2"]);
}
