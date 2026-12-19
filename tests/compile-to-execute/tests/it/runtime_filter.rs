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

//! Follow the SQL-authored shift through its original Project and the
//! separately compiled runtime-filter occurrence on the same Scan.
use arrow::datatypes::DataType;
use novarocks_aggregate_functions::AggregateFunctions;
use novarocks_execution::{
    exec::pipeline::builder::run_scan_membership_for_test,
    runtime::function_set::ExecutionFunctionSetBuilder,
};
use novarocks_expression::testkit::HarnessControl;
use novarocks_functions::{FunctionBundleContributor, testkit::installed_bundles};
use novarocks_local_program::ProgramNodeKind;
use novarocks_numeric_functions::NumericFunctions;
use novarocks_scalar_types::CompilePhase;
use novarocks_test_compile_to_execute::compiler_results::compiler_results;
use std::sync::Arc;

#[test]
fn runtime_scalar_memory_actual_scan_driver_bind_funds_original_shift_key() {
    let functions = installed_bundles(&[&NumericFunctions]);
    let authored = novarocks_sql_testkit::sql_source_with_columns_in(
        functions.clone(),
        "SELECT bitwise_left_shift(v,c) AS r FROM fixture.ndv_null_contract",
        &[("v", DataType::Int64), ("c", DataType::Int32)],
    );
    let mut found = None;
    for (fragment, program) in compiler_results(&authored, &functions) {
        let program = program.unwrap();
        if !program.scan_inputs().is_empty() {
            assert!(found.replace((fragment, Arc::new(program))).is_none());
        }
    }
    let (fragment_id, base) = found.expect("compiled Scan fragment");
    assert_eq!(base.scan_inputs().len(), 1);
    let scan = *base.scan_inputs().keys().next().unwrap();

    let ProgramNodeKind::Project { exprs, .. } =
        base.graph().nodes()[base.graph().root().index()].kind()
    else {
        panic!("actual Project source")
    };
    let [like] = &exprs[..] else {
        panic!("one shift expression")
    };
    let original = base.unit(like.unit).unwrap();
    let original_root = original.root(like.root).unwrap();
    let original_call = &original.calls()[&original_root.use_id];
    assert!(matches!(
        original
            .definitions()
            .node(original_root.definition)
            .unwrap()
            .kind(),
        novarocks_expression::StaticExprKind::BoundCall { .. }
    ));
    let invocation = &original.control_flow().uses()[&original_root.use_id];
    assert_eq!(invocation.arguments.len(), 2);
    for child in &invocation.arguments {
        let child_source = &original.control_flow().uses()[child];
        assert!(
            child_source.arguments.is_empty(),
            "this fixture requires the two original Input children"
        );
        assert!(matches!(
            original
                .definitions()
                .node(child_source.definition)
                .unwrap()
                .kind(),
            novarocks_expression::StaticExprKind::Input
        ));
        let input = original.input(*child).unwrap();
        assert!(Arc::ptr_eq(
            original.scope(input.scope).unwrap().schema(),
            base.graph().nodes()[scan.index()].output_layout().schema()
        ));
    }
    let fragment = &authored.plan().fragments()[&fragment_id];
    let local_project = &base.graph().nodes()[base.graph().root().index()];
    let [source] = local_project.physical_sources() else {
        panic!("the original Project has one physical source");
    };
    let source_project = &fragment.nodes()[&novarocks_physical_plan::NodeId::new(source.get())];
    let novarocks_physical_plan::NodeKind::Project { expressions } = &source_project.kind else {
        panic!("the original Project publishes the shift");
    };
    let [(actual_root, _)] = expressions.as_ref() else {
        panic!("the original Project publishes one expression");
    };
    let actual_root = *actual_root;
    let retained = source_project.expressions.as_ref().unwrap();
    let source_definition = retained.root(actual_root).unwrap().definition;
    assert_eq!(
        original.compiled_definition(source_definition),
        Some(original_root.definition)
    );
    let source_call = retained.definition(source_definition).unwrap();
    assert!(
        matches!(&source_call.kind, novarocks_expression_types::ExprKind::FunctionCall { function, .. }
        if &function.function_id == original_call.call_contract().function_id())
    );
    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        &HarnessControl,
        CompilePhase::LowerProgram,
    )
    .unwrap();
    let unit = novarocks_expression::compile_expr_set_pure(
        retained,
        novarocks_expression::EvaluationEnvironment {
            constants: authored.plan().constants(),
            parameters: authored.plan().parameters(),
        },
        novarocks_expression::ScopeLayouts {
            ports: original.scopes(),
            all_ports: original.scope(novarocks_expression_types::RootScope::AllPorts),
        },
        novarocks_functions::ConstantValidation::INPUT_DERIVED,
        &functions,
        &mut work,
    )
    .unwrap();
    work.finish().unwrap();
    let actual_call = &unit.calls()[&unit.root(actual_root).unwrap().use_id];
    let novarocks_functions::PreparedPureKernel::Scalar(kernel) = actual_call.prepared() else {
        panic!("actual ScalarV1 source")
    };
    assert!(kernel.invocation_resource_profile().is_some());

    let layout = base.graph().nodes()[scan.index()].output_layout();
    let batch = arrow::record_batch::RecordBatch::try_new(
        layout.schema().clone(),
        vec![
            Arc::new(arrow::array::Int64Array::from(vec![7, 3])) as arrow::array::ArrayRef,
            Arc::new(arrow::array::Int32Array::from(vec![1, 1])),
        ],
    )
    .unwrap();

    let mut worker = ExecutionFunctionSetBuilder::new();
    AggregateFunctions
        .contribute(worker.catalog_builder_mut())
        .unwrap();
    let results = run_scan_membership_for_test(
        base,
        scan,
        unit,
        actual_root,
        batch,
        &[14],
        Arc::new(worker.seal().unwrap()),
    );
    for (chunk, claims) in results {
        assert_eq!(chunk.len(), 1);
        assert_eq!(
            chunk.columns()[0]
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .unwrap()
                .iter()
                .next(),
            Some(Some(7))
        );
        assert_eq!(claims, 1, "the Scan must claim its source exactly once");
    }
}
