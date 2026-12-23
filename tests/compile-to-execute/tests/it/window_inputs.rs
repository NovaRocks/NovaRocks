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

//! Actual SQL-authored Window input roots at the runtime funding boundary.

use crate::compiler_results::compiler_results;
use arrow::{
    array::{ArrayRef, Int32Array, Int64Array},
    datatypes::DataType,
    record_batch::RecordBatch,
};
use novarocks_execution::{
    exec::{
        chunk::{Chunk, ChunkSchema},
        operators::prepare_window_factory_for_test,
        pipeline::operator_factory::OperatorFactory,
    },
    runtime::layout_probe::LayoutProbe,
};
use novarocks_local_program::{ProgramNodeId, ProgramNodeKind};

use novarocks_execution::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory;
use novarocks_execution::exec::pipeline::pipeline::representation_construction_profile;
use novarocks_execution::runtime::{
    function_set::ExecutionFunctionSetBuilder,
    scalar_memory::test_support::{task_state_for_test, worker_memory_for_test},
};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use novarocks_functions::{FunctionBundleContributor, FunctionKind, PreparedPureKernel};
use std::sync::Arc;

#[test]
fn runtime_scalar_memory_actual_sql_window_target_uses_same_binding() {
    let functions = novarocks_functions::testkit::installed_bundles(&[
        &novarocks_numeric_functions::NumericFunctions,
        &novarocks_window_functions::WindowFunctions,
    ]);
    let shift = functions
        .metadata()
        .definition("bitwise_left_shift", FunctionKind::Scalar)
        .unwrap()
        .binding_declaration()
        .unwrap()
        .function_id()
        .clone();
    let source = novarocks_sql_testkit::sql_source_with_columns_in(
        functions.clone(),
        "SELECT first_value(bitwise_left_shift(v,c)) OVER () AS r FROM fixture.ndv_null_contract",
        &[("v", DataType::Int64), ("c", DataType::Int32)],
    );
    let mut found = None;
    for program in compiler_results(&source, &functions).into_values() {
        let program = Arc::new(program.unwrap());
        for (index, node) in program.graph().nodes().iter().enumerate() {
            if matches!(node.kind(), ProgramNodeKind::Analytic { .. }) {
                assert!(
                    found
                        .replace((program.clone(), ProgramNodeId::new(index)))
                        .is_none()
                );
            }
        }
    }
    let (program, node) = found.expect("actual SQL has one Analytic");
    let ProgramNodeKind::Analytic {
        input, functions, ..
    } = program.graph().nodes()[node.index()].kind()
    else {
        unreachable!()
    };
    let wanted = functions[0].args[0];
    let unit = program.unit(wanted.unit).unwrap();
    let root_use = unit.root(wanted.root).unwrap().use_id;
    assert!(
        unit.calls().iter().any(|(use_id, call)| {
            let PreparedPureKernel::Scalar(kernel) = call.prepared() else {
                return false;
            };
            *use_id == root_use
                && unit.root_of_use(*use_id) == Some(wanted.root)
                && kernel.contract().function_id() == &shift
                && kernel.invocation_resource_profile().is_some()
        }),
        "the actual Window input owns an installed covered shift"
    );
    let layout = program.graph().nodes()[input.index()].output_layout();
    let batch = RecordBatch::try_new(
        layout.schema().clone(),
        vec![
            Arc::new(Int64Array::from(vec![Some(7), None, Some(3)])) as ArrayRef,
            Arc::new(Int32Array::from(vec![1, 1, 1])) as ArrayRef,
        ],
    )
    .unwrap();
    check_window(&program, node, batch, &Int64Array::from(vec![14; 3]));
}

#[test]
fn reduce_agg_actual_window_calls_update_in_frame_order() {
    check_reduce_window(
        "SELECT reduce_agg(k,BIGINT '0',(s,v)->10*s+v,(a,b)->a/0 ORDER BY k DESC)
         OVER (ORDER BY k ROWS UNBOUNDED PRECEDING) FROM fixture.source",
        &Int64Array::from(vec![1, 12, 123]),
    );
}

#[test]
fn reduce_agg_window_recovers_a_null_slice_before_output() {
    check_reduce_window(
        "SELECT reduce_agg(k,CAST('init' AS VARCHAR),
         (s,v)->IF(v=1,CAST(NULL AS VARCHAR),IF(s IS NULL,'ok',s)),(a,b)->a)
         OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
         FROM fixture.source",
        &arrow::array::StringViewArray::from(vec!["ok"; 3]),
    );
}

fn check_reduce_window(sql: &str, expected: &dyn arrow::array::Array) {
    let source = novarocks_sql_testkit::sql_source_in(
        crate::fixtures::product_functions(),
        sql,
        DataType::Int64,
    );
    let catalog = novarocks_builtin_functions::testkit::installed_builtin_owner_catalogue();
    let programs = crate::programs::programs_with_checked_catalogue(&source, &catalog);
    let mut seen = 0;
    for program in programs.values() {
        for (index, node) in program.graph().nodes().iter().enumerate() {
            let ProgramNodeKind::Analytic {
                input, functions, ..
            } = node.kind()
            else {
                continue;
            };
            assert!(functions[0].function_order_by.is_empty());
            assert_eq!(functions[0].callbacks.len(), 2);
            let layout = program.graph().nodes()[input.index()].output_layout();
            let batch = RecordBatch::try_new(
                layout.schema().clone(),
                vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
            )
            .unwrap();
            check_window(program, ProgramNodeId::new(index), batch, expected);
            seen += 1;
        }
    }
    assert_eq!(seen, 1);
}

fn check_window(
    program: &Arc<novarocks_local_program::LocalProgram>,
    node: ProgramNodeId,
    batch: RecordBatch,
    expected: &dyn arrow::array::Array,
) {
    let ProgramNodeKind::Analytic { input, .. } = program.graph().nodes()[node.index()].kind()
    else {
        unreachable!()
    };
    let layout = program.graph().nodes()[input.index()].output_layout();
    let schema = ChunkSchema::from_compiled_layout(layout).unwrap();
    for funded in [false, true] {
        let mut builder = ExecutionFunctionSetBuilder::new();
        novarocks_aggregate_functions::AggregateFunctions
            .contribute(builder.catalog_builder_mut())
            .unwrap();
        let execution =
            QueryExecutionId::new(QueryId::new(37, 303), AttemptId::new(1).unwrap()).unwrap();
        let (runtime, binding, _pump) =
            worker_memory_for_test(Arc::new(builder.seal().unwrap()), execution);
        let task = novarocks_execution_types::TaskIdentity::new(
            execution,
            novarocks_execution_types::StageId::new(1).unwrap(),
            novarocks_execution_types::TaskId::new(1).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let state = task_state_for_test(runtime, task, funded.then_some(binding)).unwrap();
        let factory =
            prepare_window_factory_for_test(program.clone(), node, state.error_state()).unwrap();
        let mut operator = factory.create(1, 0);
        let tracker = LayoutProbe::new("window scalar funding fixture");

        // Typed construction is a separate capability from scalar query funding.
        let construction = try_runtime_input_construction_factory(
            representation_construction_profile().unwrap(),
            tracker,
            state.error_state(),
        )
        .unwrap();
        operator.set_construction_factory(construction);
        operator.prepare().unwrap();
        operator.bind_runtime_state(&state).unwrap();
        let mut processor = novarocks_execution::exec::pipeline::test_driver::TestDriver::new(
            operator.as_mut(),
            &state,
        );
        processor
            .input_without_output(
                Chunk::try_new_with_chunk_schema(batch.clone(), schema.clone()).unwrap(),
            )
            .unwrap();
        processor.signal_eos().unwrap();
        let mut offset = 0;
        for chunk in processor.collect_until_finished().unwrap() {
            let values = chunk.columns().last().unwrap();
            assert_eq!(
                values.as_ref(),
                expected.slice(offset, values.len()).as_ref()
            );
            offset += values.len();
        }
        assert_eq!(offset, expected.len());
    }
}
