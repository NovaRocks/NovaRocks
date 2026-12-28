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
        operators::{prepare_project_factory_for_test, prepare_window_factory_for_test},
        pipeline::operator_factory::OperatorFactory,
    },
    runtime::layout_probe::LayoutProbe,
};
use novarocks_failure_types::{FailureClass, FailureProjection};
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
    let mut producer = None;
    for program in compiler_results(&source, &functions).into_values() {
        let program = Arc::new(program.unwrap());
        for (index, node) in program.graph().nodes().iter().enumerate() {
            if let ProgramNodeKind::Project { input, exprs, .. } = node.kind() {
                for root in exprs {
                    let unit = program.unit(root.unit).unwrap();
                    let use_id = unit.root(root.root).unwrap().use_id;
                    if unit.calls().iter().any(|(id,call)| {
                        matches!(call.prepared(),PreparedPureKernel::Scalar(kernel) if *id==use_id && kernel.contract().function_id()==&shift && kernel.invocation_resource_profile().is_some())
                    }) {
                        assert!(producer.replace((program.clone(),ProgramNodeId::new(index),*input)).is_none());
                    }
                }
            }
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
    let ProgramNodeKind::Analytic { functions, .. } = program.graph().nodes()[node.index()].kind()
    else {
        unreachable!()
    };
    let wanted = functions[0].args[0];
    let unit = program.unit(wanted.unit).unwrap();
    let root = unit.root(wanted.root).unwrap();
    assert!(unit.input(root.use_id).is_some());
    let (source, project, input) =
        producer.expect("the installed shift belongs to the upstream Project");
    let layout = source.graph().nodes()[input.index()].output_layout();
    let batch = RecordBatch::try_new(
        layout.schema().clone(),
        vec![
            Arc::new(Int64Array::from(vec![Some(7), None, Some(3)])) as ArrayRef,
            Arc::new(Int32Array::from(vec![1, 1, 1])) as ArrayRef,
        ],
    )
    .unwrap();
    check_window_input(
        &program,
        node,
        batch,
        &[&Int64Array::from(vec![14; 3])],
        Some((&source, project, input)),
        None,
    );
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
    exercise_reduce(sql, &[1, 2, 3], &[expected], 3, None);
}

#[test]
fn reduce_agg_window_resumes_the_original_callback_on_single_row_pages() {
    for (frame, values, calls) in [
        ("ROWS UNBOUNDED PRECEDING", [1, 12, 123], 3),
        ("ROWS 1 PRECEDING", [1, 12, 23], 4),
        (
            "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
            [123; 3],
            3,
        ),
    ] {
        let sql = format!(
            "SELECT reduce_agg(k,BIGINT '0',(s,v)->10*s+v,(a,b)->a/0)
                         OVER (ORDER BY k {frame}) FROM fixture.source"
        );
        exercise_reduce(
            &sql,
            &[1, 2, 3],
            &[&Int64Array::from(values.to_vec())],
            calls,
            None,
        );
    }
}

#[test]
fn reduce_agg_window_reports_the_contributing_row_and_the_output_frame() {
    for (frame, values, output) in [
        ("ROWS UNBOUNDED PRECEDING", vec![1, 12], 2),
        (
            "ROWS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING",
            vec![12],
            1,
        ),
    ] {
        let sql = format!(
            "SELECT reduce_agg(k,BIGINT '0',(s,v)->IF(v=3, s/(v-v),10*s+v),(a,b)->a)
                         OVER (ORDER BY k {frame}) FROM fixture.source"
        );
        exercise_reduce(
            &sql,
            &[1, 2, 3, 4],
            &[&Int64Array::from(values)],
            3,
            Some(CallbackFailure {
                output,
                class: FailureClass::Data,
                at_update: true,
            }),
        );
    }
}

#[derive(Clone, Copy)]
struct CallbackFailure {
    output: usize,
    class: FailureClass,
    at_update: bool,
}

#[test]
fn reduce_agg_window_observes_a_null_update_at_the_original_operation() {
    use arrow::array::StringViewArray;
    let primitive =
        "SELECT reduce_agg(k,BIGINT '0',(s,v)->IF(v=3,CAST(NULL AS BIGINT),10*s+v),(a,b)->a)
                  OVER (ORDER BY k ROWS UNBOUNDED PRECEDING) FROM fixture.source";
    let strings = "SELECT reduce_agg(k,CAST('init' AS VARCHAR),
                   (s,v)->IF(v=3,CAST(NULL AS VARCHAR),IF(s IS NULL,'ok',s)),(a,b)->a)
                   OVER (ORDER BY k ROWS UNBOUNDED PRECEDING) FROM fixture.source";
    let failure = CallbackFailure {
        output: 2,
        class: FailureClass::Invariant,
        at_update: true,
    };
    exercise_reduce(
        primitive,
        &[1, 2, 3, 4],
        &[&Int64Array::from(vec![1, 12])],
        3,
        Some(failure),
    );
    exercise_reduce(
        strings,
        &[1, 2, 3, 4],
        &[&StringViewArray::from(vec!["init"; 2])],
        3,
        Some(CallbackFailure {
            at_update: false,
            ..failure
        }),
    );
    // A slice can recover before the first finish when the whole frame is known.
    exercise_reduce(
        &strings.replace(
            "ROWS UNBOUNDED PRECEDING",
            "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
        ),
        &[1, 2, 3, 4],
        &[&StringViewArray::from(vec!["ok"; 4])],
        4,
        None,
    );
}

#[test]
fn reduce_agg_windows_keep_separate_bodies_and_restart_each_partition() {
    let sql = "SELECT reduce_agg(k,BIGINT '0',(s,v)->10*s+v,(a,b)->a) OVER w,
                    reduce_agg(k,BIGINT '0',(s,v)->100*s+v,(a,b)->a) OVER w
             FROM fixture.source WINDOW w AS (PARTITION BY k ROWS UNBOUNDED PRECEDING)";
    exercise_reduce(
        sql,
        &[1, 1, 2, 2],
        &[
            &Int64Array::from(vec![1, 11, 2, 22]),
            &Int64Array::from(vec![1, 101, 2, 202]),
        ],
        8,
        None,
    );
}

fn exercise_reduce(
    sql: &str,
    keys: &[i64],
    expected: &[&dyn arrow::array::Array],
    calls: usize,
    fail_at: Option<CallbackFailure>,
) {
    // Use normal folding so the typed initial state is a bound constant.
    // The separate shift test exercises a computed upstream input.
    let source = novarocks_sql_testkit::sql_source_with_folding_in(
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
            assert_eq!(functions.len(), expected.len());
            for function in functions {
                assert!(function.function_order_by.is_empty());
                assert_eq!(function.callbacks.len(), 2);
            }
            let layout = program.graph().nodes()[input.index()].output_layout();
            let batch = RecordBatch::try_new(
                layout.schema().clone(),
                vec![Arc::new(Int64Array::from(keys.to_vec()))],
            )
            .unwrap();
            check_window_input(
                program,
                ProgramNodeId::new(index),
                batch,
                expected,
                None,
                Some((calls, fail_at)),
            );
            seen += 1;
        }
    }
    assert_eq!(seen, 1);
}

fn check_window_input(
    program: &Arc<novarocks_local_program::LocalProgram>,
    node: ProgramNodeId,
    batch: RecordBatch,
    expected: &[&dyn arrow::array::Array],
    producer: Option<(
        &Arc<novarocks_local_program::LocalProgram>,
        ProgramNodeId,
        ProgramNodeId,
    )>,
    callbacks: Option<(usize, Option<CallbackFailure>)>,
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
        let factory = prepare_window_factory_for_test(program.clone(), node, state.error_state())
            .unwrap()
            .with_test_output_rows(std::num::NonZeroU32::MIN);
        let mut operator = factory.create(1, 0);
        let tracker = LayoutProbe::new("window scalar funding fixture");

        // Typed construction is a separate capability from scalar query funding.
        let construction = try_runtime_input_construction_factory(
            representation_construction_profile().unwrap(),
            tracker,
            state.error_state(),
        )
        .unwrap();
        let input = if let Some((source, project, input)) = producer {
            let raw_schema = ChunkSchema::from_compiled_layout(
                source.graph().nodes()[input.index()].output_layout(),
            )
            .unwrap();
            let raw = Chunk::try_new_with_chunk_schema(batch.clone(), raw_schema).unwrap();
            let factory = prepare_project_factory_for_test(
                source.clone(),
                Some(project),
                state.error_state(),
            )
            .unwrap();
            let mut project = factory.create(1, 0);
            project.set_construction_factory(construction.clone());
            project.bind_runtime_state(&state).unwrap();
            project.prepare().unwrap();
            let mut projected = novarocks_execution::exec::pipeline::test_driver::TestDriver::new(
                project.as_mut(),
                &state,
            )
            .input_and_collect(raw)
            .unwrap();
            assert_eq!(projected.len(), 1);
            let projected = projected.pop().unwrap();
            let batch = RecordBatch::try_new(layout.schema().clone(), projected.columns().to_vec())
                .unwrap();
            Chunk::try_new_with_chunk_schema(batch, schema.clone()).unwrap()
        } else {
            Chunk::try_new_with_chunk_schema(batch.clone(), schema.clone()).unwrap()
        };
        operator.set_construction_factory(construction);
        operator.prepare().unwrap();
        operator.bind_runtime_state(&state).unwrap();
        let mut processor = factory.test_driver(operator.as_mut());
        factory.take_test_callback_counts();
        let output = if let Some((_, Some(fault))) = callbacks {
            let position = fault.output;
            let part = |offset| {
                Chunk::try_new_with_chunk_schema(
                    input.record_batch().slice(offset, 2),
                    schema.clone(),
                )
                .unwrap()
            };
            // The callback overload requires a closed partition. Once closed,
            // successful one-row pages precede the first required error.
            processor.input_without_output(part(0)).unwrap();
            processor.input_without_output(part(2)).unwrap();
            processor.signal_eos().unwrap();
            let output = (0..position)
                .map(|_| {
                    processor
                        .advance_to_boundary()
                        .unwrap()
                        .output
                        .expect("completed prefix page")
                })
                .collect::<Vec<_>>();
            let failure = match processor.advance_to_boundary() {
                Err(failure) => failure,
                Ok(_) => panic!("expected the required callback failure"),
            };
            assert_eq!(failure.failure_fact().class(), fault.class);
            let site = failure
                .window_site()
                .expect("expression failure belongs to a frame");
            assert_eq!(site.context.call_ordinal(), 0);
            assert_eq!(site.row.position, position);
            let raw = site.row.frame.raw();
            assert_eq!((raw.start, raw.end), (0, 3));
            assert_eq!(
                site.contribution.map(|source| (source.batch, source.row)),
                fault.at_update.then_some((1, 0))
            );
            assert!(failure.same_occurrence(&processor.signal_eos().unwrap_err()));
            output
        } else {
            let mut output = processor.input_and_collect(input).unwrap();
            processor.signal_eos().unwrap();
            output.extend(processor.collect_until_finished().unwrap());
            output
        };
        if let Some((calls, _)) = callbacks {
            assert_eq!(factory.take_test_callback_counts(), [calls, 0]);
        }
        let mut offset = 0;
        for chunk in output {
            assert_eq!(chunk.len(), 1);
            let start = chunk.columns().len() - expected.len();
            for (values, expected) in chunk.columns()[start..].iter().zip(expected) {
                assert_eq!(
                    values.as_ref(),
                    expected.slice(offset, values.len()).as_ref()
                );
            }
            offset += chunk.len();
        }
        assert!(expected.iter().all(|values| values.len() == offset));
    }
}
