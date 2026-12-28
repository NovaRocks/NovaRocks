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

//! Actual LocalCompiler window binding, runtime allocator, and output custody.
use super::super::window_fixture::window_catalog_from_actual;
use super::*;
use crate::exec::pipeline::test_driver::TestDriver;
#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use crate::runtime::task::ExecutionFailureCause;
use novarocks_functions::FunctionKind;

fn source(rows: &[Row], running: bool) -> (Arc<LocalProgram>, RecordBatch) {
    use WindowBound::{CurrentRow, UnboundedPreceding};
    let shape = Shape {
        partition: vec![],
        order: vec![key(O, true, true)],
        calls: ["max_by", "min_by"]
            .into_iter()
            .map(|name| {
                let call = Call::aggregate(name, &[Arg::Column(X), Arg::Column(O)]);
                if running {
                    call.framed(WindowFrameUnits::Rows, UnboundedPreceding, CurrentRow)
                } else {
                    call.framed(
                        WindowFrameUnits::Rows,
                        UnboundedPreceding,
                        WindowBound::UnboundedFollowing,
                    )
                }
            })
            .collect(),
    };
    let actual = crate::test_catalogue::metadata(&[&crate::test_catalogue::AggregateFunctions]);
    let catalog = window_catalog_from_actual(
        &[
            ("max_by", FunctionKind::Aggregate),
            ("min_by", FunctionKind::Aggregate),
        ],
        &actual,
    );
    let program = compile(package(rows, 3, &shape, &catalog, 1), &catalog, 1);
    let (_, schema) = analytic(&program);
    let batch = sorted_input(rows, &shape, schema);
    (program, batch)
}
fn operator(
    program: &Arc<LocalProgram>,
    tracker: Option<Arc<LayoutProbe>>,
) -> Box<dyn crate::exec::pipeline::operator::Operator> {
    let (node, _) = analytic(program);
    let factory = WindowOperatorFactory::try_new(
        Arc::clone(program),
        node,
        Arc::new(RuntimeErrorState::default()),
    )
    .unwrap();
    let mut operator = factory.create(1, 0);
    if let Some(probe) = tracker {
        operator.set_construction_factory(
            super::super::aggregate_fixture::runtime_construction_factory(
                probe,
                Arc::new(RuntimeErrorState::default()),
            ),
        );
    }
    operator
}
fn chunk(program: &LocalProgram, batch: RecordBatch) -> Chunk {
    let (node, _) = analytic(program);
    let ProgramNodeKind::Analytic { input, .. } = program.graph().nodes()[node.index()].kind()
    else {
        unreachable!()
    };
    let schema =
        ChunkSchema::from_compiled_layout(program.graph().nodes()[input.index()].output_layout())
            .unwrap();
    Chunk::try_new_with_chunk_schema(batch, schema).unwrap()
}
#[test]
fn by_window_compiled_actual_owner_frame_null_winner_and_last_array_drop() {
    let rows = vec![
        vec![Some(1), Some(1), Some(4)],
        vec![Some(1), Some(2), None],
        vec![Some(1), Some(3), Some(9)],
    ];
    for running in [false, true] {
        let (program, batch) = source(&rows, running);
        for step in [1, 2, 3] {
            for limit in [WorkPages::ENGINE.output_rows(), NonZeroU32::MIN] {
                let tracker = LayoutProbe::new("actual tracked BY window");
                let inputs = LayoutProbe::new("original BY input");
                tracker.reject_above(64 * 1024 * 1024);
                let state = RuntimeState::default();
                let mut operator =
                    unprepared_window_operator(&program, limit, tracker.clone(), &state);
                operator.prepare().unwrap();
                let mut processor =
                    TestDriver::with_pages(operator.as_mut(), state.error_state(), pages(limit));
                for offset in (0..3).step_by(step) {
                    let mut input = chunk(&program, batch.slice(offset, step.min(3 - offset)));
                    input.attach_test_source(&inputs);
                    processor.input_without_output(input).unwrap();
                }
                assert!(inputs.current() > 0);
                processor.signal_eos().unwrap();
                // Short source runs share an engine page. At the one-row
                // limit each run transfers directly, even for split inputs.
                let mut outputs = processor.collect_until_finished().unwrap();
                let lengths: &[usize] = if limit == NonZeroU32::MIN {
                    &[1, 1, 1]
                } else {
                    &[3]
                };
                assert_eq!(outputs.iter().map(Chunk::len).collect::<Vec<_>>(), lengths);
                let values = |column: usize| {
                    outputs
                        .iter()
                        .flat_map(|output| {
                            output
                                .record_batch()
                                .column(column)
                                .as_any()
                                .downcast_ref::<Int64Array>()
                                .unwrap()
                                .iter()
                        })
                        .collect::<Vec<_>>()
                };
                assert_eq!(values(O), [Some(1), Some(2), Some(3)]);
                assert_eq!(
                    values(3),
                    if running {
                        vec![Some(4), None, Some(9)]
                    } else {
                        vec![Some(9); 3]
                    }
                );
                assert_eq!(values(4), vec![Some(4); 3]);
                let output = outputs.pop().unwrap();
                drop(outputs);
                let copied = step < 3 && limit != NonZeroU32::MIN;
                let original = batch.column(O).to_data().buffers()[0].data_ptr();
                let order = output.columns()[O].to_data().buffers()[0].clone();
                assert_eq!(order.data_ptr() != original, copied);
                let data = output.record_batch().column(3).to_data();
                let payload = data.buffers()[0].clone();
                drop(processor);
                drop(operator);
                assert!(tracker.current() > 0);
                drop(output);
                drop(data);
                assert_eq!(inputs.current() > 0, !copied);
                drop(order);
                if copied {
                    // Arrow concat made an independent allocation. The original
                    // source and construction loans must already be gone.
                    assert_eq!(tracker.current(), 0);
                } else {
                    assert!(
                        tracker.current() > 0,
                        "last BY buffer retains its admitted payload"
                    );
                }
                assert_eq!(payload.typed_data::<i64>().last(), Some(&9));
                drop(payload);
                assert_eq!(inputs.current(), 0);
                assert_eq!(tracker.current(), 0);
                assert!(tracker.peak() > 0);
            }
        }
    }
}
#[test]
fn window_output_schema_outlives_program_and_releases_at_last_schema_reference() {
    let (program, batch) = source(&[vec![Some(1), Some(1), Some(4)]], false);
    let program_weak = Arc::downgrade(&program);
    let tracker = LayoutProbe::new("independent window output schema");
    tracker.reject_above(64 * 1024 * 1024);
    let mut operator = operator(&program, Some(tracker.clone()));
    operator.prepare().unwrap();
    let state = RuntimeState::default();
    let mut processor = TestDriver::new(operator.as_mut(), &state);
    processor
        .input_without_output(chunk(&program, batch))
        .unwrap();
    processor.signal_eos().unwrap();
    let output = processor
        .advance_to_boundary()
        .map(|step| step.output)
        .unwrap()
        .unwrap();
    let schema = output.chunk_schema_ref();
    assert!(schema.is_typed());
    assert!(schema.arrow_schema_ref().metadata().as_arc().is_none());
    assert!(
        schema
            .slots()
            .iter()
            .all(|slot| slot.field_ref().metadata().as_arc().is_none())
    );
    drop(output);
    drop(processor);
    drop(operator);
    drop(program);
    assert!(
        program_weak.upgrade().is_none(),
        "schema does not retain the program"
    );
    assert!(
        tracker.current() > 0,
        "schema retains its original creation responsibility"
    );
    let last = schema.clone();
    drop(schema);
    assert!(tracker.current() > 0);
    drop(last);
    assert_eq!(tracker.current(), 0);
}

#[test]
fn by_window_prepare_refusal_precedes_input_and_preserves_original_cause() {
    use crate::exec::pipeline::operator::ConstructionFailure;
    let (program, batch) = source(&[vec![Some(1), Some(1), Some(4)]], false);
    for install in [false, true] {
        let tracker = LayoutProbe::new("refused actual window schema");
        let mut operator = operator(&program, install.then(|| tracker.clone()));
        tracker.reject_above(tracker.current() + 1);
        let first = operator.prepare().unwrap_err();
        match first.cause() {
            ExecutionFailureCause::Construction(ConstructionFailure::MissingOwner) if !install => {}
            ExecutionFailureCause::Construction(ConstructionFailure::Memory(_)) if install => {}
            other => panic!("exact original construction refusal: {other:?}"),
        }
        assert_eq!(operator.prepare().unwrap_err(), first);
        let state = RuntimeState::default();
        let mut processor = TestDriver::new(operator.as_mut(), &state);
        assert!(processor.drive().unwrap_err().same_occurrence(&first));
        assert_eq!(
            processor
                .input_without_output(chunk(&program, batch.clone()))
                .unwrap_err(),
            first
        );
        assert_eq!(
            processor
                .advance_to_boundary()
                .map(|step| step.output)
                .unwrap_err(),
            first
        );
        assert_eq!(processor.signal_eos().unwrap_err(), first);
        drop(processor);
        drop(operator);
        assert_eq!(tracker.current(), 0);
    }
}
#[test]
fn by_window_compiled_original_output_validator_keeps_full_text_and_check_order() {
    use crate::exec::chunk::{ChunkSchema, ChunkSlotSchema};
    use crate::exec::operators::analytic_shared::validate_analytic_output_columns_typed;
    use arrow::datatypes::{DataType, Field};
    use novarocks_local_program::SlotId;
    let schema = Arc::new(
        ChunkSchema::try_new(vec![ChunkSlotSchema::new_with_field(
            SlotId::new(7),
            Field::new("original", DataType::Int64, true),
            None,
            None,
        )])
        .unwrap(),
    );
    let values: Vec<ArrayRef> = vec![Arc::new(arrow::array::Int32Array::from(vec![1, 2]))];
    let error = validate_analytic_output_columns_typed(&values, &schema, 3).unwrap_err();
    assert_eq!(error.output_ordinal(), Some(0));
    assert_eq!(
        error.to_string(),
        "analytic output length mismatch at column 0: expected_rows=3 actual=2"
    );
    let error = validate_analytic_output_columns_typed(&values, &schema, 2).unwrap_err();
    assert_eq!(
        error.to_string(),
        "analytic output type mismatch at column 0: descriptor=Int64 actual=Int32"
    );
    let error = validate_analytic_output_columns_typed(&[], &schema, 2).unwrap_err();
    assert_eq!(error.output_ordinal(), None);
    assert_eq!(
        error.to_string(),
        "analytic output column count mismatch: descriptor=1 actual=0"
    );
}

mod source_custody_tests;

mod output_boundaries_tests;
