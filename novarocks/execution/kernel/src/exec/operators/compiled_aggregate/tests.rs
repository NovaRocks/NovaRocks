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

use super::aggregate_fixture::{
    CallSpec, add_aggregate, aggregate_catalog, bind, compile, extrema_catalog, finish, packages,
    values,
};
use super::family_fixture::{FixtureControl, int64};
use super::*;
#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use crate::runtime::task::{ExecutionFailureCause, PipelineOperation};
use arrow::array::{Array, Int64Array};
use novarocks_expression::RequiredExpressionRowError;
use novarocks_functions::PureKernelAbi;
use novarocks_physical_plan::{
    AggregateCallId, AggregateGrouping, AggregatePhase, FragmentId, FragmentSink, PlanVersionId,
    ResultField, ResultPort,
};

fn processor() -> (
    CompiledAggregateProcessor,
    Chunk,
    Arc<RuntimeErrorState>,
    Arc<LayoutProbe>,
) {
    processor_for_count(false)
}
fn processor_for_count(
    distinct: bool,
) -> (
    CompiledAggregateProcessor,
    Chunk,
    Arc<RuntimeErrorState>,
    Arc<LayoutProbe>,
) {
    processor_for_key_count(
        distinct,
        int64(false),
        &[
            vec![crate::exec::operators::family_fixture::constant_sources::i64(1)],
            vec![crate::exec::operators::family_fixture::constant_sources::i64(2)],
        ],
    )
}
fn processor_for_key_count(
    distinct: bool,
    key_type: FunctionValueType,
    literal_rows: &[Vec<novarocks_functions::ConstantValue>],
) -> (
    CompiledAggregateProcessor,
    Chunk,
    Arc<RuntimeErrorState>,
    Arc<LayoutProbe>,
) {
    let fixture_sources = crate::exec::operators::family_fixture::constant_sources::Sources::new();
    let parameters = novarocks_scalar_types::SemanticParameters::try_new([]).unwrap();

    let catalog = if distinct {
        aggregate_catalog(&[
            ("count", PureKernelAbi::AggregateWindowV1),
            ("multi_distinct_count", PureKernelAbi::AggregateV1),
        ])
    } else {
        extrema_catalog()
    };
    let count = if distinct {
        bind(&catalog, "multi_distinct_count", &[int64(false)])
    } else {
        bind(&catalog, "count", &[])
    };
    let fragment = FragmentId::new(1);
    let mut builder =
        crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
            fragment,
            &fixture_sources,
        );
    let source = builder.reserve_node_id().unwrap();
    let keys = values(
        &mut builder,
        source,
        std::slice::from_ref(&key_type),
        literal_rows,
    );
    let (node, _) = add_aggregate(
        &mut builder,
        source,
        &keys,
        &[CallSpec {
            bound: &count,
            phase: AggregatePhase::Single,
            id: AggregateCallId::new(1),
            arguments: if distinct { vec![keys[0]] } else { Vec::new() },
            distinct: false,
        }],
        AggregateGrouping::Complete,
    );
    let definition = finish(
        builder,
        node,
        FragmentSink::Result,
        1,
        &catalog,
        &parameters,
    );
    let output = definition.nodes()[&node].output.clone();
    let mut plan = crate::exec::operators::family_fixture::constant_sources::PlanBuilder::new(
        PlanVersionId::try_new([101; 16]).unwrap(),
        &fixture_sources,
    )
    .with_semantic_parameters(parameters.clone());
    plan.add_fragment(definition).unwrap();
    plan.set_result_port(ResultPort {
        fragment,
        fields: output
            .columns
            .iter()
            .zip([key_type, count.result_type()])
            .enumerate()
            .map(|(ordinal, (value, ty))| ResultField {
                domain: crate::test_result_domain::result_value_domain(&ty),
                name: format!("c{ordinal}").into_boxed_str(),
                alias: None,
                value: *value,
                ty,
            })
            .collect::<Vec<_>>()
            .into_boxed_slice(),
        output,
    })
    .unwrap();
    let plan = plan.finish_observed(&FixtureControl).unwrap();
    let package = packages(&plan).remove(&fragment).unwrap();
    let program = compile(package, &catalog, 1, true);
    let source = program
        .graph()
        .nodes()
        .iter()
        .find(|node| matches!(node.kind(), ProgramNodeKind::Values { .. }))
        .unwrap();
    let ProgramNodeKind::Values { values } = source.kind() else {
        unreachable!()
    };
    let input = Chunk::new_with_chunk_schema(
        values.batch().unwrap().clone(),
        ChunkSchema::from_compiled_layout(source.output_layout()).unwrap(),
    );
    let node = program.graph().root();
    let error = Arc::new(RuntimeErrorState::default());
    let factory =
        CompiledAggregateProcessorFactory::try_new(program, node, Arc::clone(&error)).unwrap();
    let tracker = LayoutProbe::new("CompiledAggregateFailureLatchTest");
    let mut processor = CompiledAggregateProcessor {
        name: factory.name,
        program: factory.program,
        sites: factory.sites,
        group_roots: factory.groups,
        calls: factory.calls,
        key_types: factory.key_types,
        output_layout: factory.output_layout,
        output_role: factory.output_role,
        output: None,
        direct_intermediate: factory.direct_intermediate,
        direct_input: None,
        construction: None,
        control: RuntimeKernelControl::new(Arc::clone(&error)),

        instances: None,
        key_table: None,
        states: None,
        groups: 0,
        emission: None,
        failed: None,
        topn: None,
    };

    processor.control.observe_allocations(tracker.clone());
    processor.set_construction_factory(super::aggregate_fixture::runtime_construction_factory(
        Arc::clone(&tracker),
        Arc::clone(&error),
    ));
    processor
        .prepare()
        .expect("prepare actual aggregate schema");
    (processor, input, error, tracker)
}
#[test]
fn aggregate_filter_pairs_original_rows_with_compact_groups() {
    let (processor, _, _, _) = processor();
    let schema = processor.prepared_output().unwrap();
    let owner = processor.control.construction_owner(schema).unwrap();
    let mut scratch = AggregateFilterScratch::default();
    let groups = [0, 2, 1, 2, 0];
    let mask = BooleanArray::from(vec![None, Some(true), Some(false), Some(true), Some(true)]);
    let (selection, compact) = scratch
        .select(&mask, &groups, owner.as_ref(), &processor.control)
        .unwrap();
    assert_eq!(selection.iter().collect::<Vec<_>>(), [1, 3, 4]);
    assert_eq!(compact, [2, 2, 0]);

    let mask = BooleanArray::from(vec![Some(false), None, Some(false), None, None]);
    let (selection, compact) = scratch
        .select(&mask, &groups, owner.as_ref(), &processor.control)
        .unwrap();
    assert!(selection.is_empty());
    assert!(compact.is_empty());

    let mask = BooleanArray::from(vec![true; 5]);
    let (selection, dense) = scratch
        .select(&mask, &groups, owner.as_ref(), &processor.control)
        .unwrap();
    assert!(selection.is_all());
    assert!(std::ptr::eq(dense, groups.as_slice()));
}

#[test]
fn aggregate_filter_preserves_the_batch_memory_refusal() {
    use novarocks_failure_types::FailureProjection;

    let (processor, _, _, tracker) = processor();
    let schema = processor.prepared_output().unwrap();
    let owner = processor.control.construction_owner(schema).unwrap();
    let before = tracker.current();
    tracker.reject_above(before + 1);
    let mask = BooleanArray::from(vec![Some(true), None]);
    let mut scratch = AggregateFilterScratch::default();
    let error = scratch
        .select(&mask, &[0, 1], owner.as_ref(), &processor.control)
        .unwrap_err();

    assert_eq!(
        error.failure_fact().class(),
        novarocks_failure_types::FailureClass::Resource
    );
    assert!(scratch.rows.is_empty());
    assert!(scratch.groups.is_empty());
    assert_eq!(tracker.current(), before);
}

#[test]
fn compiled_aggregate_k_cross_dictionary_generations_share_dense_states_and_export_declared_offsets()
 {
    use arrow::array::{DictionaryArray, StringArray};
    use arrow::datatypes::Int32Type;
    let ty = FunctionValueType::new(DataType::Utf8, true);
    let (mut processor, _input, _, _tracker) = processor_for_key_count(
        false,
        ty,
        &[vec![
            crate::exec::operators::family_fixture::constant_sources::utf8("seed".into()),
        ]],
    );
    processor.ensure_state().unwrap();
    let declared = processor.key_types.clone();
    let schema = Arc::clone(processor.prepared_output().unwrap());
    let owner = processor
        .control
        .construction_owner(schema.as_ref())
        .unwrap();
    let first: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            arrow::array::Int32Array::from(vec![Some(1), Some(0), Some(1), Some(2)]),
            Arc::new(StringArray::from(vec![Some("b"), Some("a"), None])),
        )
        .unwrap(),
    );
    let second: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            arrow::array::Int32Array::from(vec![Some(0), Some(1), Some(2), Some(0), None]),
            Arc::new(StringArray::from(vec![Some("b"), None, Some("a")])),
        )
        .unwrap(),
    );
    for (array, expected) in [(first, vec![0, 1, 0, 2]), (second, vec![1, 2, 0, 1, 2])] {
        let rows = array.len();
        let mapping = processor
            .assign_groups(&[array], &declared, rows, owner.as_ref())
            .unwrap();
        assert_eq!(mapping, expected);
        processor.grow_states().unwrap();
        let call = &processor.calls[0];
        let input = SelectedAggregateUpdateInput::try_new_with_typed_source_lookup(
            call.handle.contract().as_ref(),
            Selection::all(rows),
            &[],
            &[],
            |_| {
                Err(KernelFailure::InvalidProgram(KernelDiagnostic::new(
                    "COUNT(*) has no argument root",
                )))
            },
            |ordinal| call.handle.argument_encoding(ordinal),
            &processor.control,
        )
        .unwrap();
        processor.states.as_mut().unwrap()[0]
            .prepare_update_batch_evaluation(&mapping, input, &processor.control)
            .unwrap()
            .run(&processor.control)
            .unwrap();
    }
    let output = processor
        .finalize_for_test(&RuntimeState::default())
        .unwrap()
        .output
        .unwrap();
    assert_eq!(output.columns()[0].data_type(), &DataType::Utf8);
    assert_eq!(
        output.columns()[0]
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some("a"), Some("b"), None]
    );
    assert_eq!(
        output.columns()[1]
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .as_ref(),
        &[3, 3, 3]
    );
}

#[test]
fn compiled_aggregate_k_real_root_float_batches_preserve_first_zero_nan_null_and_counts() {
    let nan = f64::from_bits(0x7ff8_0000_0000_0042);
    let ty = FunctionValueType::new(DataType::Float64, true);
    let rows = vec![
        vec![
            crate::exec::operators::family_fixture::constant_sources::f64_bits((-0.0f64).to_bits()),
        ],
        vec![crate::exec::operators::family_fixture::constant_sources::f64_bits(0.0f64.to_bits())],
        vec![crate::exec::operators::family_fixture::constant_sources::f64_bits(nan.to_bits())],
        vec![
            crate::exec::operators::family_fixture::constant_sources::f64_bits(f64::NAN.to_bits()),
        ],
        vec![crate::exec::operators::family_fixture::constant_sources::null()],
        vec![crate::exec::operators::family_fixture::constant_sources::f64_bits(1.5f64.to_bits())],
    ];
    let (mut processor, input, _, _tracker) = processor_for_key_count(false, ty, &rows);
    let state = RuntimeState::default();
    processor.apply_for_test(&state, input.clone()).unwrap();
    processor.apply_for_test(&state, input).unwrap();
    let output = processor.finalize_for_test(&state).unwrap().output.unwrap();
    let keys = output.columns()[0]
        .as_any()
        .downcast_ref::<arrow::array::Float64Array>()
        .unwrap();
    let count = output.columns()[1]
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(keys.len(), 4);
    assert!(keys.value(0) == 0.0 && keys.value(0).is_sign_negative());
    assert!(keys.value(1).is_nan());
    assert!(keys.is_null(2));
    assert_eq!(keys.value(3), 1.5);
    assert_eq!(count.values().as_ref(), &[4, 4, 2, 2]);
}

#[test]
fn compiled_aggregate_k_groups_permuted_maps_and_emits_the_first_actual_key() {
    use arrow::array::{Array, Float64Array, Int32Array, MapArray};
    let maps = crate::exec::hash_table::key_builder::permuted_map_fixture();
    let ty = FunctionValueType::new(maps.data_type().clone(), true);
    let (mut processor, layout, _, _tracker) = processor_for_key_count(
        false,
        ty,
        &[vec![
            crate::exec::operators::family_fixture::constant_sources::null(),
        ]],
    );
    let state = RuntimeState::default();
    for maps in [maps.slice(0, 1), maps.slice(1, 3)] {
        let batch = RecordBatch::try_new(layout.record_batch().schema(), vec![maps]).unwrap();
        let chunk = Chunk::new_like(batch, &layout);
        processor.apply_for_test(&state, chunk).unwrap();
    }
    let output = processor.finalize_for_test(&state).unwrap().output.unwrap();
    let maps = output.columns()[0]
        .as_any()
        .downcast_ref::<MapArray>()
        .unwrap();
    let counts = output.columns()[1]
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(counts.values().as_ref(), &[2, 1, 1]);
    assert!(maps.is_null(2));
    let keys = maps.keys().as_any().downcast_ref::<Int32Array>().unwrap();
    assert_eq!(keys.values().as_ref(), &[2, 1, 1, 2]);
    let values = maps
        .values()
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert!(values.is_null(0));
    assert_eq!(values.value(1).to_bits(), (-0.0_f64).to_bits());
}

fn with_context<T>(state: &RuntimeState, action: impl FnOnce(&mut DriverStep<'_>) -> T) -> T {
    let error = state.error_state();
    let mut work = crate::exec::pipeline::driver_step::DriverTurn::new(std::num::NonZeroU64::MIN);
    action(&mut DriverStep::new(
        &error,
        &mut work,
        &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
    ))
}
impl CompiledAggregateProcessor {
    fn apply_for_test(
        &mut self,
        state: &RuntimeState,
        input: Chunk,
    ) -> ExecutionResult<StepResult> {
        with_context(state, |ctx| self.apply(ctx, PreparedInput::for_test(input)))
    }
    fn drive_for_test(&mut self, state: &RuntimeState) -> ExecutionResult<StepResult> {
        with_context(state, |ctx| self.drive(ctx))
    }
    fn finalize_for_test(&mut self, state: &RuntimeState) -> ExecutionResult<StepResult> {
        with_context(state, |ctx| self.finish(ctx))
    }
}
fn assert_failed_reentry(
    processor: &mut CompiledAggregateProcessor,
    expected: &ExecutionFailure,
    input: &Chunk,
) {
    let state = RuntimeState::default();
    assert!(processor.failed.is_some());
    assert!(processor.states.is_none());
    assert!(processor.key_table.is_none());
    assert!(processor.instances.is_none());
    assert!(processor.emission.is_none());
    assert_eq!(
        processor.apply_for_test(&state, input.clone()).unwrap_err(),
        *expected
    );
    assert_eq!(
        processor
            .apply_for_test(&state, Chunk::default())
            .unwrap_err(),
        *expected
    );
    assert_eq!(processor.drive_for_test(&state).unwrap_err(), *expected);
    assert_eq!(processor.finalize_for_test(&state).unwrap_err(), *expected);
}
fn pending_prefix(
    processor: &mut CompiledAggregateProcessor,
    input: &Chunk,
) -> std::sync::Weak<dyn arrow::array::Array> {
    let column = Arc::new(Int64Array::from(vec![999, 1000])) as ArrayRef;
    let weak = Arc::downgrade(&column);
    let batch = RecordBatch::try_new(input.record_batch().schema(), vec![column]).unwrap();
    processor.emission = Some(AggregateOutputCursor {
        output: Chunk::new_like(batch, input),
        offset: 0,
    });
    weak
}
#[test]
fn compiled_aggregate_failure_latch_count_distinct_cancel_releases_live_state() {
    let (mut processor, input, error, tracker) = processor_for_count(true);
    let creator_bytes = tracker.current();
    let state = RuntimeState::default();
    processor.apply_for_test(&state, input.clone()).unwrap();
    processor.apply_for_test(&state, input.clone()).unwrap();
    assert_eq!(processor.groups, 2);
    assert!(tracker.current() > 0);
    assert!(processor.instances.is_some());
    assert!(
        processor
            .states
            .as_ref()
            .is_some_and(|states| states[0].len() == 2)
    );
    error.set_error(KernelFailure::Cancelled);
    let original = processor.apply_for_test(&state, input.clone()).unwrap_err();
    assert_eq!(
        original.cause(),
        &ExecutionFailureCause::Kernel(KernelFailure::Cancelled)
    );
    assert_eq!(
        tracker.current(),
        creator_bytes,
        "distinct tables and keys must drop"
    );
    assert_failed_reentry(&mut processor, &original, &input);
    assert_eq!(tracker.current(), creator_bytes);
}
#[test]
fn compiled_aggregate_failure_latch_count_distinct_drop_releases_live_state() {
    let (mut processor, input, _, tracker) = processor_for_count(true);
    processor
        .apply_for_test(&RuntimeState::default(), input)
        .unwrap();
    assert!(tracker.current() > 0);
    assert!(
        processor
            .states
            .as_ref()
            .is_some_and(|states| states[0].len() == 2)
    );
    assert!(processor.key_table.is_some());
    assert!(processor.instances.is_some());
    drop(processor);
    assert_eq!(tracker.current(), 0, "last owner releases distinct backing");
}
#[test]
fn compiled_aggregate_failure_latch_push_cannot_replay_accumulated_prefix() {
    let (mut processor, input, error, tracker) = processor();
    let creator_bytes = tracker.current();
    let state = RuntimeState::default();
    processor.apply_for_test(&state, input.clone()).unwrap();
    assert_eq!(processor.groups, 2);
    assert!(tracker.current() > 0);
    let stop = ExecutionFailure::from(KernelFailure::Internal(
        novarocks_functions::KernelDiagnostic::new("originating task stop"),
    ));
    error.set_error(stop.clone());
    let original = processor.apply_for_test(&state, input.clone()).unwrap_err();
    assert_eq!(original.cause(), stop.cause());
    assert_eq!(
        tracker.current(),
        creator_bytes,
        "failed states must actually drop"
    );
    assert_failed_reentry(&mut processor, &original, &input);
    assert_eq!(tracker.current(), creator_bytes);
}
#[test]
fn compiled_aggregate_failure_latch_finish_discards_pending_prefix() {
    let (mut processor, input, error, tracker) = processor();
    let creator_bytes = tracker.current();
    let state = RuntimeState::default();
    processor.apply_for_test(&state, input.clone()).unwrap();
    let prefix = pending_prefix(&mut processor, &input);
    assert!(prefix.upgrade().is_some());
    error.set_error(novarocks_functions::KernelFailure::Internal(
        novarocks_functions::KernelDiagnostic::new("stop before aggregate emission"),
    ));
    let originating = error.error().unwrap();
    let original = processor.finalize_for_test(&state).unwrap_err();
    assert_eq!(original.cause(), originating.cause());
    assert!(
        prefix.upgrade().is_none(),
        "failed output prefix must actually drop"
    );
    assert_eq!(tracker.current(), creator_bytes);
    assert_failed_reentry(&mut processor, &original, &input);
}
#[test]
fn compiled_aggregate_reports_resource_refusal_before_discarding_unpublished_work() {
    struct ObserveDrop {
        report: Arc<RuntimeErrorState>,
        observed: Arc<std::sync::Mutex<Option<ExecutionFailure>>>,
    }
    impl novarocks_scalar_types::ValueTypeStorageHold for ObserveDrop {}
    impl Drop for ObserveDrop {
        fn drop(&mut self) {
            *self.observed.lock().unwrap() = self.report.error();
        }
    }
    let (mut processor, input, kernel_control, tracker) = processor_for_count(true);
    let state = RuntimeState::default();
    processor.apply_for_test(&state, input.clone()).unwrap();
    let report = state.error_state();
    let observed = Arc::new(std::sync::Mutex::new(None));
    let marker = novarocks_scalar_types::ValueTypeStorageLifetime::held(Arc::new(ObserveDrop {
        report: report.clone(),
        observed: observed.clone(),
    }));
    let prefix = input.clone().retaining_array_type_storage_observed::<
        novarocks_scalar_types::owned_resources::layout::LayoutResourceError
    >(&marker, |_| Ok(())).unwrap();
    drop(marker);
    processor.emission = Some(AggregateOutputCursor {
        output: prefix,
        offset: 0,
    });
    tracker.reject_above(tracker.current() + 1);
    let first = with_context(&state, |ctx| {
        let mut step = ctx.operator_step(7, PipelineOperation::Finishing);
        processor.finish(&mut step).unwrap_err()
    });
    use novarocks_failure_types::FailureProjection;
    assert_eq!(
        first.failure_fact().class(),
        novarocks_failure_types::FailureClass::Resource
    );
    let seen = observed
        .lock()
        .unwrap()
        .take()
        .expect("known failure reported before prefix destruction");
    assert!(seen.same_occurrence(&first));
    assert_eq!(
        seen.site(),
        Some(crate::runtime::task::OperatorFailureSite {
            operator_ordinal: 7,
            operation: PipelineOperation::Finishing,
        })
    );
    assert!(processor.states.is_none());
    assert!(processor.key_table.is_none());
    assert!(processor.emission.is_none());
    assert_failed_reentry(&mut processor, &first, &input);
    drop(processor);
    drop(input);
    drop(kernel_control);
    drop(first);
    drop(seen);
    drop(report);
    drop(state);
    assert_eq!(tracker.current(), 0);
}

#[test]
fn compiled_aggregate_failure_latch_keeps_first_typed_payload_and_context() {
    let (mut processor, input, _, tracker) = processor();
    let creator_bytes = tracker.current();
    let state = RuntimeState::default();
    processor.apply_for_test(&state, input.clone()).unwrap();
    let row = RequiredExpressionRowError::try_new(
        processor.sites[0].root,
        Selection::all(2),
        novarocks_functions::RowDataError::new(1, "original required row"),
    )
    .unwrap();
    let original = ExecutionFailure::from(row).at_operator(7, PipelineOperation::Push);
    let result = processor
        .failure_result::<()>(Err(original.clone()))
        .unwrap_err();
    assert_eq!(result, original);
    assert_eq!(tracker.current(), creator_bytes);
    let secondary = ExecutionFailure::from(KernelFailure::ResourceExhausted)
        .at_operator(9, PipelineOperation::Finishing);
    assert_eq!(
        processor.failure_result::<()>(Err(secondary)).unwrap_err(),
        original
    );
    assert_failed_reentry(&mut processor, &original, &input);
}
#[test]
fn compiled_aggregate_failure_latch_drop_releases_live_owners_and_pending() {
    let (mut processor, input, _, tracker) = processor();
    processor
        .apply_for_test(&RuntimeState::default(), input.clone())
        .unwrap();
    let prefix = pending_prefix(&mut processor, &input);
    assert!(tracker.current() > 0);
    assert!(
        processor
            .states
            .as_ref()
            .is_some_and(|states| states[0].len() == 2)
    );
    assert!(processor.key_table.is_some());
    assert!(processor.instances.is_some());
    drop(processor);
    assert_eq!(tracker.current(), 0);
    assert!(prefix.upgrade().is_none());
}
#[test]
fn actual_compiled_aggregate_output_outlives_operator_without_retaining_control() {
    let (mut processor, input, error, tracker) = processor();
    let error_weak = Arc::downgrade(&error);
    let state = RuntimeState::default();
    processor.apply_for_test(&state, input.clone()).unwrap();
    let output = processor.finalize_for_test(&state).unwrap().output.unwrap();
    assert_eq!(output.len(), 2);
    assert!(output.chunk_schema().is_typed());
    assert!(processor.drive_for_test(&state).unwrap().output.is_none());
    let projection = output.into_batch_projection();
    drop(input);
    drop(processor);
    drop(error);
    assert!(error_weak.upgrade().is_none());
    assert!(
        tracker.current() > 0,
        "late output retains actual wrapper responsibility"
    );
    let keys = projection.columns()[0]
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let counts = projection.columns()[1]
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(keys.values().as_ref(), &[1, 2]);
    assert_eq!(counts.values().as_ref(), &[1, 1]);
    let clone = projection.clone();
    assert!(std::ptr::eq(
        projection.record_batch(),
        clone.record_batch()
    ));
    drop(projection);
    assert!(tracker.current() > 0);
    drop(clone);
    assert_eq!(tracker.current(), 0);
}
#[test]
fn compiled_aggregate_output_steps_emit_each_group_once_at_fixed_boundaries() {
    use crate::exec::pipeline::driver_step::DriverTurn;
    let (mut processor, original, error, tracker) = processor();
    let groups = OUTPUT_CHUNK_ROWS + 17;
    let input = Chunk::try_new_with_chunk_schema(
        RecordBatch::try_new(
            original.schema().clone(),
            vec![Arc::new(Int64Array::from((0..groups as i64).collect::<Vec<_>>())) as ArrayRef],
        )
        .unwrap(),
        original.chunk_schema_ref(),
    )
    .unwrap();
    let state = RuntimeState::default();
    assert_eq!(
        processor
            .apply_for_test(&state, input)
            .unwrap()
            .committed_rows,
        groups as u64
    );
    let finalized = processor.finalize_for_test(&state).unwrap();
    assert!(finalized.output.is_none());
    assert!(matches!(finalized.next, NextStep::Runnable));
    assert!(processor.states.is_none());
    assert!(processor.key_table.is_none());
    let mut work = DriverTurn::new(std::num::NonZeroU64::new(41).unwrap());
    let first = processor
        .drive(&mut DriverStep::new(
            &error,
            &mut work,
            &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
        ))
        .unwrap();
    assert!(matches!(first.next, NextStep::Runnable));
    let first = first.output.unwrap();
    assert_eq!(first.len(), OUTPUT_CHUNK_ROWS);
    assert_eq!(
        processor.emission.as_ref().unwrap().offset,
        OUTPUT_CHUNK_ROWS
    );
    let last = processor
        .drive(&mut DriverStep::new(
            &error,
            &mut work,
            &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
        ))
        .unwrap();
    assert!(matches!(last.next, NextStep::Finished));
    let last = last.output.unwrap();
    assert_eq!(last.len(), 17);
    assert!(processor.emission.is_none());
    let allocated = tracker.allocated();
    let ended = processor
        .drive(&mut DriverStep::new(
            &error,
            &mut work,
            &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
        ))
        .unwrap();
    assert!(ended.output.is_none());
    assert!(matches!(ended.next, NextStep::NeedInput));
    assert_eq!(tracker.allocated(), allocated);
    let mut observed = std::collections::BTreeMap::new();
    for chunk in [&first, &last] {
        let keys = chunk.columns()[0]
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let counts = chunk.columns()[1]
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..chunk.len() {
            assert!(
                observed
                    .insert(keys.value(row), counts.value(row))
                    .is_none()
            );
        }
    }
    assert_eq!(observed, (0..groups as i64).map(|key| (key, 1)).collect());
    drop(original);
    drop(processor);
    drop(error);
    assert!(
        tracker.current() > 0,
        "returned pages retain their actual construction"
    );
    drop(first);
    assert!(
        tracker.current() > 0,
        "the final page is an independent storage owner"
    );
    drop(last);
    assert_eq!(tracker.current(), 0);
}

fn bound_aggregate_state(limit: u64) -> RuntimeState {
    use crate::runtime::query_memory::QueryMemoryBinding;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
    use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};
    let manager = LocalMemoryManager::for_worker(1 << 26, 0, limit).unwrap();
    let query = manager.open_query(ExternalRef::new(1, 2), None).unwrap();
    let task = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(3),
        )
        .unwrap();
    let execution = QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap();
    let binding = QueryMemoryBinding::for_worker_context(execution, &manager, task)
        .unwrap()
        .for_operator(None);
    RuntimeState::default().with_query_memory(Some(binding))
}

#[test]
fn compiled_aggregate_real_limit_reaches_the_original_error_before_reentry() {
    use novarocks_failure_types::FailureProjection;
    use novarocks_memory::attribution::AttributingAllocator;
    use std::alloc::{GlobalAlloc, Layout, System};
    let (mut processor, input, _, _) = processor();
    let state = bound_aggregate_state(100 * 1024);
    processor.bind_runtime_state(&state).unwrap();
    let task = state.query_memory().unwrap().memory_context();
    let mut held = task.growth();
    held.set_bytes(90 * 1024).unwrap();
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(20 * 1024 - 8, 8).unwrap();
    let observable = state.error_state().stop_observable();
    let generation = observable.generation();
    let first = task
        .run(|| {
            // SAFETY: original pointer and layout are returned to the allocator below.
            let block = unsafe { allocator.alloc(layout) };
            assert!(!block.is_null());
            let failure = processor.apply_for_test(&state, input.clone()).unwrap_err();
            unsafe { allocator.dealloc(block, layout) };
            failure
        })
        .unwrap();
    let fact = first.failure_fact();
    let resource = fact.resource().unwrap();
    assert_eq!(resource.committed, Some(90 * 1024));
    assert_eq!(resource.requested, Some(20 * 1024));
    assert_eq!(resource.required_growth, None);
    assert!(state.error().unwrap().same_occurrence(&first));
    assert_failed_reentry(&mut processor, &first, &input);
    assert_eq!(observable.generation(), generation + 1);
    drop(held);
    assert_eq!(task.accounted_bytes(), 0);
    assert_eq!(task.query().outstanding_growth_bytes(), 0);
}

#[test]
fn compiled_aggregate_empty_count_star_opens_one_scope_for_state_and_output_indices() {
    let program = super::schema_prepare_tests::count_star_program();
    let state = bound_aggregate_state(1 << 23);
    let memory = state
        .query_memory()
        .unwrap()
        .operator_memory_context()
        .unwrap();
    let factory = CompiledAggregateProcessorFactory::try_new(
        program.clone(),
        program.graph().root(),
        state.error_state(),
    )
    .unwrap();
    let tracker = LayoutProbe::new("empty count star");
    let mut operator = factory.create(1, 0);
    operator.set_construction_factory(aggregate_fixture::runtime_construction_factory(
        tracker.clone(),
        state.error_state(),
    ));

    operator.prepare().unwrap();
    operator.bind_runtime_state(&state).unwrap();
    assert_eq!(memory.peak_bytes(), Some(0));
    let mut driver = crate::exec::pipeline::test_driver::TestDriver::new(operator.as_mut(), &state);
    driver.signal_eos().unwrap();
    let result = driver.advance_to_boundary().unwrap().output.unwrap();
    assert_eq!(result.len(), 1);
    let count = result.columns()[0]
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(count.value(0), 0);
    assert!(memory.peak_bytes().unwrap() > std::mem::size_of::<usize>() as u64);
    assert_eq!(memory.context().unwrap().accounted_bytes(), 0);
}
