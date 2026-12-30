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

mod numeric_histogram;
mod ordered_filter;
mod zero_calls;

use super::aggregate_fixture::{
    CallSpec, add_aggregate, aggregate_catalog, bind, compile, finish, packages, values,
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

fn operator() -> (
    AggregationOperator,
    Chunk,
    Arc<RuntimeErrorState>,
    Arc<LayoutProbe>,
) {
    operator_for_count(false)
}
fn operator_for_count(
    distinct: bool,
) -> (
    AggregationOperator,
    Chunk,
    Arc<RuntimeErrorState>,
    Arc<LayoutProbe>,
) {
    operator_for_key_count(
        distinct,
        int64(false),
        &[
            vec![crate::exec::operators::family_fixture::constant_sources::i64(1)],
            vec![crate::exec::operators::family_fixture::constant_sources::i64(2)],
        ],
    )
}
fn operator_for_key_count(
    distinct: bool,
    key_type: FunctionValueType,
    literal_rows: &[Vec<novarocks_functions::ConstantValue>],
) -> (
    AggregationOperator,
    Chunk,
    Arc<RuntimeErrorState>,
    Arc<LayoutProbe>,
) {
    let (factory, input) = count_factory(distinct, key_type, literal_rows, false);
    let (operator, error, tracker) = prepared_operator(factory);
    (operator, input, error, tracker)
}

fn count_factory(
    distinct: bool,
    key_type: FunctionValueType,
    literal_rows: &[Vec<novarocks_functions::ConstantValue>],
    filtered_count: bool,
) -> (AggregationOperatorFactory, Chunk) {
    let mut types = vec![key_type];
    if filtered_count {
        types.push(FunctionValueType::new(DataType::Boolean, true));
    }
    if distinct {
        grouped_factory(
            "multi_distinct_count",
            &[0],
            &types,
            literal_rows,
            filtered_count,
        )
    } else {
        grouped_factory("count", &[], &types, literal_rows, filtered_count)
    }
}

fn grouped_factory(
    function: &str,
    arguments: &[usize],
    types: &[FunctionValueType],
    literal_rows: &[Vec<novarocks_functions::ConstantValue>],
    filtered_count: bool,
) -> (AggregationOperatorFactory, Chunk) {
    let fixture_sources = crate::exec::operators::family_fixture::constant_sources::Sources::new();
    let parameters = novarocks_scalar_types::SemanticParameters::try_new([]).unwrap();
    let catalog = if function == "multi_distinct_count" {
        // DISTINCT binds through the public COUNT declaration.
        aggregate_catalog(&[
            ("count", PureKernelAbi::AggregateWindowV1),
            (function, PureKernelAbi::AggregateV1),
        ])
    } else {
        aggregate_catalog(&[(function, PureKernelAbi::AggregateWindowV1)])
    };
    let argument_types = arguments
        .iter()
        .map(|&column| types[column].clone())
        .collect::<Vec<_>>();
    let bound = bind(&catalog, function, &argument_types);
    let fragment = FragmentId::new(1);
    let mut builder =
        crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
            fragment,
            &fixture_sources,
        );
    let source = builder.reserve_node_id().unwrap();
    let keys = values(&mut builder, source, types, literal_rows);
    let calls = (1..=if filtered_count { 2 } else { 1 })
        .map(|id| CallSpec {
            bound: &bound,
            phase: AggregatePhase::Single,
            id: AggregateCallId::new(id),
            arguments: arguments.iter().map(|&column| keys[column]).collect(),
            distinct: false,
        })
        .collect::<Vec<_>>();
    let (node, _) = add_aggregate(
        &mut builder,
        source,
        &keys[..1],
        &calls,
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
            .zip(std::iter::once(types[0].clone()).chain(calls.iter().map(|_| bound.result_type())))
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
    let mut factory =
        AggregationOperatorFactory::try_new(program, node, Arc::clone(&error)).unwrap();
    if filtered_count {
        // Exercise the original FILTER channel alongside unfiltered COUNT.
        factory.calls[1].filter_column = Some(1);
    }
    (factory, input)
}

fn prepared_operator(
    factory: AggregationOperatorFactory,
) -> (
    AggregationOperator,
    Arc<RuntimeErrorState>,
    Arc<LayoutProbe>,
) {
    let error = factory.error.clone();
    let tracker = LayoutProbe::new("CompiledAggregateFailureLatchTest");
    let topn = factory
        .topn
        .as_ref()
        .map(|topn| topn.create_for_driver(&factory.program, 1, 0).unwrap());
    let mut operator = AggregationOperator {
        name: factory.name,
        program: factory.program,
        sites: factory.sites,
        group_roots: factory.groups,
        calls: factory.calls,
        key_types: factory.key_types,
        output_layout: factory.output_layout,
        output_role: factory.output_role,
        empty_groups: factory.empty_groups,
        output: None,
        direct_intermediate: factory.direct_intermediate,
        direct_input: None,
        construction: None,
        control: RuntimeKernelControl::new(Arc::clone(&error)),

        instances: None,
        key_table: None,
        states: None,
        state_host: None,
        pending: None,
        groups: 0,
        emission: None,
        failed: None,
        topn,
    };

    operator.control.observe_allocations(tracker.clone());
    operator.set_construction_factory(super::aggregate_fixture::runtime_construction_factory(
        Arc::clone(&tracker),
        Arc::clone(&error),
    ));
    operator.prepare().expect("prepare actual aggregate schema");
    (operator, error, tracker)
}
#[test]
fn aggregate_filter_pairs_original_rows_with_compact_groups() {
    let (operator, _, _, _) = operator();
    let schema = operator.prepared_output().unwrap();
    let owner = operator.control.construction_owner(schema).unwrap();
    let mut scratch = AggregateFilterScratch::default();
    let groups = [0, 2, 1, 2, 0];
    let mask = BooleanArray::from(vec![None, Some(true), Some(false), Some(true), Some(true)]);
    let (selection, compact) = scratch
        .select(&mask, &groups, owner.as_ref(), &operator.control)
        .unwrap();
    assert_eq!(selection.iter().collect::<Vec<_>>(), [1, 3, 4]);
    assert_eq!(compact, [2, 2, 0]);

    let mask = BooleanArray::from(vec![Some(false), None, Some(false), None, None]);
    let (selection, compact) = scratch
        .select(&mask, &groups, owner.as_ref(), &operator.control)
        .unwrap();
    assert!(selection.is_empty());
    assert!(compact.is_empty());

    let mask = BooleanArray::from(vec![true; 5]);
    let (selection, dense) = scratch
        .select(&mask, &groups, owner.as_ref(), &operator.control)
        .unwrap();
    assert!(selection.is_all());
    assert!(std::ptr::eq(dense, groups.as_slice()));
}

#[test]
fn aggregate_filter_preserves_the_batch_memory_refusal() {
    use novarocks_failure_types::FailureProjection;

    let (operator, _, _, tracker) = operator();
    let schema = operator.prepared_output().unwrap();
    let owner = operator.control.construction_owner(schema).unwrap();
    let before = tracker.current();
    tracker.reject_above(before + 1);
    let mask = BooleanArray::from(vec![Some(true), None]);
    let mut scratch = AggregateFilterScratch::default();
    let error = scratch
        .select(&mask, &[0, 1], owner.as_ref(), &operator.control)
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
    let (mut operator, _input, _, _tracker) = operator_for_key_count(
        false,
        ty,
        &[vec![
            crate::exec::operators::family_fixture::constant_sources::utf8("seed".into()),
        ]],
    );
    operator.ensure_state().unwrap();
    let declared = operator.key_types.clone();
    let schema = Arc::clone(operator.prepared_output().unwrap());
    let owner = operator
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
        let pending = operator
            .prepare_groups(
                &[array],
                &declared,
                rows,
                owner.as_ref(),
                &GrowthGate::default(),
            )
            .unwrap();
        let mapping = operator
            .assign_groups(Some(pending), rows, owner.as_ref())
            .unwrap();
        assert_eq!(mapping, expected);
        with_context(&RuntimeState::default(), |ctx| {
            assert!(
                operator
                    .grow_states(ctx, &mut StateGrowthCursor::default())
                    .unwrap()
                    .is_none()
            );
        });
        let call = &operator.calls[0];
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
            &operator.control,
        )
        .unwrap();
        operator.states.as_mut().unwrap()[0]
            .prepare_update_batch_evaluation(&mapping, input, &operator.control)
            .unwrap()
            .run(&operator.control)
            .unwrap();
    }
    let output = operator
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
    let (mut operator, input, _, _tracker) = operator_for_key_count(false, ty, &rows);
    let state = RuntimeState::default();
    operator.apply_for_test(&state, input.clone()).unwrap();
    operator.apply_for_test(&state, input).unwrap();
    let output = operator.finalize_for_test(&state).unwrap().output.unwrap();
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
    let (mut operator, layout, _, _tracker) = operator_for_key_count(
        false,
        ty,
        &[vec![
            crate::exec::operators::family_fixture::constant_sources::null(),
        ]],
    );
    let state = RuntimeState::default();
    for maps in [maps.slice(0, 1), maps.slice(1, 3)] {
        let batch = RecordBatch::try_new(layout.record_batch().schema(), vec![maps]).unwrap();
        let chunk = Chunk::new_with_chunk_schema(batch, layout.chunk_schema_ref());
        operator.apply_for_test(&state, chunk).unwrap();
    }
    let output = operator.finalize_for_test(&state).unwrap().output.unwrap();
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
    with_pages(state, WorkPages::ENGINE, action)
}

fn pages(rows: u32, bytes: u64) -> WorkPages {
    WorkPages::new(novarocks_connector_api::connector::ScanOutputPolicy {
        max_rows: rows.try_into().unwrap(),
        soft_target_new_column_bytes: bytes,
    })
}

fn with_pages<T>(
    state: &RuntimeState,
    pages: WorkPages,
    action: impl FnOnce(&mut DriverStep<'_>) -> T,
) -> T {
    let error = state.error_state();
    let mut work = crate::exec::pipeline::driver_step::DriverTurn::with_pages(
        std::num::NonZeroU64::MIN,
        pages,
    );
    action(&mut DriverStep::new(
        &error,
        &mut work,
        &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
    ))
}
impl AggregationOperator {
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
        let ready = with_context(state, |ctx| self.finish(ctx))?;
        assert!(ready.output.is_none());
        if matches!(ready.next, NextStep::Finished) {
            return Ok(ready);
        }
        assert!(matches!(ready.next, NextStep::Runnable));
        let output = self.drive_for_test(state)?;
        assert!(matches!(output.next, NextStep::Finished));
        Ok(output)
    }
}
fn assert_failed_reentry(
    operator: &mut AggregationOperator,
    expected: &ExecutionFailure,
    input: &Chunk,
) {
    let state = RuntimeState::default();
    assert!(operator.failed.is_some());
    assert!(operator.states.is_none());
    assert!(operator.key_table.is_none());
    assert!(operator.instances.is_none());
    assert!(operator.emission.is_none());
    assert_eq!(
        operator.apply_for_test(&state, input.clone()).unwrap_err(),
        *expected
    );
    assert_eq!(
        operator
            .apply_for_test(&state, Chunk::default())
            .unwrap_err(),
        *expected
    );
    assert_eq!(operator.drive_for_test(&state).unwrap_err(), *expected);
    assert_eq!(operator.finalize_for_test(&state).unwrap_err(), *expected);
}
fn start_output(operator: &mut AggregationOperator, state: &RuntimeState) {
    let ready = with_context(state, |ctx| operator.finish(ctx)).unwrap();
    assert!(ready.output.is_none());
    assert!(matches!(ready.next, NextStep::Runnable));
    assert_eq!(operator.emission, Some(0));
}
#[test]
fn compiled_aggregate_failure_latch_count_distinct_cancel_releases_live_state() {
    let (mut operator, input, error, tracker) = operator_for_count(true);
    let creator_bytes = tracker.current();
    let state = RuntimeState::default();
    operator.apply_for_test(&state, input.clone()).unwrap();
    operator.apply_for_test(&state, input.clone()).unwrap();
    assert_eq!(operator.groups, 2);
    assert!(tracker.current() > 0);
    assert!(operator.instances.is_some());
    assert!(
        operator
            .states
            .as_ref()
            .is_some_and(|states| states[0].len() == 2)
    );
    error.set_error(KernelFailure::Cancelled);
    let original = operator.apply_for_test(&state, input.clone()).unwrap_err();
    assert_eq!(
        original.cause(),
        &ExecutionFailureCause::Kernel(KernelFailure::Cancelled)
    );
    assert_eq!(
        tracker.current(),
        creator_bytes,
        "distinct tables and keys must drop"
    );
    assert_failed_reentry(&mut operator, &original, &input);
    assert_eq!(tracker.current(), creator_bytes);
}
#[test]
fn compiled_aggregate_failure_latch_count_distinct_drop_releases_live_state() {
    let (mut operator, input, _, tracker) = operator_for_count(true);
    operator
        .apply_for_test(&RuntimeState::default(), input)
        .unwrap();
    assert!(tracker.current() > 0);
    assert!(
        operator
            .states
            .as_ref()
            .is_some_and(|states| states[0].len() == 2)
    );
    assert!(operator.key_table.is_some());
    assert!(operator.instances.is_some());
    drop(operator);
    assert_eq!(tracker.current(), 0, "last owner releases distinct backing");
}
#[test]
fn compiled_aggregate_failure_latch_push_cannot_replay_accumulated_prefix() {
    let (mut operator, input, error, tracker) = operator();
    let creator_bytes = tracker.current();
    let state = RuntimeState::default();
    operator.apply_for_test(&state, input.clone()).unwrap();
    assert_eq!(operator.groups, 2);
    assert!(tracker.current() > 0);
    let stop = ExecutionFailure::from(KernelFailure::Internal(
        novarocks_functions::KernelDiagnostic::new("originating task stop"),
    ));
    error.set_error(stop.clone());
    let original = operator.apply_for_test(&state, input.clone()).unwrap_err();
    assert_eq!(original.cause(), stop.cause());
    assert_eq!(
        tracker.current(),
        creator_bytes,
        "failed states must actually drop"
    );
    assert_failed_reentry(&mut operator, &original, &input);
    assert_eq!(tracker.current(), creator_bytes);
}
#[test]
fn compiled_aggregate_failure_latch_finish_discards_pending_prefix() {
    let (mut operator, input, error, tracker) = operator();
    let creator_bytes = tracker.current();
    let state = RuntimeState::default();
    operator.apply_for_test(&state, input.clone()).unwrap();
    start_output(&mut operator, &state);
    assert!(operator.key_table.is_some());
    error.set_error(novarocks_functions::KernelFailure::Internal(
        novarocks_functions::KernelDiagnostic::new("stop before aggregate emission"),
    ));
    let originating = error.error().unwrap();
    let original = operator.drive_for_test(&state).unwrap_err();
    assert_eq!(original.cause(), originating.cause());
    assert!(operator.emission.is_none());
    assert_eq!(tracker.current(), creator_bytes);
    assert_failed_reentry(&mut operator, &original, &input);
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
    let (mut operator, input, kernel_control, tracker) = operator_for_count(true);
    let state = RuntimeState::default();
    operator.apply_for_test(&state, input.clone()).unwrap();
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
    // Put the drop witness in the same cleanup path as a parked input.
    // Exercise the completion boundary directly to observe destruction order.
    let witness = operator.prepare_input(prefix).unwrap();
    start_output(&mut operator, &state);
    tracker.reject_above(tracker.current() + 1);
    let first = with_context(&state, |ctx| {
        let mut step = ctx.operator_step(7, PipelineOperation::Finishing);
        let result = operator.emit_page(0, step.pages());
        operator.pending = Some(PendingAggregate {
            input: Some(witness),
            ..Default::default()
        });
        operator.complete_step(&mut step, result).unwrap_err()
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
    assert!(operator.states.is_none());
    assert!(operator.key_table.is_none());
    assert!(operator.emission.is_none());
    assert_failed_reentry(&mut operator, &first, &input);
    drop(operator);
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
    let (mut operator, input, _, tracker) = operator();
    let creator_bytes = tracker.current();
    let state = RuntimeState::default();
    operator.apply_for_test(&state, input.clone()).unwrap();
    let row = RequiredExpressionRowError::try_new(
        operator.sites[0].root,
        Selection::all(2),
        novarocks_functions::RowDataError::new(1, "original required row"),
    )
    .unwrap();
    let original = ExecutionFailure::from(row).at_operator(7, PipelineOperation::Push);
    let result = operator
        .failure_result::<()>(Err(original.clone()))
        .unwrap_err();
    assert_eq!(result, original);
    assert_eq!(tracker.current(), creator_bytes);
    let secondary = ExecutionFailure::from(KernelFailure::ResourceExhausted)
        .at_operator(9, PipelineOperation::Finishing);
    assert_eq!(
        operator.failure_result::<()>(Err(secondary)).unwrap_err(),
        original
    );
    assert_failed_reentry(&mut operator, &original, &input);
}
#[test]
fn compiled_aggregate_failure_latch_drop_releases_live_owners_and_pending() {
    let (mut operator, input, _, tracker) = operator();
    operator
        .apply_for_test(&RuntimeState::default(), input.clone())
        .unwrap();
    start_output(&mut operator, &RuntimeState::default());
    assert!(tracker.current() > 0);
    assert!(
        operator
            .states
            .as_ref()
            .is_some_and(|states| states[0].len() == 2)
    );
    assert!(operator.key_table.is_some());
    assert!(operator.instances.is_none());
    drop(operator);
    assert_eq!(tracker.current(), 0);
}
#[test]
fn actual_compiled_aggregate_output_outlives_operator_without_retaining_control() {
    let (mut operator, input, error, tracker) = operator();
    let error_weak = Arc::downgrade(&error);
    let state = RuntimeState::default();
    operator.apply_for_test(&state, input.clone()).unwrap();
    let output = operator.finalize_for_test(&state).unwrap().output.unwrap();
    assert_eq!(output.len(), 2);
    assert!(output.chunk_schema().is_typed());
    assert!(operator.drive_for_test(&state).unwrap().output.is_none());
    let projection = output.into_batch_projection();
    drop(input);
    drop(operator);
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
    let (mut operator, original, error, tracker) = operator();
    let groups = 5;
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
        operator
            .apply_for_test(&state, input)
            .unwrap()
            .committed_rows,
        groups as u64
    );
    start_output(&mut operator, &state);
    assert!(operator.states.is_some());
    assert!(operator.key_table.is_some());
    let mut work = DriverTurn::with_pages(std::num::NonZeroU64::new(41).unwrap(), pages(3, 1024));
    let first = operator
        .drive(&mut DriverStep::new(
            &error,
            &mut work,
            &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
        ))
        .unwrap();
    assert!(matches!(first.next, NextStep::Runnable));
    let first = first.output.unwrap();
    assert_eq!(first.len(), 3);
    assert_eq!(operator.emission, Some(3));
    assert!(operator.states.is_some());
    assert!(operator.key_table.is_some());
    let last = operator
        .drive(&mut DriverStep::new(
            &error,
            &mut work,
            &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
        ))
        .unwrap();
    assert!(matches!(last.next, NextStep::Finished));
    let last = last.output.unwrap();
    assert_eq!(last.len(), 2);
    assert!(operator.states.is_none());
    assert!(operator.key_table.is_none());
    assert!(operator.emission.is_none());
    let allocated = tracker.allocated();
    let ended = operator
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
    drop(operator);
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

#[test]
fn compiled_aggregate_output_stops_before_the_next_wide_key_and_skips_empty_groups() {
    use crate::exec::operators::family_fixture::constant_sources::utf8;
    let keys = [
        "a".repeat(1024),
        "b".repeat(1024),
        "c".repeat(4096),
        "d".repeat(1024),
    ];
    let rows = keys
        .iter()
        .map(|key| vec![utf8(key.clone().into())])
        .collect::<Vec<_>>();
    let (mut operator, input, _, _) =
        operator_for_key_count(false, FunctionValueType::new(DataType::Utf8, true), &rows);
    let state = RuntimeState::default();
    operator.apply_for_test(&state, input).unwrap();
    start_output(&mut operator, &state);
    let mut offset = 0;
    for rows in [2, 1, 1] {
        assert_eq!(operator.emission, Some(offset));
        let result = with_pages(&state, pages(16, 2500), |ctx| operator.drive(ctx)).unwrap();
        let chunk = result.output.unwrap();
        let strings = chunk.columns()[0]
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        let counts = chunk.columns()[1]
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(strings.len(), rows);
        for row in 0..rows {
            assert_eq!(strings.value(row), keys[offset + row]);
            assert_eq!(counts.value(row), 1);
        }
        offset += rows;
        assert_eq!(
            matches!(result.next, NextStep::Finished),
            offset == keys.len()
        );
    }
    assert!(operator.key_table.is_none());
    let (mut empty, _, _, _) = operator_for_count(false);
    let result = empty.finalize_for_test(&state).unwrap();
    assert!(result.output.is_none());
    assert!(empty.states.is_none());
}

#[test]
fn compiled_aggregate_output_variable_state_stops_before_the_next_payload() {
    use crate::exec::operators::family_fixture::constant_sources::{i64, utf8};
    let values = ["a".repeat(128), "b".repeat(1024), "c".repeat(128)];
    let rows = values
        .iter()
        .enumerate()
        .map(|(group, value)| vec![i64(group as i64), utf8(value.clone().into())])
        .collect::<Vec<_>>();
    let (factory, input) = grouped_factory(
        "min",
        &[1],
        &[int64(false), FunctionValueType::new(DataType::Utf8, true)],
        &rows,
        false,
    );
    let (mut operator, _, _) = prepared_operator(factory);
    let state = RuntimeState::default();
    operator.apply_for_test(&state, input).unwrap();
    start_output(&mut operator, &state);
    let column = &operator.states.as_ref().unwrap()[0];
    let small = column.group_state_bytes(0).unwrap();
    let large = column.group_state_bytes(1).unwrap();
    assert!(large > 2 * small);
    let target = u64::try_from(large + 8).unwrap();
    for (group, value) in values.iter().enumerate() {
        assert_eq!(operator.emission, Some(group));
        let result = with_pages(&state, pages(16, target), |ctx| operator.drive(ctx)).unwrap();
        let output = result.output.unwrap();
        assert_eq!(output.len(), 1);
        let text = output.columns()[1]
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        assert_eq!(text.value(0), value);
    }
    assert!(operator.states.is_none());

    // Simulate two individually representable values without allocating them.
    let policy = WorkPages::ENGINE.output_policy();
    let mut first = OutputExtent::default();
    assert!(first.try_push(262_152, policy));
    assert!(!first.try_push(2_147_254_272, policy));
    let mut next = OutputExtent::default();
    assert!(next.try_push(2_147_254_272, policy));
    assert_eq!((first.rows, next.rows), (1, 1));
}

#[test]
fn compiled_aggregate_output_fixed_result_ignores_large_distinct_state() {
    use crate::exec::operators::family_fixture::constant_sources::i64;
    let (mut operator, input, _, _) = operator_for_key_count(
        true,
        int64(false),
        &[vec![i64(1)], vec![i64(2)], vec![i64(3)]],
    );
    let state = RuntimeState::default();
    operator.apply_for_test(&state, input).unwrap();
    start_output(&mut operator, &state);
    let states = &operator.states.as_ref().unwrap()[0];
    assert!(states.group_state_bytes(0).unwrap() > 48);
    let result = with_pages(&state, pages(3, 48), |ctx| operator.drive(ctx)).unwrap();
    assert!(matches!(result.next, NextStep::Finished));
    assert_eq!(
        group_counts(&result.output.unwrap()),
        [vec![Some(1), Some(2), Some(3)], vec![Some(1); 3]]
    );
}

#[test]
fn compiled_aggregate_output_variable_corr_intermediate_counts_inline_state_then_merges_pages() {
    use crate::exec::operators::family_fixture::constant_sources::{f64_bits, i64};
    let float = FunctionValueType::new(DataType::Float64, true);
    let rows = (1..=3)
        .flat_map(|key| {
            [1.0f64, 2.0].map(|value| {
                vec![
                    i64(key),
                    f64_bits(value.to_bits()),
                    f64_bits((2.0 * value).to_bits()),
                ]
            })
        })
        .collect::<Vec<_>>();
    let (factory, input) = grouped_factory(
        "corr",
        &[1, 2],
        &[int64(false), float.clone(), float],
        &rows,
        false,
    );
    let (partial, final_stage) = factory.into_local_update_stages().unwrap();
    let (mut partial, _, _) = prepared_operator(partial);
    let (mut final_stage, _, _) = prepared_operator(final_stage);
    let state = RuntimeState::default();
    partial.apply_for_test(&state, input).unwrap();
    start_output(&mut partial, &state);
    let inline = partial.states.as_ref().unwrap()[0]
        .group_state_bytes(0)
        .unwrap();
    assert_eq!(partial.states.as_ref().unwrap()[0].retained_heap_bytes(), 0);
    assert!(inline >= 48);
    let target = u64::try_from(2 * (8 + inline)).unwrap();
    for rows in [2, 1] {
        let result = with_pages(&state, pages(16, target), |ctx| partial.drive(ctx)).unwrap();
        let chunk = result.output.unwrap();
        assert_eq!(chunk.len(), rows);
        assert_eq!(matches!(result.next, NextStep::Finished), rows == 1);
        final_stage.apply_for_test(&state, chunk).unwrap();
    }
    let output = final_stage
        .finalize_for_test(&state)
        .unwrap()
        .output
        .unwrap();
    let keys = output.columns()[0]
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let corr = output.columns()[1]
        .as_any()
        .downcast_ref::<arrow::array::Float64Array>()
        .unwrap();
    assert_eq!(keys.values().as_ref(), &[1, 2, 3]);
    // Perfect correlation can round one representable step below one.
    assert_eq!(corr.len(), 3);
    for value in corr.iter() {
        assert!((value.unwrap() - 1.0).abs() <= f64::EPSILON);
    }
}

#[test]
fn compiled_aggregate_output_later_decimal_sum_overflow_runs_only_on_demand_and_latches_finishing()
{
    use crate::exec::operators::family_fixture::constant_sources::decimal128;
    use arrow::array::Decimal128Array;
    for withdraw in [true, false] {
        // DECIMAL checks the final precision only when the page is requested.
        let max = 10_i128.pow(38) - 1;
        let rows = [1, 2, 3, max, max].map(|value| vec![decimal128(value)]);
        let ty = FunctionValueType::new(DataType::Decimal128(38, 0), false);
        let (factory, input) = grouped_factory("sum", &[0], &[ty], &rows, false);
        let (mut operator, control, tracker) = prepared_operator(factory);
        let state = RuntimeState::default();
        operator.apply_for_test(&state, input.clone()).unwrap();
        start_output(&mut operator, &state);
        let first = with_pages(&state, pages(3, 1024), |ctx| operator.drive(ctx)).unwrap();
        assert!(matches!(first.next, NextStep::Runnable));
        let first = first.output.unwrap();
        assert_eq!(operator.emission, Some(3));
        if withdraw {
            operator.begin_exit(ExitReason::DemandEnded).unwrap();
            assert!(control.error().is_none());
            assert!(state.error().is_none());
            assert!(operator.failed.is_none());
        } else {
            let overflow = with_pages(&state, pages(3, 1024), |ctx| {
                operator.drive(&mut ctx.operator_step(3, PipelineOperation::Pull))
            })
            .unwrap_err();
            assert_eq!(overflow.detail(), "sum result overflows DECIMAL(38)");
            assert_eq!(
                overflow.site().unwrap().operation,
                PipelineOperation::Finishing
            );
            assert!(state.error().unwrap().same_occurrence(&overflow));
            assert_failed_reentry(&mut operator, &overflow, &input);
        }
        assert!(operator.emission.is_none());
        assert!(operator.states.is_none());
        assert!(operator.key_table.is_none());
        drop(operator);
        assert_eq!(first.columns().len(), 2);
        for column in first.columns() {
            let values = column.as_any().downcast_ref::<Decimal128Array>().unwrap();
            assert!(values.iter().eq([Some(1), Some(2), Some(3)]));
        }
        drop((first, state, control, input));
        assert_eq!(tracker.current(), 0);
    }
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
        .for_operator("HashAggregationOperator", None);
    RuntimeState::default().with_query_memory(Some(binding))
}

#[test]
fn compiled_aggregate_real_limit_reaches_the_original_error_before_reentry() {
    use novarocks_failure_types::FailureProjection;
    use novarocks_memory::attribution::AttributingAllocator;
    use std::alloc::{GlobalAlloc, Layout, System};
    let (mut operator, input, _, _) = operator();
    let state = bound_aggregate_state(100 * 1024);
    operator.bind_runtime_state(&state).unwrap();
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
            let failure = operator.apply_for_test(&state, input.clone()).unwrap_err();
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
    assert_failed_reentry(&mut operator, &first, &input);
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
    let factory = AggregationOperatorFactory::try_new(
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

struct AggregatePressure {
    state: Arc<RuntimeState>,
    task: novarocks_memory::MemoryTrackingContext,
    held: novarocks_memory::MemoryGrowth,
    pump: crate::runtime::node_memory::PoolNotificationPump,
}

impl AggregatePressure {
    fn new() -> Self {
        Self::with_limit(16 << 20)
    }

    fn with_limit(limit: u64) -> Self {
        use crate::runtime::execution_runtime::{
            component_worker_with_memory, test_execution_function_set,
        };
        let manager = Arc::new(
            novarocks_memory::LocalMemoryManager::for_worker(64 << 20, 16 << 20, limit).unwrap(),
        );
        let (runtime, manager, pump) =
            component_worker_with_memory(test_execution_function_set(), manager);
        let state = RuntimeState::for_local_execution(None, None, None, Some(runtime))
            .with_test_query_memory();
        let binding = state
            .query_memory()
            .unwrap()
            .clone()
            .for_operator("HashAggregationOperator", None);
        let task = binding.memory_context().clone();
        let mut held = task.growth();
        held.set_bytes(novarocks_memory::MemoryTrackingContext::TASK_GUARANTEE_BYTES as u64)
            .unwrap();
        assert!(std::ptr::eq(task.query().pool(), manager.pool().unwrap()));
        Self {
            state: Arc::new(state.with_query_memory(Some(binding))),
            task,
            held,
            pump,
        }
    }

    fn restrict(&self) {
        self.task
            .query()
            .pool()
            .publish_capacity_bytes(self.held.remaining_bytes());
        assert!(self.task.is_task_restricted());
    }

    fn resume(&self) {
        self.task.query().pool().publish_capacity_bytes(8 << 20);
        assert!(!self.task.is_task_restricted());
    }

    fn posted(&self) -> u64 {
        self.task.query().outstanding_growth_bytes() - self.held.remaining_bytes()
    }

    fn step(
        &self,
        action: impl FnOnce(&mut DriverStep<'_>) -> ExecutionResult<StepResult>,
    ) -> ExecutionResult<StepResult> {
        self.step_with_pages(WorkPages::ENGINE, action)
    }

    fn step_with_pages(
        &self,
        work_pages: WorkPages,
        action: impl FnOnce(&mut DriverStep<'_>) -> ExecutionResult<StepResult>,
    ) -> ExecutionResult<StepResult> {
        use crate::exec::pipeline::driver_step::DriverTurn;
        let mut turn = DriverTurn::with_pages(std::num::NonZeroU64::MIN, work_pages);
        turn.bind_runtime(self.state.clone());
        let error = self.state.error_state();
        self.task
            .run(|| {
                let mut conversions = ValueConversionContext::default();
                let mut ctx = DriverStep::new(&error, &mut turn, &mut conversions)
                    .with_memory_context(Some(&self.task));
                action(&mut ctx)
            })
            .unwrap()
    }

    fn start_output(&self, operator: &mut AggregationOperator) {
        let ready = self.step(|ctx| operator.finish(ctx)).unwrap();
        assert!(ready.output.is_none());
        assert!(matches!(ready.next, NextStep::Runnable));
        assert_eq!(operator.emission, Some(0));
    }

    fn single_page(&self, operator: &mut AggregationOperator) -> Chunk {
        self.start_output(operator);
        let output = self.step(|ctx| operator.drive(ctx)).unwrap();
        assert!(matches!(output.next, NextStep::Finished));
        output.output.unwrap()
    }

    // Apply pressure exactly between the real group publication and the
    // first state allocation. Even a tiny state block must reach its gate.
    fn park_first_state(&self, operator: &mut AggregationOperator, input: Chunk) -> StepResult {
        let result = self
            .step(|ctx| {
                let mut pending = PendingAggregate {
                    input: Some(operator.prepare_input(input)?),
                    ..Default::default()
                };
                assert!(operator.advance_groups(ctx, &mut pending)?.is_none());
                self.restrict();
                operator.advance(ctx, pending)
            })
            .unwrap();
        let pending = operator.pending.as_ref().expect("parked state");
        assert!(pending.directory.is_none());
        assert!(pending.growth.block.is_some());
        result
    }

    fn assert_parked(&self, result: &StepResult, expected: u64) {
        assert!(matches!(
            result.next,
            NextStep::Wait(WaitFact {
                reason: crate::exec::pipeline::step::WaitReason::Memory,
                ..
            })
        ));
        assert!(result.output.is_none());
        assert_eq!(result.committed_rows, 0);
        assert_eq!(self.posted(), expected);
    }
}

impl Drop for AggregatePressure {
    fn drop(&mut self) {
        self.state
            .execution_runtime()
            .unwrap()
            .shutdown_driver_execution()
            .unwrap();
    }
}

fn count_batch() -> (AggregationOperatorFactory, Chunk) {
    use crate::exec::operators::family_fixture::constant_sources::{boolean, i64, null};
    count_factory(
        false,
        int64(true),
        &[
            vec![i64(7), boolean(true)],
            vec![null(), boolean(false)],
            vec![i64(7), null()],
            vec![i64(2), boolean(true)],
            vec![null(), boolean(true)],
            vec![i64(7), boolean(false)],
        ],
        true,
    )
}

fn group_counts(chunk: &Chunk) -> Vec<Vec<Option<i64>>> {
    chunk
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .collect()
        })
        .collect()
}

#[test]
fn compiled_aggregate_second_column_wait_keeps_initialized_prefix_and_exact_balance() {
    for stop in [false, true] {
        let pressure = AggregatePressure::new();
        let (factory, input) = count_batch();
        let (mut operator, _, _) = prepared_operator(factory);
        operator.bind_runtime_state(&pressure.state).unwrap();
        operator.ensure_state().unwrap();
        // Use the real two-state block constructor to cross two boundaries
        // per column with a short, independently countable input.
        let host = operator.state_host.clone().unwrap();
        let columns = operator.states.as_mut().unwrap();
        for column in columns.iter_mut() {
            *column = AggregateStateColumn::try_new(
                column.handle().clone(),
                host.clone(),
                NonZeroUsize::new(2).unwrap(),
            )
            .unwrap();
        }
        let bytes = 2 * columns[0].handle().state_layout().pad_to_align().size();
        assert!(bytes > 0 && bytes < novarocks_memory::attribution::ATTRIBUTION_THRESHOLD_BYTES);
        let mut result = pressure.park_first_state(&mut operator, input);
        for (index, lens, blocks) in [
            (0, [0, 0], [0, 0]),
            (0, [2, 0], [1, 0]),
            (1, [3, 0], [2, 0]),
            (1, [3, 2], [2, 1]),
        ] {
            pressure.assert_parked(&result, bytes as u64);
            let saved = operator.pending.as_ref().unwrap();
            assert_eq!(saved.growth.column, index);
            assert_eq!(
                saved
                    .input
                    .as_ref()
                    .unwrap()
                    .mapping
                    .as_ref()
                    .unwrap()
                    .as_slice(),
                [0, 1, 0, 2, 1, 0]
            );
            assert_eq!(operator.groups, 3);
            let states = operator.states.as_ref().unwrap();
            for column in 0..2 {
                assert_eq!(states[column].len(), lens[column]);
                assert_eq!(states[column].backing_bytes(), blocks[column] * bytes);
            }
            for _ in 0..2 {
                let still_waiting = pressure.step(|ctx| operator.drive(ctx)).unwrap();
                pressure.assert_parked(&still_waiting, bytes as u64);
                assert_eq!(operator.states.as_ref().unwrap()[index].len(), lens[index]);
            }
            if stop && index == 1 {
                operator.begin_exit(ExitReason::Canceled).unwrap();
                assert!(operator.pending.is_none() && operator.states.is_none());
                assert_eq!(pressure.posted(), 0);
                assert_eq!(
                    pressure.task.query().accounted_bytes(),
                    pressure.held.remaining_bytes() as i64
                );
                break;
            }
            // The first small block consumes its posted bytes without
            // decreasing Q. One byte of headroom admits only that allocation.
            let pool = pressure.task.query().pool();
            pool.publish_capacity_bytes(pool.accounted_bytes() as u64 + 1);
            result = pressure.step(|ctx| operator.drive(ctx)).unwrap();
        }
        if stop {
            continue;
        }
        assert_eq!(result.committed_rows, 6);
        assert!(matches!(result.next, NextStep::NeedInput));
        assert_eq!(pressure.posted(), 0);
        assert!(operator.pending.is_none());
        pressure.resume();
        let output = pressure.single_page(&mut operator);
        assert_eq!(
            group_counts(&output),
            [
                vec![Some(7), None, Some(2)],
                vec![Some(3), Some(2), Some(1)],
                vec![Some(1), Some(1), Some(1)]
            ]
        );
    }
}

#[test]
fn reduce_agg_growth_resumes_once_or_cancels_before_update_or_combine() {
    use crate::exec::operators::aggregate_callbacks::COUNTS;
    use crate::exec::operators::family_fixture::constant_sources::i64;
    for (park, cancel) in [
        (false, None),
        (true, None),
        (true, Some(0)),
        (true, Some(1)),
    ] {
        COUNTS.set([0, 0]);
        let pressure = AggregatePressure::new();
        let (factory, mut input) = grouped_factory(
            "reduce_agg",
            &[1, 2],
            &[int64(false), int64(false), int64(false)],
            &[vec![i64(7), i64(2), i64(0)], vec![i64(7), i64(3), i64(0)]],
            false,
        );
        let (partial, merge) = factory.into_local_update_stages().unwrap();
        for (stage, factory) in [partial, merge].into_iter().enumerate() {
            let (mut operator, _, _) = prepared_operator(factory);
            operator.bind_runtime_state(&pressure.state).unwrap();
            let before = COUNTS.get();
            let result = if park {
                let result = pressure.park_first_state(&mut operator, input);
                pressure.assert_parked(&result, pressure.posted());
                assert_eq!(COUNTS.get(), before);
                if cancel == Some(stage) {
                    operator.begin_exit(ExitReason::Canceled).unwrap();
                    assert!(operator.pending.is_none() && operator.states.is_none());
                    assert_eq!(pressure.posted(), 0);
                    assert_eq!(
                        pressure.task.query().accounted_bytes(),
                        pressure.held.remaining_bytes() as i64
                    );
                    assert_eq!(COUNTS.get(), before);
                    break;
                }
                pressure.resume();
                pressure.step(|ctx| operator.drive(ctx)).unwrap()
            } else {
                pressure
                    .step(|ctx| operator.apply(ctx, PreparedInput::for_test(input)))
                    .unwrap()
            };
            assert_eq!(result.committed_rows, 2);
            assert_eq!(pressure.posted(), 0);
            let output = pressure.single_page(&mut operator);
            assert_eq!(group_counts(&output), [vec![Some(7)], vec![Some(3)]]);
            assert_eq!(COUNTS.get(), [2, stage]);
            // Two nonempty contributions for the same merge group.
            let batch = output.record_batch();
            let duplicate =
                arrow::compute::concat_batches(&batch.schema(), [batch, batch]).unwrap();
            input = Chunk::new_with_chunk_schema(duplicate, output.chunk_schema_ref());
        }
    }
}

#[test]
fn map_aggregate_growth_resumes_once_or_cancels_at_either_stage() {
    use crate::exec::operators::family_fixture::constant_sources::{i64, null};
    use arrow::array::{ListArray, MapArray};
    for (name, args) in [("histogram", &[1][..]), ("multimap_agg", &[1, 2][..])] {
        for (park, cancel_at) in [
            (false, None),
            (true, None),
            (true, Some(0)),
            (true, Some(1)),
        ] {
            let pressure = AggregatePressure::new();
            let (factory, mut input) = grouped_factory(
                name,
                args,
                &[int64(false), int64(false), int64(true)],
                &[
                    vec![i64(7), i64(1), i64(4)],
                    vec![i64(7), i64(1), null()],
                    vec![i64(7), i64(1), i64(4)],
                ],
                false,
            );
            let (partial, merge) = factory.into_local_update_stages().unwrap();
            for (index, (factory, rows)) in [(partial, 3), (merge, 1)].into_iter().enumerate() {
                let (mut operator, _, _) = prepared_operator(factory);
                operator.bind_runtime_state(&pressure.state).unwrap();
                let result = if park {
                    let result = pressure.park_first_state(&mut operator, input);
                    assert!(pressure.posted() > 0);
                    pressure.assert_parked(&result, pressure.posted());
                    if cancel_at == Some(index) {
                        operator.begin_exit(ExitReason::Canceled).unwrap();
                        assert!(operator.pending.is_none() && operator.states.is_none());
                        assert_eq!(pressure.posted(), 0);
                        assert_eq!(
                            pressure.task.query().accounted_bytes(),
                            pressure.held.remaining_bytes() as i64
                        );
                        break;
                    }
                    pressure.resume();
                    pressure.step(|ctx| operator.drive(ctx)).unwrap()
                } else {
                    pressure
                        .step(|ctx| operator.apply(ctx, PreparedInput::for_test(input)))
                        .unwrap()
                };
                assert_eq!(result.committed_rows, rows);
                assert_eq!(pressure.posted(), 0);
                assert!(matches!(result.next, NextStep::NeedInput));
                input = pressure.single_page(&mut operator);
                let map = input.columns()[1]
                    .as_any()
                    .downcast_ref::<MapArray>()
                    .unwrap();
                assert_eq!(map.value_offsets(), &[0, 1]);
                let values = map.values().as_any();
                if name == "histogram" {
                    assert_eq!(values.downcast_ref::<Int64Array>().unwrap().value(0), 3);
                } else {
                    let list = values.downcast_ref::<ListArray>().unwrap().value(0);
                    assert_eq!(
                        list.as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap()
                            .iter()
                            .collect::<Vec<_>>(),
                        [Some(4), None, Some(4)]
                    );
                }
            }
        }
    }
}

#[test]
fn compiled_aggregate_growth_resumes_local_partial_and_merge_once() {
    let mut actual = Vec::new();
    for park in [false, true] {
        let pressure = AggregatePressure::new();
        let (factory, mut input) = count_batch();
        let (partial, final_stage) = factory.into_local_update_stages().unwrap();
        for (factory, rows) in [(partial, 6), (final_stage, 3)] {
            let (mut operator, _, _) = prepared_operator(factory);
            operator.bind_runtime_state(&pressure.state).unwrap();
            let mut result = if park {
                pressure.park_first_state(&mut operator, input)
            } else {
                pressure
                    .step(|ctx| operator.apply(ctx, PreparedInput::for_test(input)))
                    .unwrap()
            };
            if park {
                let layout = operator.states.as_ref().unwrap()[0]
                    .next_block_layout()
                    .unwrap();
                assert!(
                    layout.size() >= novarocks_memory::attribution::ATTRIBUTION_THRESHOLD_BYTES
                );
                let bytes =
                    (layout.size() + novarocks_memory::attribution::ATTRIBUTION_TOKEN_BYTES) as u64;
                pressure.assert_parked(&result, bytes);
                assert_eq!(operator.states.as_ref().unwrap()[0].backing_bytes(), 0);
                pressure.resume();
                result = pressure.step(|ctx| operator.drive(ctx)).unwrap();
            }
            assert_eq!(result.committed_rows, rows);
            assert_eq!(pressure.posted(), 0);
            assert!(matches!(result.next, NextStep::NeedInput));
            input = pressure.single_page(&mut operator);
        }
        actual.push(group_counts(&input));
    }
    assert_eq!(actual[0], actual[1]);
    assert_eq!(
        actual[1],
        [
            vec![Some(7), None, Some(2)],
            vec![Some(3), Some(2), Some(1)],
            vec![Some(1), Some(1), Some(1)]
        ]
    );
}

#[test]
fn compiled_aggregate_pending_growth_failure_keeps_original_error_and_returns_balance() {
    let (mut operator, input, _, _) = operator();
    let pressure = AggregatePressure::new();
    operator.bind_runtime_state(&pressure.state).unwrap();
    let result = pressure.park_first_state(&mut operator, input);
    assert!(matches!(result.next, NextStep::Wait(_)));
    assert!(pressure.posted() > 0);
    operator.state_host.as_ref().unwrap().refuse_next_layout();
    pressure.resume();
    let first = pressure
        .step(|ctx| operator.drive(&mut ctx.operator_step(7, PipelineOperation::Pull)))
        .unwrap_err();
    assert_eq!(first.site().unwrap().operation, PipelineOperation::Push);
    assert!(pressure.state.error().unwrap().same_occurrence(&first));
    assert_eq!(pressure.posted(), 0);
    assert!(operator.states.is_none() && operator.pending.is_none());
    assert!(
        pressure
            .step(|ctx| operator.drive(ctx))
            .unwrap_err()
            .same_occurrence(&first)
    );
}

#[test]
fn compiled_aggregate_empty_global_finish_resumes_through_transform_drive() {
    let pressure = AggregatePressure::new();
    let program = super::schema_prepare_tests::count_star_program();
    let factory = AggregationOperatorFactory::try_new(
        program.clone(),
        program.graph().root(),
        pressure.state.error_state(),
    )
    .unwrap();
    let bytes = factory.calls[0].handle.state_layout().pad_to_align().size() as u64;
    let mut operator = factory.create(1, 0);
    operator.set_construction_factory(aggregate_fixture::runtime_construction_factory(
        LayoutProbe::new("empty parked count"),
        pressure.state.error_state(),
    ));
    operator.prepare().unwrap();
    operator.bind_runtime_state(&pressure.state).unwrap();
    pressure.restrict();
    let result = pressure
        .step(|ctx| {
            operator.finish(ctx)?;
            operator.drive(ctx)
        })
        .unwrap();
    pressure.assert_parked(&result, bytes);
    let NextStep::Wait(wait) = result.next else {
        unreachable!()
    };
    pressure.resume();
    pressure.pump.dispatch();
    assert!(wait.is_ready(), "empty aggregate wake");
    let ready = pressure.step(|ctx| operator.drive(ctx)).unwrap();
    assert!(ready.output.is_none());
    assert!(matches!(ready.next, NextStep::Runnable));
    let output = pressure.step(|ctx| operator.drive(ctx)).unwrap();
    assert!(matches!(output.next, NextStep::Finished));
    assert_eq!(group_counts(&output.output.unwrap()), [vec![Some(0)]]);
    assert_eq!(pressure.posted(), 0);
    assert!(
        pressure
            .step(|ctx| operator.drive(ctx))
            .unwrap()
            .output
            .is_none()
    );
    operator.begin_exit(ExitReason::Finished).unwrap();
}

#[test]
fn compiled_aggregate_parked_input_advances_topn_once_after_updates() {
    use crate::exec::operators::family_fixture::constant_sources::utf8;
    let (mut operator, input, _, _) = operator_for_key_count(
        false,
        FunctionValueType::new(DataType::Utf8, true),
        &[
            vec![utf8("z".into())],
            vec![utf8("a".into())],
            vec![utf8("z".into())],
        ],
    );
    let pressure = AggregatePressure::new();
    operator.bind_runtime_state(&pressure.state).unwrap();
    let result = pressure.park_first_state(&mut operator, input);
    assert!(matches!(result.next, NextStep::Wait(_)));
    // The fixture has no scan. Feed the actual newly assigned K classes to
    // the installed boundary and session at the saved post-assignment point.
    let (topn, events) = {
        let table = operator.key_table.as_ref().unwrap();
        let ids = (0..operator.groups)
            .map(|index| table.key_id_at(index).unwrap())
            .collect::<Vec<_>>();
        let input = operator.pending.as_ref().unwrap().input.as_ref().unwrap();
        let read = table
            .read_keys(&ids, input.owner.as_ref(), &operator.control)
            .unwrap();
        CompiledAggregateTopN::observe_parked_groups(
            operator.program.graph().root(),
            operator.control.clone(),
            &read,
            &ids,
        )
    };
    operator.topn = Some(topn);
    for _ in 0..2 {
        assert!(matches!(
            pressure.step(|ctx| operator.drive(ctx)).unwrap().next,
            NextStep::Wait(_)
        ));
        assert_eq!(operator.topn.as_ref().unwrap().pending_rows(), 0);
        assert_eq!(events(), (0, 0));
    }
    pressure.resume();
    assert_eq!(
        pressure
            .step(|ctx| operator.drive(ctx))
            .unwrap()
            .committed_rows,
        3
    );
    assert_eq!(operator.topn.as_ref().unwrap().pending_rows(), 3);
    assert_eq!(events(), (0, 0));
    pressure.start_output(&mut operator);
    assert_eq!(events(), (1, 1));
    let output = pressure
        .step(|ctx| operator.drive(ctx))
        .unwrap()
        .output
        .unwrap();
    assert_eq!(
        output.columns()[1]
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .as_ref(),
        &[2, 1]
    );
    assert_eq!(events(), (1, 1));
}

// Only private cursors distinguish an actual directory wait from parking
// later on a state allocation. The seed already has room for every group.
fn directory_growth(pressure: &AggregatePressure, park: bool) -> u64 {
    let (mut operator, seed, _, _) = operator();
    operator.bind_runtime_state(&pressure.state).unwrap();
    // Keep the seed's state page smaller than the directory replacement.
    // Eight slots hold the seed plus all new groups without another page.
    operator.ensure_state().unwrap();
    let host = operator.state_host.clone().unwrap();
    let first = &mut operator.states.as_mut().unwrap()[0];
    *first =
        AggregateStateColumn::try_new(first.handle().clone(), host, NonZeroUsize::new(8).unwrap())
            .unwrap();
    pressure
        .step(|ctx| operator.apply(ctx, PreparedInput::for_test(seed.clone())))
        .unwrap();
    let before = operator
        .key_table
        .as_ref()
        .unwrap()
        .directory_capacity_for_test();
    let backing = operator.states.as_ref().unwrap()[0].backing_bytes();
    let count = before + 1;
    assert!(
        count + 2
            <= backing
                / operator.calls[0]
                    .handle
                    .state_layout()
                    .pad_to_align()
                    .size()
    );
    let additional = Chunk::try_new_with_chunk_schema(
        RecordBatch::try_new(
            seed.schema().clone(),
            vec![Arc::new(Int64Array::from_iter_values(3..3 + count as i64)) as ArrayRef],
        )
        .unwrap(),
        seed.chunk_schema_ref(),
    )
    .unwrap();
    let query = pressure.task.query();
    let background = pressure.held.remaining_bytes();
    if park {
        pressure.restrict();
    }
    let mut result = pressure
        .step(|ctx| operator.apply(ctx, PreparedInput::for_test(additional)))
        .unwrap();
    let mut duplicate = None;
    if park {
        let target = operator
            .pending
            .as_ref()
            .unwrap()
            .directory
            .as_ref()
            .unwrap()
            .posted();
        assert!(target > 0);
        let before_install = query.accounted_bytes() as u64;
        for _ in 0..2 {
            pressure.assert_parked(&result, target);
            let pending = operator.pending.as_ref().unwrap();
            assert!(pending.input.as_ref().unwrap().mapping.is_none());
            assert!(pending.growth.block.is_none());
            assert_eq!(pending.directory.as_ref().unwrap().posted(), target);
            assert_eq!(operator.groups, 2);
            let table = operator.key_table.as_ref().unwrap();
            assert_eq!(table.len(), 2);
            assert_eq!(table.directory_capacity_for_test(), before);
            assert_eq!(query.accounted_bytes() as u64, before_install);
            assert_eq!(query.pool().outstanding_growth_bytes(), background + target);
            result = pressure.step(|ctx| operator.drive(ctx)).unwrap();
        }
        pressure.assert_parked(&result, target);
        pressure.resume();
        result = pressure.step(|ctx| operator.drive(ctx)).unwrap();
        duplicate = Some(before_install + target);
    }
    assert!(matches!(result.next, NextStep::NeedInput));
    assert_eq!(result.committed_rows, count as u64);
    assert!(
        operator
            .key_table
            .as_ref()
            .unwrap()
            .directory_capacity_for_test()
            > before
    );
    assert_eq!(
        operator.states.as_ref().unwrap()[0].backing_bytes(),
        backing
    );
    assert_eq!(pressure.posted(), 0);
    assert_eq!(query.outstanding_growth_bytes(), background);
    assert_eq!(query.pool().outstanding_growth_bytes(), background);
    let output = pressure.single_page(&mut operator);
    let rows = group_counts(&output);
    assert_eq!(
        rows[0],
        (1..=count as i64 + 2).map(Some).collect::<Vec<_>>()
    );
    assert_eq!(rows[1], vec![Some(1); count + 2]);
    drop((output, operator));
    assert_eq!(pressure.posted(), 0);
    // Include final key reads and result production. The same budget must
    // still reject a second posting at the original directory boundary.
    let peak = query.peak_bytes();
    if let Some(duplicate) = duplicate {
        assert!(peak < duplicate, "full peak {peak}, duplicate {duplicate}");
    }
    peak
}

#[test]
fn compiled_aggregate_directory_growth_keeps_existing_state_block_and_limits_the_next_step() {
    // Calibrate from the actual host, then replay both schedules against the
    // same narrow query limit. Neither path can afford a duplicate posting.
    let limit = directory_growth(&AggregatePressure::new(), true);
    for park in [false, true] {
        let pressure = AggregatePressure::with_limit(limit);
        assert_eq!(pressure.task.query().limit_bytes(), limit);
        assert!(directory_growth(&pressure, park) <= limit);
    }
}

// The original Task and K table have published the seed before cancellation.
// Dropping the unpublished directory must refund both pool and query balances.
#[test]
fn compiled_aggregate_cancel_directory_drops_initialized_and_unpublished_groups() {
    let pressure = AggregatePressure::new();
    let (mut operator, seed, _, _) = operator();
    operator.bind_runtime_state(&pressure.state).unwrap();
    pressure
        .step(|ctx| operator.apply(ctx, PreparedInput::for_test(seed.clone())))
        .unwrap();
    let next = Chunk::try_new_with_chunk_schema(
        RecordBatch::try_new(
            seed.schema().clone(),
            vec![Arc::new(Int64Array::from_iter_values(3..19)) as ArrayRef],
        )
        .unwrap(),
        seed.chunk_schema_ref(),
    )
    .unwrap();
    pressure.restrict();
    let result = pressure
        .step(|ctx| operator.apply(ctx, PreparedInput::for_test(next)))
        .unwrap();
    let target = operator
        .pending
        .as_ref()
        .unwrap()
        .directory
        .as_ref()
        .unwrap()
        .posted();
    assert!(target > 0);
    pressure.assert_parked(&result, target);
    assert_eq!(operator.groups, 2);
    operator.begin_exit(ExitReason::Canceled).unwrap();
    assert!(
        operator.pending.is_none() && operator.states.is_none() && operator.key_table.is_none()
    );
    assert_eq!(pressure.posted(), 0);
    let query = pressure.task.query();
    assert_eq!(
        query.pool().outstanding_growth_bytes(),
        pressure.held.remaining_bytes()
    );
    assert_eq!(
        query.accounted_bytes(),
        pressure.held.remaining_bytes() as i64
    );
}

// The checked Partial producer receives z,y,x,w,v,v, ordered ascending with
// limit two. Five new groups force three replacements. Inspect its private
// cursor before and after directory publication, plus the actual RF events.
#[test]
fn compiled_aggregate_topn_directory_wait_observes_each_group_and_input_once() {
    use crate::exec::operators::compiled_grouped_topn::tests::ordered_pressure_input;
    let pressure = AggregatePressure::new();
    let (factory, input, events) = ordered_pressure_input(&pressure.state);
    assert_eq!(factory.memory_role(), "HashAggregationOperator");
    let (mut operator, _, _) = prepared_operator(factory);
    operator.bind_runtime_state(&pressure.state).unwrap();
    pressure.restrict();
    let mut result = pressure
        .step(|ctx| operator.apply(ctx, PreparedInput::for_test(input)))
        .unwrap();
    let posted = operator
        .pending
        .as_ref()
        .unwrap()
        .directory
        .as_ref()
        .unwrap()
        .posted();
    assert!(posted > 0);
    for _ in 0..2 {
        pressure.assert_parked(&result, posted);
        assert_eq!(operator.groups, 0);
        let topn = operator.topn.as_ref().unwrap();
        assert_eq!(topn.observed_groups(), 0);
        assert_eq!(topn.pending_rows(), 0);
        assert_eq!(events(), (0, 0));
        result = pressure.step(|ctx| operator.drive(ctx)).unwrap();
    }
    pressure.assert_parked(&result, posted);
    pressure.resume();
    result = pressure.step(|ctx| operator.drive(ctx)).unwrap();
    assert_eq!(result.committed_rows, 6);
    assert!(matches!(result.next, NextStep::NeedInput));
    let topn = operator.topn.as_ref().unwrap();
    assert_eq!(topn.observed_groups(), 5);
    assert_eq!(topn.pending_rows(), 6);
    assert_eq!(events(), (0, 0));
    pressure.start_output(&mut operator);
    assert_eq!(events(), (1, 1));
    for rows in [3, 2] {
        let output = pressure
            .step_with_pages(pages(3, 1024), |ctx| operator.drive(ctx))
            .unwrap();
        assert_eq!(output.output.unwrap().len(), rows);
        assert_eq!(matches!(output.next, NextStep::Finished), rows == 2);
        assert_eq!(events(), (1, 1));
    }
    assert_eq!(events(), (1, 1));
    assert_eq!(pressure.posted(), 0);
}

// A resumed empty global group fails on its original finishing allocation.
// The outer transform calls drive as Pull, which must not replace that site.
#[test]
fn compiled_aggregate_resumed_empty_finish_reports_the_original_phase() {
    let pressure = AggregatePressure::new();
    let program = super::schema_prepare_tests::count_star_program();
    let factory = AggregationOperatorFactory::try_new(
        program.clone(),
        program.graph().root(),
        pressure.state.error_state(),
    )
    .unwrap();
    let (mut operator, _, _) = prepared_operator(factory);
    operator.bind_runtime_state(&pressure.state).unwrap();
    pressure.restrict();
    let result = pressure.step(|ctx| operator.finish(ctx)).unwrap();
    let pending = operator.pending.as_ref().unwrap();
    assert!(pending.input.is_none() && pending.growth.block.is_some());
    pressure.assert_parked(
        &result,
        pending
            .growth
            .block
            .as_ref()
            .unwrap()
            .balance
            .remaining_bytes(),
    );
    operator.state_host.as_ref().unwrap().refuse_next_layout();
    pressure.resume();
    let first = pressure
        .step(|ctx| operator.drive(&mut ctx.operator_step(3, PipelineOperation::Pull)))
        .unwrap_err();
    assert_eq!(
        first.site().unwrap().operation,
        PipelineOperation::Finishing
    );
    assert!(pressure.state.error().unwrap().same_occurrence(&first));
    assert!(
        pressure
            .step(|ctx| operator.drive(ctx))
            .unwrap_err()
            .same_occurrence(&first)
    );
    assert_eq!(pressure.posted(), 0);
}
