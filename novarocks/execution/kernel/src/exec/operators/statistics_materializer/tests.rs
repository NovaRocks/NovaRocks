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

use super::*;
use crate::exec::chunk::{ChunkSchema, RootArrayStorageLimits, borrowed_root_chunk_storage};
use crate::runtime::task::io::{
    ResultWriteCredit, RootInputAdmission, RootInputAuthority, RootResultWriteSpec,
};
use novarocks_connector_types::MAX_CONNECTOR_STATISTICS_RESULT_BATCH_BYTES;
use novarocks_execution_types::TaskIdentity;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_local_program::arrow_metadata_owner::{
    ArrowMetadataOwner, FieldMetadataOrigins, MetadataOwnedField, MetadataOwnerLimits,
};
use novarocks_result_types::{
    FrozenRootOutput, InternalResultDomain, RootOutputContract, RootProfileId,
};

fn with_context<T>(
    state: &RuntimeState,
    action: impl FnOnce(&mut DriverStep<'_>) -> ExecutionResult<T>,
) -> ExecutionResult<T> {
    let control = state.error_state();
    let mut work = crate::exec::pipeline::driver_step::DriverTurn::new(std::num::NonZeroU64::MIN);
    action(&mut DriverStep::new(
        &control,
        &mut work,
        &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
    ))
}
fn push(step: &mut dyn StepOperator, state: &RuntimeState, chunk: Chunk) -> ExecutionResult<()> {
    with_context(state, |ctx| {
        match step.try_push(ctx, RawInput::for_test(chunk)) {
            InputResult::Accepted(result) => result.map(|_| ()),
            InputResult::Rejected { failure, .. } => Err(failure),
            InputResult::Deferred { .. } => panic!("fixture receiver has a live continuation"),
        }
    })
}
fn finish(step: &mut dyn StepOperator, state: &RuntimeState) -> ExecutionResult<()> {
    with_context(state, |ctx| step.finish(ctx))
}
fn covered(
    step: &mut dyn StepOperator,
    state: &RuntimeState,
    permit: &RootInputPermit,
) -> ExecutionResult<RootStep> {
    with_context(state, |ctx| step.drive_with_root_input(ctx, permit))
}

fn metadata() -> ArrowMetadataOwner {
    ArrowMetadataOwner::try_new(
        Vec::new(),
        MetadataOwnerLimits {
            entries: 0,
            construction_bytes: 0,
        },
    )
    .unwrap()
}
fn schema() -> ChunkSchemaRef {
    let mut owners = Vec::<MetadataOwnedField>::new();
    let mut field = |name: &str, ty| {
        let owner = metadata().into_field(name.into(), ty, false);
        let field = owner.field().clone();
        owners.push(owner);
        field
    };
    let item = field("item", DataType::Int32);
    let key = field("key", DataType::Utf8);
    let value = field("value", DataType::Utf8);
    let entries = field("entries", DataType::Struct(vec![key, value].into()));
    let fields = vec![
        field("input_fields", DataType::List(item)),
        field("blob_type", DataType::Utf8),
        field("body", DataType::Binary),
        field("properties", DataType::Map(entries, false)),
    ];
    let source = metadata().into_schema(fields.into());
    ChunkSchema::try_ref_from_owned_schema_and_slot_ids(
        &source,
        &FieldMetadataOrigins::try_new(owners, 8).unwrap(),
        &[
            SlotId::new(1),
            SlotId::new(2),
            SlotId::new(3),
            SlotId::new(4),
        ],
    )
    .unwrap()
}
fn factory(
    ids: Vec<i32>,
    blob: String,
    max_rows: usize,
    mappings: usize,
) -> ExecutionResult<StatisticsMaterializerFactory> {
    fixture_factory(
        vec![(SlotId::new(99), ids, blob); mappings],
        &[SlotId::new(99)],
        max_rows,
    )
}

fn fixture_factory(
    mappings: Vec<(SlotId, Vec<i32>, String)>,
    input_slots: &[SlotId],
    max_rows: usize,
) -> ExecutionResult<StatisticsMaterializerFactory> {
    use crate::exec::operators::family_fixture::{self, constant_sources};
    use novarocks_expression_types::RootScope;
    use novarocks_physical_plan::{ConstantPools, FragmentId, NodeId, ValueOrigin};
    use novarocks_scalar_types::{EvaluationDemand, FunctionValueType};

    // This component still owns its original schema/funding fixture. Its
    // scalar label now has a real program root, obtained from its author.
    let sources = constant_sources::Sources::new();
    let mut builder = constant_sources::FragmentBuilder::new(FragmentId::new(74), &sources);
    let source = NodeId::new(0);
    let project = NodeId::new(1);
    let ty = FunctionValueType::new(DataType::Utf8, false);
    family_fixture::values(&mut builder, source, &[], &[vec![]]);
    let mut bindings = Vec::with_capacity(mappings.len());
    let mut assignments = Vec::with_capacity(mappings.len());
    for (slot, ids, blob) in mappings {
        let definition = builder.constant(
            project,
            ty.clone(),
            constant_sources::utf8(blob.into_boxed_str()),
        );
        let root = builder
            .unit(project)
            .unwrap()
            .root(definition, EvaluationDemand::Value, RootScope::Port(0))
            .unwrap();
        let output = builder
            .add_value(
                ty.clone(),
                ValueOrigin::Expr {
                    node: project,
                    root,
                },
            )
            .unwrap();
        bindings.push((slot, ids));
        assignments.push((root, output));
    }
    let outputs = assignments.iter().map(|&(_, value)| value).collect();
    builder
        .add_project(project, source, assignments.into_boxed_slice(), outputs)
        .unwrap();
    let program = family_fixture::compile(
        family_fixture::package(builder, project, ConstantPools::empty(), 1),
        1,
    );
    let novarocks_local_program::ProgramNodeKind::Project { exprs, .. } =
        program.graph().nodes()[program.graph().root().index()].kind()
    else {
        panic!("the label author is Project");
    };
    assert_eq!(bindings.len(), exprs.len());
    let mappings = bindings
        .into_iter()
        .zip(exprs)
        .map(|((slot, ids), &expr_id)| UnpivotValueMapping {
            input_value_slot_id: slot,
            constants: vec![
                UnpivotConstant::Int32List(ids),
                UnpivotConstant::Scalar {
                    expr_id,
                    nullable: false,
                },
                UnpivotConstant::Utf8Map(Vec::new()),
            ],
        })
        .collect();
    StatisticsMaterializerFactory::from_test_facts(
        program,
        SlotId::new(3),
        vec![SlotId::new(1), SlotId::new(2), SlotId::new(4)],
        mappings,
        input_slots,
        schema(),
        0,
        max_rows,
        MAX_CONNECTOR_STATISTICS_RESULT_BATCH_BYTES,
    )
}
fn operator(factory: StatisticsMaterializerFactory) -> StatisticsMaterializer {
    StatisticsMaterializer {
        receiver: ReceiverSlot::new(StatisticsPreparation::default()),
        next: NextStep::NeedInput,
        failure: None,
        output: factory.0.schema.fixture_schema().cloned(),
        fixed_capacity: match &factory.0.schema {
            #[cfg(test)]
            StatisticsSchemaPreparation::Fixture { fixed_capacity, .. } => *fixed_capacity,
            StatisticsSchemaPreparation::Compiled(_) => 0,
        },
        definition: factory.0,
        construction: None,
        input: None,
        workspace: None,
        cursor: 0,
        finishing: false,
    }
}
fn input(rows: &[&[u8]]) -> (Chunk, std::sync::Weak<BinaryArray>) {
    let array = Arc::new(BinaryArray::from_iter_values(rows.iter().copied()));
    let weak = Arc::downgrade(&array);
    let schema = Arc::new(
        ChunkSchema::try_new(vec![crate::exec::chunk::ChunkSlotSchema::new_with_field(
            SlotId::new(99),
            arrow::datatypes::Field::new("aggregate", DataType::Binary, false),
            None,
            None,
        )])
        .unwrap(),
    );
    (
        Chunk::try_new_with_chunk_schema(
            RecordBatch::try_new(schema.arrow_schema_ref(), vec![array]).unwrap(),
            schema,
        )
        .unwrap(),
        weak,
    )
}
fn permit() -> RootInputPermit {
    let spec = RootResultWriteSpec {
        task: TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        ),
        contract: Arc::new(RootOutputContract::new(
            RootProfileId::V1,
            FrozenRootOutput::InternalFacts(InternalResultDomain::StatisticsArtifactV1),
        )),
    };
    let authority = RootInputAuthority::new(
        &spec,
        Arc::new(crate::runtime::execution_health::ExecutionHealth::new()),
    );
    let crate::runtime::task::io::RootInputReservationAdmission::Granted(mut reservation) =
        authority.try_reserve().unwrap()
    else {
        panic!("one original reservation");
    };
    let mut credit = Some(ResultWriteCredit::new(reservation.required_bytes(), |_| {}));
    let RootInputAdmission::Granted(permit) = reservation.try_bind(&mut credit).unwrap() else {
        panic!("one original grant");
    };
    permit
}
#[test]
fn bounded_steps_advance_the_same_workspace_under_the_original_grant() {
    let state = RuntimeState::default();
    let mut source = operator(factory(vec![1], "theta".into(), 1, 1).unwrap());
    let (input, weak) = input(&[b"body"]);
    push(&mut source, &state, input).unwrap();
    let grant = permit();
    assert!(source.workspace.is_none());
    assert!(source.receiver.is_occupied());
    assert!(weak.upgrade().is_some());

    assert!(matches!(
        covered(&mut source, &state, &grant).unwrap(),
        RootStep::Pending(RootPending::Runnable)
    ));
    let original = source.workspace.as_ref().unwrap();
    let generation = original.generation;
    let buffer = original.body.as_ptr();
    let row = original.row;
    let offset = original.offset;
    assert!(matches!(
        covered(&mut source, &state, &grant).unwrap(),
        RootStep::Pending(RootPending::Runnable)
    ));
    let retained = source.workspace.as_ref().unwrap();
    assert_eq!(retained.generation, generation);
    assert_eq!(generation, grant.generation());
    assert_eq!(retained.body.as_ptr(), buffer);
    assert!((retained.row, retained.offset) > (row, offset));
    source.release_root_workspace();
    source.cancel();
    assert!(weak.upgrade().is_none());
    assert!(state.error().is_none());
}

#[test]
fn unicode_large_body_continues_without_growth_and_finalizes_on_a_separate_turn() {
    let label = "统计λ".repeat(7000);
    let body = vec![0xff; 512 * 1024];
    let (chunk, weak) = input(&[&body]);
    let mut source = operator(factory(vec![1, 3, 9], label.clone(), 4096, 1).unwrap());
    let state = RuntimeState::default();
    let permit = permit();
    push(&mut source, &state, chunk).unwrap();
    finish(&mut source, &state).unwrap();
    assert!(matches!(
        covered(&mut source, &state, &permit).unwrap(),
        RootStep::Pending(RootPending::Runnable)
    ));
    let reserved = Sizes::default()
        .add(3, label.len(), body.len())
        .unwrap()
        .capacity(1, source.fixed_capacity)
        .unwrap();
    let capacities = |w: &Workspace| {
        [
            w.ids_offsets.capacity(),
            w.ids.capacity(),
            w.blob_offsets.capacity(),
            w.blob.capacity(),
            w.body_offsets.capacity(),
            w.body.capacity(),
            w.map_offsets.capacity(),
        ]
    };
    let original = capacities(source.workspace.as_ref().unwrap());
    let mut turns = 0;
    while source.workspace.as_ref().unwrap().row == 0 {
        let w = source.workspace.as_mut().unwrap();
        let (examined, work) = w
            .advance(source.input.as_ref().unwrap(), &source.definition)
            .unwrap();
        assert!(examined <= BYTE_QUANTUM && work <= WORK_QUANTUM);
        assert_eq!(capacities(w), original);
        turns += 1;
    }
    assert!(turns > 16);
    let RootStep::Complete(StepResult {
        output: Some(output),
        ..
    }) = covered(&mut source, &state, &permit).unwrap()
    else {
        panic!("separate finalization turn");
    };
    assert_eq!(
        output
            .record_batch()
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        label
    );
    assert_eq!(
        output
            .record_batch()
            .column(2)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap()
            .value(0),
        body
    );
    let actual = borrowed_root_chunk_storage(
        &output,
        RootArrayStorageLimits {
            bytes: MAX_CONNECTOR_STATISTICS_RESULT_BATCH_BYTES,
            nodes: 8192,
            depth: 64,
        },
    )
    .unwrap();
    assert!(
        actual <= reserved,
        "actual {actual} exceeds prepaid {reserved}"
    );
    assert!(weak.upgrade().is_none());
    assert!(matches!(source.data_next(), NextStep::Finished));
}
fn actual_factory(
    tracker: &Arc<crate::runtime::mem_tracker::MemTracker>,
    error: &Arc<crate::runtime::runtime_state::RuntimeErrorState>,
) -> Arc<dyn InputConstructionFactory> {
    crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        tracker.clone(),
        error.clone(),
    )
    .unwrap()
}

#[test]
fn compiled_statistics_schema_last_slot_retains_prepare_owner_after_output_exit() {
    let tracker =
        crate::runtime::mem_tracker::MemTracker::new_root("compiled statistics last schema slot");
    let state = RuntimeState::default();
    let graph = compiled_graph(true, &state);
    let error = state.error_state();
    let error_weak = Arc::downgrade(&error);
    let creation = actual_factory(&tracker, &error);
    let mut values = graph.pipelines[0].factories[0].create(0, 0);
    values.set_mem_tracker(tracker.clone());
    values.set_construction_factory(creation.clone());
    values.bind_runtime_state(&state).unwrap();
    values.prepare().unwrap();
    let input = with_context(&state, |ctx| values.as_mut().drive(ctx))
        .unwrap()
        .output
        .unwrap();
    let mut operator = graph.pipelines[0].factories[1].create(0, 0);
    assert!(operator.creates_typed_storage());
    operator.set_construction_factory(creation.clone());
    operator.prepare().unwrap();
    let processor = operator.as_mut();
    push(processor, &state, input).unwrap();
    finish(processor, &state).unwrap();
    let permit = permit();
    let output = loop {
        match covered(processor, &state, &permit).unwrap() {
            RootStep::Pending(RootPending::Runnable) => {}
            RootStep::Complete(StepResult {
                output: Some(chunk),
                ..
            }) => break chunk,
            RootStep::Complete(StepResult { output: None, .. }) => {
                panic!("the admitted body must be emitted")
            }
            RootStep::Pending(other) => panic!("unexpected continuation: {other:?}"),
        }
    };
    assert_eq!(
        output
            .record_batch()
            .column(2)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap()
            .value(0),
        b"actual decoded aggregate"
    );
    let slot = output.chunk_schema().slots()[0].clone();
    drop(operator);
    drop(values);
    drop(graph);
    drop(creation);
    drop(error);
    drop(state);
    drop(permit);
    assert!(
        error_weak.upgrade().is_none(),
        "the output keeps no RuntimeErrorState"
    );
    assert!(tracker.current() > 0);
    drop(output);
    assert!(
        tracker.current() > 0,
        "a last slot retains its actual schema creator"
    );
    drop(slot);
    assert_eq!(tracker.current(), 0);
}

#[test]
fn compiled_statistics_prepare_refusal_preserves_actual_memory_cause_and_old_host() {
    let tracker =
        crate::runtime::mem_tracker::MemTracker::new_root("compiled statistics prepare refusal");
    let state = RuntimeState::default();
    let graph = compiled_graph(true, &state);
    let creation = actual_factory(&tracker, &state.error_state());
    let mut operator = graph.pipelines[0].factories[1].create(0, 0);
    operator.set_construction_factory(creation.clone());
    let before = tracker.current();
    tracker.install_limit_once(before + 1).unwrap();
    let refused = operator.prepare().unwrap_err();
    assert!(
        matches!(
            refused.cause(),
            crate::runtime::task::ExecutionFailureCause::Construction(ConstructionFailure::Memory(
                _
            ))
        ),
        "{refused:?}"
    );
    assert_eq!(tracker.current(), before);
    drop(operator);
    drop(graph);
    drop(creation);
    drop(state);
    assert_eq!(tracker.current(), 0);
}

/// Real published PhysicalPlan facts go through local-compiler and the
/// compiled pipeline, including the exact protected-result sink boundary.
fn compiled_graph(
    protected: bool,
    state: &RuntimeState,
) -> crate::exec::pipeline::builder::PipelineGraph {
    let fixture_sources = crate::exec::operators::family_fixture::constant_sources::Sources::new();

    use crate::exec::pipeline::builder::{
        build_compiled_pipeline_graph, compile_family_fixture, family_package_with_sink_and_names,
        family_values,
    };
    use crate::exec::pipeline::{
        binding::{ExchangeBindings, ScanBindings},
        dependency::DependencyManager,
    };
    use novarocks_physical_plan::{
        ConstantPoolId, ConstantPools, ConstantReference, FragmentId, FragmentSink, NodeId,
        NodeKind, UnpivotConstant as PhysicalConstant, UnpivotSpec,
        UnpivotValueMapping as PhysicalMapping, ValueOrigin,
    };
    use novarocks_scalar_types::{
        CompileControlError, CompilePhase, FunctionValueType, PureCompileControl,
    };
    struct PureFixtureControl;
    impl PureCompileControl for PureFixtureControl {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            Ok(())
        }
    }
    let pure = PureFixtureControl;
    // Explicit tiny FE fixture admission. It is neither a BE grant nor a
    // production candidate/default receiving profile.
    let policy =
        novarocks_functions::ConstantValidation::bounded(novarocks_functions::ConstantPolicy {
            max_rows: 16,
            max_array_nodes: 128,
            max_logical_elements: 1024,
            max_retained_buffer_bytes: 1 << 20,
            max_type_depth: 64,
            max_type_nodes: 4096,
            max_dictionary_depth: 64,
            max_metadata_bytes: 1 << 20,
            max_library_validation_work: 1 << 20,
            max_library_validation_bytes: 1 << 20,
        });
    let item = Arc::new(arrow::datatypes::Field::new("item", DataType::Int32, false));
    let list_type = DataType::List(item.clone());
    let list = ListArray::try_new(
        item,
        OffsetBuffer::from_lengths([1]),
        Arc::new(Int32Array::from(vec![1])),
        None,
    )
    .unwrap();
    let list_binding = FunctionValueType::new(list_type.clone(), false);
    let list_pool = novarocks_functions::ConstantPool::try_new(
        Arc::new(arrow::datatypes::Field::new("ids", list_type, false)),
        list_binding.clone(),
        list.to_data(),
        policy,
        CompilePhase::Validate,
        &pure,
    )
    .unwrap();
    let entry_fields: arrow::datatypes::Fields = vec![
        Arc::new(arrow::datatypes::Field::new("key", DataType::Utf8, false)),
        Arc::new(arrow::datatypes::Field::new("value", DataType::Utf8, false)),
    ]
    .into();
    let entries = Arc::new(arrow::datatypes::Field::new(
        "entries",
        DataType::Struct(entry_fields.clone()),
        false,
    ));
    let map_type = DataType::Map(entries.clone(), false);
    let map = MapArray::try_new(
        entries,
        OffsetBuffer::from_lengths([0]),
        StructArray::try_new(
            entry_fields,
            vec![
                Arc::new(StringArray::from(Vec::<&str>::new())),
                Arc::new(StringArray::from(Vec::<&str>::new())),
            ],
            None,
        )
        .unwrap(),
        None,
        false,
    )
    .unwrap();
    let map_binding = FunctionValueType::new(map_type.clone(), false);
    let map_pool = novarocks_functions::ConstantPool::try_new(
        Arc::new(arrow::datatypes::Field::new("properties", map_type, false)),
        map_binding.clone(),
        map.to_data(),
        policy,
        CompilePhase::Validate,
        &pure,
    )
    .unwrap();
    let mut constants = ConstantPools::empty();
    constants.insert(ConstantPoolId::new(1), list_pool).unwrap();
    constants.insert(ConstantPoolId::new(2), map_pool).unwrap();
    let mut builder =
        crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
            FragmentId::new(73),
            &fixture_sources,
        );
    let source = NodeId::new(0);
    let target = NodeId::new(1);
    let body_type = FunctionValueType::new(DataType::Binary, false);
    let source_columns = family_values(
        &mut builder,
        source,
        std::slice::from_ref(&body_type),
        &[vec![
            crate::exec::operators::family_fixture::constant_sources::binary(
                b"actual decoded aggregate".to_vec().into_boxed_slice(),
            ),
        ]],
    );
    let label_type = FunctionValueType::new(DataType::Utf8, false);
    let label = builder.constant(
        target,
        label_type.clone(),
        crate::exec::operators::family_fixture::constant_sources::utf8("theta".into()),
    );
    let label = builder
        .unit(target)
        .unwrap()
        .root(
            label,
            novarocks_scalar_types::EvaluationDemand::Value,
            novarocks_expression_types::RootScope::Port(0),
        )
        .unwrap();
    let output = [list_binding, label_type, body_type, map_binding]
        .into_iter()
        .enumerate()
        .map(|(ordinal, ty)| {
            builder
                .add_value(
                    ty,
                    ValueOrigin::NodeOutput {
                        node: target,
                        output_ordinal: ordinal as u32,
                    },
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    builder
        .add_row_rewriting(
            target,
            source,
            Some(&std::collections::BTreeMap::new()),
            output.clone().into_boxed_slice(),
            NodeKind::Unpivot {
                spec: UnpivotSpec {
                    passthrough: Box::default(),
                    value_output: output[2],
                    literal_outputs: Box::from([output[0], output[1], output[3]]),
                    mappings: Box::from([PhysicalMapping {
                        input: source_columns[0],
                        constants: Box::from([
                            PhysicalConstant::Int32List(ConstantReference {
                                pool: ConstantPoolId::new(1),
                                ordinal: 0,
                            }),
                            PhysicalConstant::Scalar(label),
                            PhysicalConstant::Utf8Map(ConstantReference {
                                pool: ConstantPoolId::new(2),
                                ordinal: 0,
                            }),
                        ]),
                    }]),
                    max_output_rows: 4096,
                    max_output_bytes: u64::try_from(MAX_CONNECTOR_STATISTICS_RESULT_BATCH_BYTES)
                        .unwrap(),
                },
            },
        )
        .unwrap();
    let package = family_package_with_sink_and_names(
        builder,
        target,
        constants,
        1,
        if protected {
            FragmentSink::RootResult(Box::new(RootOutputContract::new(
                RootProfileId::V1,
                FrozenRootOutput::InternalFacts(InternalResultDomain::StatisticsArtifactV1),
            )))
        } else {
            FragmentSink::Result
        },
        Some(&["input_fields", "blob_type", "body", "properties"]),
    );
    let program = compile_family_fixture(package, 1);
    build_compiled_pipeline_graph(
        &program,
        ExchangeBindings::default(),
        ScanBindings::default(),
        crate::runtime::task::CompiledWriterBindings::default(),
        None,
        DependencyManager::new(),
        1,
        Some(1),
        crate::runtime::execution_runtime::test_execution_function_set(),
        state.error_state(),
    )
    .unwrap()
}

#[test]
fn real_compiled_builder_selects_the_protected_source_only_for_statistics_root() {
    for protected in [true, false] {
        let state = RuntimeState::default();
        let graph = compiled_graph(protected, &state);
        assert_eq!(graph.pipelines.len(), 1);
        let factories = &graph.pipelines[0].factories;
        assert_eq!(factories.len(), 2);
        assert_eq!(factories[1].name() == NAME, protected);
        if protected {
            let tracker = crate::runtime::mem_tracker::MemTracker::new_root(
                "compiled statistics protected source",
            );
            let construction = actual_factory(&tracker, &state.error_state());
            let mut source = factories[0].create(0, 0);
            source.set_mem_tracker(tracker.clone());
            source.set_construction_factory(construction.clone());
            source.bind_runtime_state(&state).unwrap();
            source.prepare().unwrap();
            let input = with_context(&state, |ctx| source.as_mut().drive(ctx))
                .unwrap()
                .output
                .unwrap();
            let mut invalid = factories[1].create(0, 0);
            invalid.set_construction_factory(construction.clone());
            invalid.prepare().unwrap();
            let invalid_state = RuntimeState::default();
            push(invalid.as_mut(), &invalid_state, input.clone()).unwrap();
            assert!(with_context(&invalid_state, |ctx| invalid.as_mut().drive(ctx)).is_err());
            invalid.cancel();
            drop(invalid);
            let mut materializer = factories[1].create(0, 0);
            materializer.set_construction_factory(construction);
            materializer.prepare().unwrap();
            let materializer = materializer.as_mut();
            push(materializer, &state, input).unwrap();
            let permit = permit();
            loop {
                match covered(materializer, &state, &permit).unwrap() {
                    RootStep::Pending(RootPending::Runnable) => {}
                    RootStep::Complete(StepResult {
                        output: Some(chunk),
                        ..
                    }) => {
                        assert_eq!(
                            chunk
                                .record_batch()
                                .column(2)
                                .as_any()
                                .downcast_ref::<BinaryArray>()
                                .unwrap()
                                .value(0),
                            b"actual decoded aggregate"
                        );
                        assert!(
                            borrowed_root_chunk_storage(
                                &chunk,
                                RootArrayStorageLimits {
                                    bytes: 32 << 20,
                                    nodes: 8192,
                                    depth: 64
                                }
                            )
                            .is_ok()
                        );
                        break;
                    }
                    RootStep::Complete(StepResult { output: None, .. }) => {
                        panic!("actual output disappeared")
                    }
                    RootStep::Pending(other) => panic!("unexpected continuation: {other:?}"),
                }
            }
        }
    }
}

fn sql_authored_statistics_materializer(
    label: &str,
    artifact_count: i32,
    construction: &dyn InputConstructionFactory,
) -> (StatisticsMaterializerFactory, Chunk) {
    use novarocks_connector_api::connector::{
        StatisticsArtifactIdentity, StatisticsRequiredAggregation,
    };
    use novarocks_connector_types::ConnectorReadBinding;
    use novarocks_connector_types::StatisticsScanColumn;
    use novarocks_connector_types::{
        CatalogHandle, CatalogVersion, ConnectorCodecCategory, ConnectorEncodedPayload,
        ConnectorEnvelopeHeader, ConnectorInstanceDescriptor, ConnectorInstanceId,
        ConnectorProviderId, ConnectorReadRelationPayload,
    };
    use novarocks_functions::{ConstantValidation, EngineFunctionCatalogBuilder};
    use novarocks_local_compiler::compile_fragment;
    use novarocks_local_program::ProgramNodeKind;
    use novarocks_physical_plan::{
        ExactInputVersion, PipelineDopDomain, PlanVersionId, ProviderColumnReference,
        ProviderReadReference,
    };
    use novarocks_plan_codec::physical_package_v2::{
        PackageDecodeLimits, decode_fragment_package, encode_fragment_package,
    };
    use novarocks_plan_codec::resource_preflight_v2::FragmentDecodeResourceModel;
    use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionValueType};
    use novarocks_sql::{
        binding::SqlTableBindingAllocator,
        compiler::{
            ProviderReadColumnFact, ProviderReadFact, ProviderReadLimitFact,
            ProviderReadProperties, ProviderReadRequestBinding, ProviderReadStaticContract,
            SessionOptimizerSettings, SqlCompileControl,
        },
        planning::dml::{
            DmlFinalPlanContext, DmlFinalizedProviderReadSet, StatisticsConnectorScan,
            build_final_statistics_connector_plan, statistics_provider_read_need,
        },
    };
    use novarocks_test_compile_to_execute::compiler_results::{
        compile_options, source_packages, validate_package,
    };
    use prost::Message;

    let control = SqlCompileControl::unbounded();
    let builtin = novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue();
    let mut catalog = EngineFunctionCatalogBuilder::new();
    catalog
        .register(novarocks_iceberg_functions::iceberg_theta_pure_definition().unwrap())
        .unwrap();
    let theta = catalog.seal_bound().unwrap();
    let mut combined = EngineFunctionCatalogBuilder::new();
    for definition in builtin
        .metadata()
        .definitions()
        .iter()
        .chain(theta.definitions())
    {
        combined.register(definition.clone()).unwrap();
    }
    let functions = Arc::new(
        combined
            .seal_checked_pure(
                builtin
                    .metadata()
                    .checked_pure_installations()
                    .chain(theta.checked_pure_installations()),
            )
            .unwrap(),
    );
    let column =
        StatisticsScanColumn::try_new(0, "id", FunctionValueType::new(DataType::Int64, true))
            .unwrap();
    let requirements = (1..=artifact_count)
        .map(|id| {
            StatisticsRequiredAggregation::try_new(
                column.clone(),
                novarocks_iceberg_functions::ICEBERG_THETA_AGGREGATE_NAME,
                StatisticsArtifactIdentity::try_new(vec![id], label).unwrap(),
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let sql_binding = SqlTableBindingAllocator::new_unique()
        .unwrap()
        .allocate()
        .unwrap();
    let scan = StatisticsConnectorScan {
        binding: sql_binding,
        catalog: "iceberg".into(),
        namespace: "test".into(),
        table: "statistics".into(),
        version_ordinal: 42,
        columns: vec![column],
    };
    let need = statistics_provider_read_need(&scan).unwrap();
    let instance = ConnectorInstanceId::parse("iceberg").unwrap();
    let provider = ConnectorProviderId::parse("iceberg").unwrap();
    let catalog_handle = CatalogHandle::new(instance.clone(), CatalogVersion::from_bytes([3; 32]));
    let encoded = |category| {
        ConnectorEncodedPayload::new(
            ConnectorEnvelopeHeader::new(provider.clone(), catalog_handle.clone(), category),
            vec![category as u8 + 1].into(),
        )
    };
    let provider_read = ProviderReadFact::negotiated(
        &need,
        ProviderReadStaticContract {
            sql_binding,
            request: ProviderReadRequestBinding::from_need(&need),
            read: ProviderReadReference {
                binding: ConnectorReadBinding::new(
                    ConnectorInstanceDescriptor {
                        provider_id: provider.clone(),
                        instance_id: instance,
                    },
                    catalog_handle.clone(),
                ),
                input_version: ExactInputVersion::try_new([9]).unwrap(),
                relation: ConnectorReadRelationPayload::new(
                    need.relation().relation_kind(),
                    encoded(ConnectorCodecCategory::ReadTable),
                    encoded(ConnectorCodecCategory::ReadView),
                ),
            },
            metadata_kind: None,
            selection_digest: [8; 32],
            schema: Box::from([ProviderReadColumnFact::new(
                0,
                ProviderColumnReference {
                    column_payload: encoded(ConnectorCodecCategory::ReadColumn),
                },
                need.columns()[0].engine_type().clone(),
            )]),
            predicates: Box::default(),
            limit: ProviderReadLimitFact::NotRequested,
            provided_properties: ProviderReadProperties::unconstrained(),
            coverage_evidence: Box::default(),
        },
    )
    .unwrap();
    let context = DmlFinalPlanContext::new(
        PlanVersionId::try_new([31; 16]).unwrap(),
        PipelineDopDomain {
            min: 1,
            max: 1,
            requires_power_of_two: true,
        },
        DmlFinalizedProviderReadSet::try_new([provider_read]).unwrap(),
    );
    let source = build_final_statistics_connector_plan(
        scan,
        &requirements,
        &theta,
        Arc::clone(&functions),
        &SessionOptimizerSettings::default(),
        context,
        DecimalOverflowPolicy::OutputNull,
        ConstantValidation::INPUT_DERIVED,
        &control,
    )
    .unwrap()
    .with_root_output(RootOutputContract::new(
        RootProfileId::V1,
        FrozenRootOutput::InternalFacts(InternalResultDomain::StatisticsArtifactV1),
    ))
    .unwrap();
    let target = source.plan().result_port().unwrap().fragment;
    let original = source_packages(&source).remove(&target).unwrap();
    let frozen = encode_fragment_package(&original, &control)
        .unwrap()
        .encode_to_vec();
    let decode = FragmentDecodeResourceModel::try_new(&control).unwrap();
    let package =
        decode_fragment_package(&frozen, &decode, &PackageDecodeLimits::FROZEN, &control).unwrap();
    let mut options = compile_options();
    options.constants = ConstantValidation::INPUT_DERIVED;
    let local = Arc::new(
        compile_fragment(
            validate_package(Arc::new(package)),
            &functions,
            options,
            &control,
        )
        .unwrap(),
    );
    let root = &local.graph().nodes()[local.graph().root().index()];
    let ProgramNodeKind::Unpivot {
        input,
        passthrough_columns,
        value_output_slot_id,
        literal_output_slot_ids,
        value_mappings,
        max_output_rows,
        max_output_bytes,
    } = root.kind()
    else {
        panic!("SQL-authored statistics must lower its original Unpivot arm");
    };
    let input = local.graph().nodes()[input.index()].output_layout();
    let mappings = value_mappings
        .iter()
        .map(|mapping| {
            let constants = mapping
                .constants
                .iter()
                .map(|literal| match literal {
                    novarocks_local_program::UnpivotConstant::Scalar { expr_id, nullable } => {
                        UnpivotConstant::Scalar {
                            expr_id: *expr_id,
                            nullable: *nullable,
                        }
                    }
                    novarocks_local_program::UnpivotConstant::Int32List(values) => {
                        UnpivotConstant::Int32List(values.clone())
                    }
                    novarocks_local_program::UnpivotConstant::Utf8Map(entries) => {
                        assert!(entries.is_empty(), "ANALYZE must use empty properties");
                        UnpivotConstant::Utf8Map(Vec::new())
                    }
                })
                .collect();
            UnpivotValueMapping {
                input_value_slot_id: mapping.input_value_slot_id,
                constants,
            }
        })
        .collect();

    // Isolate the materializer by supplying the original compiled final
    // aggregate port. The bound fields and constants come from the same
    // frozen package; the short body is this fixture's independent input.
    let schema = construction.create_compiled_chunk_schema(input).unwrap();
    let arrays: Vec<ArrayRef> = input
        .schema()
        .fields()
        .iter()
        .map(|field| {
            assert_eq!(field.data_type(), &DataType::Binary);
            Arc::new(BinaryArray::from_iter_values([
                b"actual decoded aggregate".as_slice()
            ])) as ArrayRef
        })
        .collect();
    let chunk = Chunk::try_new_with_chunk_schema(
        RecordBatch::try_new(schema.arrow_schema_ref(), arrays).unwrap(),
        schema,
    )
    .unwrap();
    let factory = StatisticsMaterializerFactory::try_new_compiled(
        Arc::clone(&local),
        *value_output_slot_id,
        literal_output_slot_ids.clone(),
        mappings,
        input.slots(),
        root.output_layout().clone(),
        passthrough_columns.len(),
        *max_output_rows,
        *max_output_bytes,
    )
    .unwrap();
    (factory, chunk)
}

#[test]
fn frozen_statistics_mappings_emit_all_artifacts_past_the_old_metadata_limit() {
    let state = RuntimeState::default();
    let label = "x".repeat(65_520);
    let tracker = crate::runtime::mem_tracker::MemTracker::new_root("statistics mappings");
    let construction = actual_factory(&tracker, &state.error_state());
    let (factory, input) = sql_authored_statistics_materializer(&label, 256, construction.as_ref());
    assert_eq!(
        factory.0.batch_target_bytes,
        novarocks_connector_types::MAX_CONNECTOR_STATISTICS_RESULT_BATCH_BYTES
    );
    let mut materializer = factory.create(0, 0);
    materializer.set_construction_factory(construction);
    materializer.prepare().unwrap();
    push(materializer.as_mut(), &state, input).unwrap();
    finish(materializer.as_mut(), &state).unwrap();

    let mut next_id = 1;
    let mut metadata_bytes = 0;
    let mut batches = 0;
    while next_id <= 256 {
        let permit = permit();
        loop {
            match covered(materializer.as_mut(), &state, &permit).unwrap() {
                RootStep::Pending(RootPending::Runnable) => {}
                RootStep::Complete(StepResult {
                    output: Some(chunk),
                    ..
                }) => {
                    batches += 1;
                    let columns = chunk.record_batch().columns();
                    let ids = columns[0].as_any().downcast_ref::<ListArray>().unwrap();
                    let labels = columns[1].as_any().downcast_ref::<StringArray>().unwrap();
                    let bodies = columns[2].as_any().downcast_ref::<BinaryArray>().unwrap();
                    let properties = columns[3].as_any().downcast_ref::<MapArray>().unwrap();
                    for row in 0..chunk.len() {
                        let id = ids.value(row);
                        let id = id.as_any().downcast_ref::<Int32Array>().unwrap();
                        assert_eq!(id.values().as_ref(), &[next_id]);
                        assert_eq!(labels.value(row), label);
                        assert_eq!(bodies.value(row), b"actual decoded aggregate");
                        assert_eq!(properties.value_length(row), 0);
                        metadata_bytes += 24 + 4 * id.len() + labels.value(row).len();
                        next_id += 1;
                    }
                    break;
                }
                _ => panic!("frozen statistics did not reach the materializer output"),
            }
        }
    }
    assert_eq!(next_id, 257);
    assert!(batches > 1);
    assert_eq!(metadata_bytes, (16 << 20) + 3072);
    let last = permit();
    assert!(matches!(
        covered(materializer.as_mut(), &state, &last).unwrap(),
        RootStep::Complete(StepResult {
            output: None,
            next: NextStep::Finished,
            ..
        })
    ));
}

#[test]
fn a_completed_copy_always_yields_before_arrow_finalization() {
    let state = RuntimeState::default();
    let mut source = operator(factory(vec![1], "test".into(), 1, 1).unwrap());
    let bytes = vec![0; 32752];
    let (chunk, _) = input(&[&bytes]);
    push(&mut source, &state, chunk).unwrap();
    let permit = permit();
    assert!(matches!(
        covered(&mut source, &state, &permit).unwrap(),
        RootStep::Pending(RootPending::Runnable)
    ));
    while source.workspace.as_ref().unwrap().row == 0 {
        assert!(matches!(
            covered(&mut source, &state, &permit).unwrap(),
            RootStep::Pending(RootPending::Runnable)
        ));
    }
    assert!(matches!(
        covered(&mut source, &state, &permit).unwrap(),
        RootStep::Complete(StepResult {
            output: Some(_),
            ..
        })
    ));
}
#[test]
fn one_large_artifact_per_batch_does_not_shrink_the_upstream_aggregate() {
    let state = RuntimeState::default();
    let mut source = operator(factory(vec![1], "theta".into(), 4096, 1).unwrap());
    let bytes = vec![0xff; 33 << 20];
    let (chunk, weak) = input(&[&bytes, &bytes]);
    push(&mut source, &state, chunk).unwrap();
    finish(&mut source, &state).unwrap();
    for index in 0..2 {
        let permit = permit();
        loop {
            match covered(&mut source, &state, &permit).unwrap() {
                RootStep::Pending(RootPending::Runnable) => {}
                RootStep::Complete(StepResult {
                    output: Some(chunk),
                    ..
                }) => {
                    assert_eq!(chunk.len(), 1);
                    assert_eq!(
                        chunk
                            .record_batch()
                            .column(2)
                            .as_any()
                            .downcast_ref::<BinaryArray>()
                            .unwrap()
                            .value(0),
                        bytes
                    );
                    assert!(
                        borrowed_root_chunk_storage(
                            &chunk,
                            RootArrayStorageLimits {
                                bytes: permit.original_backing_bytes(),
                                nodes: 8192,
                                depth: 64
                            }
                        )
                        .is_ok()
                    );
                    break;
                }
                RootStep::Complete(StepResult { output: None, .. }) => {
                    panic!("expected wide artifact")
                }
                RootStep::Pending(other) => panic!("unexpected continuation: {other:?}"),
            }
        }
        assert_eq!(weak.upgrade().is_some(), index == 0);
    }
    assert!(matches!(source.data_next(), NextStep::Finished));
}

#[test]
fn one_36_mib_input_is_grouped_by_its_actual_output_layout() {
    let state = RuntimeState::default();
    // Use the exact fixture also consumed directly by the Native Root session.
    let rows = [
        (11, "first", vec![0x35; 12 << 20]),
        (21, "second", vec![0xa7; 12 << 20]),
        (31, "third", vec![0x01; 12 << 20]),
    ];
    let slots = [SlotId::new(99), SlotId::new(100), SlotId::new(101)];
    let mappings = slots
        .into_iter()
        .zip(&rows)
        .map(|(slot, (id, blob, _))| (slot, vec![*id], (*blob).to_owned()))
        .collect();
    let mut source = operator(fixture_factory(mappings, &slots, 4096).unwrap());

    // Each statistics mapping consumes its corresponding final aggregate
    // column. This single input batch owns all three distinct bodies.
    let schema = Arc::new(
        ChunkSchema::try_new(
            slots
                .into_iter()
                .enumerate()
                .map(|(index, slot)| {
                    crate::exec::chunk::ChunkSlotSchema::new_with_field(
                        slot,
                        arrow::datatypes::Field::new(
                            format!("aggregate_{index}"),
                            DataType::Binary,
                            false,
                        ),
                        None,
                        None,
                    )
                })
                .collect(),
        )
        .unwrap(),
    );
    let arrays = rows
        .each_ref()
        .map(|(_, _, bytes)| Arc::new(BinaryArray::from_iter_values([bytes.as_slice()])));
    let weak = arrays.each_ref().map(Arc::downgrade);
    let columns = arrays.into_iter().map(|array| array as ArrayRef).collect();
    let chunk = Chunk::try_new_with_chunk_schema(
        RecordBatch::try_new(schema.arrow_schema_ref(), columns).unwrap(),
        schema,
    )
    .unwrap();
    push(&mut source, &state, chunk).unwrap();
    finish(&mut source, &state).unwrap();
    for (window, expected) in [&rows[..2], &rows[2..]].into_iter().enumerate() {
        let permit = permit();
        loop {
            match covered(&mut source, &state, &permit).unwrap() {
                RootStep::Pending(RootPending::Runnable) => {}
                RootStep::Complete(StepResult {
                    output: Some(chunk),
                    ..
                }) => {
                    assert_eq!(chunk.len(), expected.len());
                    let columns = chunk.record_batch().columns();
                    let ids = columns[0].as_any().downcast_ref::<ListArray>().unwrap();
                    let labels = columns[1].as_any().downcast_ref::<StringArray>().unwrap();
                    let bodies = columns[2].as_any().downcast_ref::<BinaryArray>().unwrap();
                    let properties = columns[3].as_any().downcast_ref::<MapArray>().unwrap();
                    for (row, (id, label, bytes)) in expected.iter().enumerate() {
                        let fields = ids.value(row);
                        let fields = fields.as_any().downcast_ref::<Int32Array>().unwrap();
                        assert_eq!(fields.values().as_ref(), &[*id]);
                        assert_eq!(labels.value(row), *label);
                        assert_eq!(bodies.value(row), bytes.as_slice());
                        assert_eq!(properties.value_length(row), 0);
                    }
                    assert!(
                        borrowed_root_chunk_storage(
                            &chunk,
                            RootArrayStorageLimits {
                                bytes: MAX_CONNECTOR_STATISTICS_RESULT_BATCH_BYTES,
                                nodes: 8192,
                                depth: 64
                            }
                        )
                        .is_ok()
                    );
                    break;
                }
                RootStep::Complete(StepResult { output: None, .. }) => {
                    panic!("expected bounded artifacts")
                }
                RootStep::Pending(other) => panic!("unexpected continuation: {other:?}"),
            }
        }
        assert!(
            weak.iter()
                .all(|backing| backing.upgrade().is_some() == (window == 0))
        );
    }
    assert!(matches!(source.data_next(), NextStep::Finished));
}

#[test]
fn per_node_row_limit_preserves_mapping_major_order_across_original_grants() {
    let state = RuntimeState::default();
    let mut source = operator(factory(vec![1], "theta".into(), 1, 2).unwrap());
    let (chunk, _) = input(&[b"a", b"b", b"c"]);
    push(&mut source, &state, chunk).unwrap();
    finish(&mut source, &state).unwrap();
    let mut bodies = Vec::new();
    for _ in 0..6 {
        let permit = permit();
        assert!(matches!(
            covered(&mut source, &state, &permit).unwrap(),
            RootStep::Pending(RootPending::Runnable)
        ));
        loop {
            match covered(&mut source, &state, &permit).unwrap() {
                RootStep::Pending(RootPending::Runnable) => {}
                RootStep::Complete(StepResult {
                    output: Some(chunk),
                    ..
                }) => {
                    assert_eq!(chunk.len(), 1);
                    bodies.push(
                        chunk
                            .record_batch()
                            .column(2)
                            .as_any()
                            .downcast_ref::<BinaryArray>()
                            .unwrap()
                            .value(0)
                            .to_vec(),
                    );
                    break;
                }
                RootStep::Complete(StepResult { output: None, .. }) => {
                    panic!("pending record disappeared")
                }
                RootStep::Pending(other) => panic!("unexpected continuation: {other:?}"),
            }
        }
    }
    assert_eq!(bodies, [b"a", b"b", b"c", b"a", b"b", b"c"]);
    assert!(matches!(source.data_next(), NextStep::Finished));
}
#[test]
fn invalid_static_ids_and_unfunded_backing_fail_before_workspace() {
    for ids in [vec![-1], vec![1, 1], Vec::new()] {
        use novarocks_failure_types::FailureProjection;
        let error = match factory(ids, "theta".into(), 1, 1) {
            Ok(_) => panic!("invalid static IDs must fail"),
            Err(error) => error,
        };
        assert_eq!(
            error.failure_fact().class(),
            novarocks_failure_types::FailureClass::Invariant
        );
        assert_eq!(error.failure_fact().reason().code(), 536);
    }
    let state = RuntimeState::default();
    let mut source = operator(factory(vec![1], "theta".into(), 1, 1).unwrap());
    let grant = permit();
    let original_bytes = grant.original_backing_bytes();
    source.fixed_capacity = original_bytes;
    let (chunk, weak) = input(&[b"body"]);
    push(&mut source, &state, chunk).unwrap();
    let failure = covered(&mut source, &state, &grant).err().unwrap();
    use novarocks_failure_types::{FailureClass, FailureProjection, ResourceDimension};
    assert!(failure.to_string().contains("statistics artifact backing"));
    assert_eq!(failure.failure_fact().class(), FailureClass::Resource);
    let facts = failure.failure_fact().resource().unwrap();
    assert_eq!(facts.dimension, ResourceDimension::Bytes);
    assert!(facts.requested.unwrap() > original_bytes as u64);
    assert_eq!(facts.limit, Some(original_bytes as u64));
    assert_eq!(facts.live, None);
    assert_eq!(facts.committed, None);
    assert!(source.workspace.is_none());
    source.cancel();
    assert!(weak.upgrade().is_none());
}
#[test]
fn cancellation_and_generation_conflict_leave_cleanup_under_the_original_grant() {
    let state = RuntimeState::default();
    let mut source = operator(factory(vec![1], "theta".into(), 1, 1).unwrap());
    let (chunk, weak) = input(&[b"body"]);
    push(&mut source, &state, chunk).unwrap();
    let permit = permit();
    covered(&mut source, &state, &permit).unwrap();
    // An issuer change is validated by the final edge/session; source
    // additionally rejects a changed continuation generation.
    source.workspace.as_mut().unwrap().generation += 1;
    assert!(covered(&mut source, &state, &permit).is_err());
    assert!(source.workspace.is_some());
    source.release_root_workspace();
    assert!(source.workspace.is_none());
    assert!(weak.upgrade().is_some());
    source.cancel();
    assert!(weak.upgrade().is_none());
    assert!(matches!(source.initial_step(), NextStep::Finished));
}
