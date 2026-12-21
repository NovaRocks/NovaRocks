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

use crate::exec::pipeline::{shape::StepOperator, test_driver::TestDriver};
#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use arrow::array::{BinaryArray, ListArray, StringArray};
use arrow::datatypes::DataType;
use novarocks_connector_api::connector::write_stack::{
    ROOT_WRITE_RESULT_BLOB_TYPE_INDEX, ROOT_WRITE_RESULT_BODY_INDEX,
    ROOT_WRITE_RESULT_INPUT_FIELDS_INDEX, ROOT_WRITE_RESULT_PROPERTIES_INDEX,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};

use super::*;
use crate::exec::operators::table_writer::tests::target;
use crate::runtime::ExecutionRuntime;
use crate::runtime::execution_runtime::ExecutionRuntimeConfig;

fn compiled_root_owner_fixture() -> (
    TableFinishOperatorFactory,
    Arc<novarocks_local_program::LocalProgram>,
    RuntimeState,
) {
    let (program, binding, state) =
        crate::exec::pipeline::builder::compiled_statistics_finish_fixture();
    let factory = crate::exec::operators::compiled_writer::compiled_table_finish_factory(
        &program,
        program.graph().root(),
        0,
        &binding,
        &state.error_state(),
    )
    .expect("actual compiled TableFinish factory");
    assert!(factory.root_schema.is_compiled());
    assert!(
        factory.root_schema.prepared().is_none(),
        "factory retains only the frozen Root template"
    );
    (factory, program, state)
}

fn install_compiled_root_creator(
    operator: &mut TableFinishStep,
    state: &RuntimeState,
) -> Arc<LayoutProbe> {
    let tracker = LayoutProbe::new("compiled-outer-root-creator");

    assert!(operator.creates_typed_storage());
    let factory = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            Arc::clone(&tracker), state.error_state(),
        ).unwrap();
    operator.set_construction_factory(factory);
    tracker
}

#[test]
fn compiled_outer_root_prepare_retains_creator_until_last_schema_slot() {
    let (factory, program, state) = compiled_root_owner_fixture();
    let mut operator = factory.create_operator(1, 0);
    assert!(
        operator
            .kernel_for_test_mut()
            .root_schema
            .prepared()
            .is_none()
    );
    let tracker = install_compiled_root_creator(&mut operator, &state);
    let installed = tracker.current();
    operator
        .prepare()
        .expect("Root schema created by actual preparation owner");
    assert!(
        tracker.current() > installed,
        "real Root schema construction is observed"
    );
    let root = Arc::clone(
        operator
            .kernel_for_test_mut()
            .prepared_root_schema()
            .unwrap()
            .chunk_schema(),
    );
    assert!(root.is_typed());
    let slot = root.slots()[0].clone();
    let declared = program.graph().nodes()[program.graph().root().index()].output_layout();
    assert_eq!(root.slot_ids(), declared.slots());
    assert_eq!(slot.typed_binding(), declared.value_binding_at(0).unwrap());
    drop(operator);
    drop(factory);
    drop(program);
    drop(state);
    assert!(
        tracker.current() > 0,
        "Root schema holds only its finite creating responsibility"
    );
    drop(root);
    assert!(
        tracker.current() > 0,
        "independent Root slot retains the actual schema creator"
    );
    drop(slot);
    assert_eq!(tracker.current(), 0, "last Root schema holder exits");
}

#[test]
fn compiled_outer_root_prepare_preserves_first_tracker_refusal_without_publishing() {
    use crate::exec::pipeline::operator::ConstructionFailure;
    use crate::runtime::task::ExecutionFailureCause;
    let (factory, program, state) = compiled_root_owner_fixture();
    let mut operator = factory.create_operator(1, 0);
    let tracker = install_compiled_root_creator(&mut operator, &state);
    let installed = tracker.current();
    assert!(installed > 0);
    tracker.reject_above(installed);
    let failure = operator
        .prepare()
        .expect_err("first actual Root allocation is refused");
    assert!(
        matches!(
            failure.cause(),
            ExecutionFailureCause::Construction(ConstructionFailure::Memory(_))
        ),
        "original caller memory cause: {failure:?}"
    );
    assert!(
        operator
            .kernel_for_test_mut()
            .root_schema
            .prepared()
            .is_none(),
        "no partially prepared Root is published"
    );
    assert_eq!(operator.kernel_for_test_mut().phase, FinishPhase::Failed);
    assert_eq!(
        tracker.current(),
        installed,
        "refused scope rolls back its partial construction"
    );
    drop(operator);
    drop(factory);
    drop(program);
    drop(state);
    assert_eq!(
        tracker.current(),
        0,
        "refusal retains no uncreated Root schema"
    );
}

#[test]
fn root_artifact_rebinds_reused_nested_arrays_to_root_layout_fields() {
    use arrow::array::{Int32Array, MapArray, StructArray};
    use arrow::buffer::OffsetBuffer;
    use novarocks_connector_api::connector::write_stack::root_write_result_schema;
    let root = RootWriteResultRelationSchema::fixed();
    let root_schema = Arc::clone(root.chunk_schema());
    // An upstream layout with equal types but independently owned fields.
    let upstream = root_write_result_schema();
    let DataType::List(item) = upstream.field(4).data_type() else {
        unreachable!()
    };
    let DataType::Map(entries, false) = upstream.field(7).data_type() else {
        unreachable!()
    };
    let DataType::Struct(entry_fields) = entries.data_type() else {
        unreachable!()
    };
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int8Array::from(vec![RootRowKind::ArtifactDraft.to_wire()])),
        Arc::new(Int32Array::from(vec![0])),
        new_null_array(&DataType::Int64, 1),
        new_null_array(&DataType::Binary, 1),
        Arc::new(ListArray::new(
            Arc::clone(item),
            OffsetBuffer::from_lengths([1]),
            Arc::new(Int32Array::from(vec![5])),
            None,
        )),
        Arc::new(StringArray::from(vec!["theta"])),
        Arc::new(BinaryArray::from(vec![b"body".as_slice()])),
        Arc::new(MapArray::new(
            Arc::clone(entries),
            OffsetBuffer::from_lengths([1]),
            StructArray::new(
                entry_fields.clone(),
                vec![
                    Arc::new(StringArray::from(vec!["k"])) as ArrayRef,
                    Arc::new(StringArray::from(vec!["v"])) as ArrayRef,
                ],
                None,
            ),
            None,
            false,
        )),
        new_null_array(&DataType::Int64, 1),
        new_null_array(&DataType::Int64, 1),
        new_null_array(&DataType::Int64, 1),
        new_null_array(&DataType::FixedSizeBinary(16), 1),
    ];
    let upstream_schema =
        ChunkSchema::try_ref_from_schema_and_slot_ids(&upstream, root_schema.slot_ids()).unwrap();
    let batch = RecordBatch::try_new(upstream_schema.arrow_schema_ref(), columns).unwrap();
    let chunk = Chunk::try_new_with_chunk_schema(batch, upstream_schema).unwrap();
    let output = root_artifact_chunk(chunk, &root_schema)
        .unwrap()
        .expect("one artifact row");
    let root_arrow = root_schema.arrow_schema_ref();
    let (DataType::List(expected_item), DataType::List(actual_item)) = (
        root_arrow.field(4).data_type(),
        output.record_batch().column(4).data_type(),
    ) else {
        panic!("input_fields is a List");
    };
    assert!(Arc::ptr_eq(expected_item, actual_item));
    assert!(!Arc::ptr_eq(item, actual_item));
    let (DataType::Map(expected_entries, _), DataType::Map(actual_entries, _)) = (
        root_arrow.field(7).data_type(),
        output.record_batch().column(7).data_type(),
    ) else {
        panic!("properties is a Map");
    };
    assert!(Arc::ptr_eq(expected_entries, actual_entries));
    let rebound = output
        .record_batch()
        .column(7)
        .as_any()
        .downcast_ref::<MapArray>()
        .unwrap();
    let (DataType::Struct(expected_children), DataType::Struct(actual_children)) =
        (expected_entries.data_type(), rebound.entries().data_type())
    else {
        panic!("entries are a Struct");
    };
    assert!(Arc::ptr_eq(&expected_children[0], &actual_children[0]));
    assert!(Arc::ptr_eq(&expected_children[1], &actual_children[1]));
}

/// A row shape the tests can express, including shapes a correct
/// `TableWriter` would never produce.
type RawRow = (i8, Option<i32>, Option<i64>, Option<Vec<u8>>);

#[derive(Default)]
struct AcceptEveryCarrier {
    calls: AtomicUsize,
}

impl ConnectorCommitFragmentCarrierValidator for AcceptEveryCarrier {
    fn validate(&self, _target: WriteTargetOrdinal, _encoded: &[u8]) -> Result<(), ConnectorError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

struct RejectEveryCarrier;

impl ConnectorCommitFragmentCarrierValidator for RejectEveryCarrier {
    fn validate(&self, _target: WriteTargetOrdinal, _encoded: &[u8]) -> Result<(), ConnectorError> {
        Err(ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "not a canonical carrier of the expected connector",
        ))
    }
}

#[cfg(novarocks_dev_controls)]
struct RejectAggregateBoundary(TableWriteAggregateBoundary);

#[cfg(novarocks_dev_controls)]
impl TableWriteAggregateFaultHook for RejectAggregateBoundary {
    fn check(&self, boundary: TableWriteAggregateBoundary) -> Result<(), ConnectorError> {
        if boundary == self.0 {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Internal,
                format!("rejected {boundary:?}"),
            ));
        }
        Ok(())
    }
}

fn with_step<T>(state: &RuntimeState, action: impl FnOnce(&mut DriverStep<'_>) -> T) -> T {
    let error = state.error_state();
    let mut work = crate::exec::pipeline::driver_step::DriverTurn::new(std::num::NonZeroU64::MIN);
    action(&mut DriverStep::new(
        &error,
        &mut work,
        &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
    ))
}
pub(crate) fn complete_input(
    step: &mut dyn Operator,
    state: &RuntimeState,
    chunk: Chunk,
) -> ExecutionResult<()> {
    TestDriver::new(step, state).input_without_output(chunk)
}
fn finish_failure(
    operator: &mut dyn crate::exec::pipeline::shape::StepOperator,
    state: &RuntimeState,
) -> ExecutionFailure {
    with_step(state, |ctx| {
        if let Err(error) = operator.finish(ctx) {
            return error;
        }
        for _ in 0..32 {
            if let Some(error) = state.error() {
                return error;
            }
            match operator.drive(ctx) {
                Err(error) => return error,
                Ok(result) => assert!(
                    !matches!(result.next, NextStep::Finished),
                    "injected finalization cannot succeed"
                ),
            }
        }
        panic!("fixture finalization failure must be reported");
    })
}
fn await_final_wait(
    operator: &mut dyn crate::exec::pipeline::shape::StepOperator,
    state: &RuntimeState,
) -> WaitFact {
    for _ in 0..16 {
        let result = with_step(state, |ctx| operator.drive(ctx)).unwrap();
        if let NextStep::Wait(wait) = result.next {
            return wait;
        }
    }
    panic!("final aggregate must report the exact work wait");
}
struct ScriptedFinalAggregate {
    outputs: VecDeque<Chunk>,
    accepting: Arc<AtomicBool>,
    ready: Arc<AtomicBool>,
    observable: Arc<crate::exec::pipeline::schedule::observer::Observable>,
    finishing: bool,
    pushed_rows: usize,
}

impl ScriptedFinalAggregate {
    fn new(outputs: Vec<Chunk>, accepting: bool, ready: bool) -> Self {
        Self {
            outputs: outputs.into(),
            accepting: Arc::new(AtomicBool::new(accepting)),
            ready: Arc::new(AtomicBool::new(ready)),
            observable: Arc::new(Observable::try_bounded(1).unwrap()),
            finishing: false,
            pushed_rows: 0,
        }
    }
}

impl OperatorLifecycle for ScriptedFinalAggregate {
    fn name(&self) -> &str {
        "SCRIPTED_FINAL_AGGREGATE"
    }
}

impl InputEncodingPolicy for ScriptedFinalAggregate {}
impl TransformKernel for ScriptedFinalAggregate {
    fn control_observable(&self) -> Option<Arc<Observable>> {
        Some(self.observable.clone())
    }
    fn admission(
        &self,
        _: &mut DriverStep<'_>,
        _: &RawInput,
    ) -> ExecutionResult<Option<AdmissionNext>> {
        let generation = self.observable.generation();
        Ok((!self.accepting.load(Ordering::Acquire)).then(|| {
            AdmissionNext::Wait(WaitFact {
                reason: WaitReason::Output,
                observable: self.observable.clone(),
                observed_generation: generation,
                deadline: None,
            })
        }))
    }
    fn apply(
        &mut self,
        _: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<StepResult> {
        self.pushed_rows += input.chunk().len();
        Ok(StepResult::new(None, NextStep::NeedInput, 0))
    }
    fn drive(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        let generation = self.observable.generation();
        if !self.ready.load(Ordering::Acquire) {
            return Ok(StepResult::new(
                None,
                NextStep::Wait(WaitFact {
                    reason: WaitReason::Finish,
                    observable: self.observable.clone(),
                    observed_generation: generation,
                    deadline: None,
                }),
                0,
            ));
        }
        let output = self.outputs.pop_front();
        Ok(StepResult::new(
            output,
            if self.outputs.is_empty() {
                NextStep::Finished
            } else {
                NextStep::Runnable
            },
            0,
        ))
    }
    fn finish(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.finishing = true;
        self.drive(ctx)
    }
}

struct ErrorOnlyFinalAggregate;

impl OperatorLifecycle for ErrorOnlyFinalAggregate {
    fn name(&self) -> &str {
        "ERROR_ONLY_FINAL_AGGREGATE"
    }
}

impl InputEncodingPolicy for ErrorOnlyFinalAggregate {}
impl TransformKernel for ErrorOnlyFinalAggregate {
    fn apply(&mut self, _: &mut DriverStep<'_>, _: PreparedInput) -> ExecutionResult<StepResult> {
        Ok(StepResult::new(None, NextStep::NeedInput, 0))
    }
    fn finish(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        let failure: ExecutionFailure = novarocks_functions::KernelFailure::Internal(
            novarocks_functions::KernelDiagnostic::new(
                "scripted final aggregate failed asynchronously",
            ),
        )
        .into();
        ctx.report_failure(failure);
        Ok(StepResult::new(None, NextStep::Finished, 0))
    }
}

struct FinalizeErrorAggregate;

impl OperatorLifecycle for FinalizeErrorAggregate {
    fn name(&self) -> &str {
        "FINALIZE_ERROR_AGGREGATE"
    }
}

impl InputEncodingPolicy for FinalizeErrorAggregate {}
impl TransformKernel for FinalizeErrorAggregate {
    fn apply(&mut self, _: &mut DriverStep<'_>, _: PreparedInput) -> ExecutionResult<StepResult> {
        Ok(StepResult::new(None, NextStep::NeedInput, 0))
    }
    fn finish(&mut self, _ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        let failure: ExecutionFailure = novarocks_functions::KernelFailure::Internal(
            novarocks_functions::KernelDiagnostic::new(
                "scripted final aggregate synchronous finalize failure",
            ),
        )
        .into();
        Err(failure)
    }
}

/// Protocol-only tests use SPI-owned relation declarations. These facts
/// carry no aggregate implementation and do not calculate an expected value.
fn protocol_layout(
    schema: &Schema,
    slots: &[novarocks_local_program::SlotId],
) -> novarocks_local_program::StaticLayout {
    use novarocks_scalar_types::{FunctionValueType, ValueTypeStorageLifetime};
    let bindings = schema
        .fields()
        .iter()
        .map(|field| {
            let value = FunctionValueType::new(field.data_type().clone(), field.is_nullable());
            (value.typed_binding().clone(), None)
        })
        .collect();
    novarocks_local_program::StaticLayout::try_new_typed_for_compile(
        Arc::new(schema.clone()),
        Arc::from(slots),
        bindings,
        ValueTypeStorageLifetime::pure(),
        |_| Ok(()),
        &compiled_fixture::FixtureControl,
    )
    .expect("complete SPI relation metadata")
}

fn protocol_factory(
    targets: Vec<WriteTargetOrdinal>,
    validator: Arc<dyn ConnectorCommitFragmentCarrierValidator>,
) -> ExecutionResult<TableFinishOperatorFactory> {
    let writer = WriterMultiplexRelationSchema::empty();
    let root = RootWriteResultRelationSchema::fixed();
    let writer_layout = protocol_layout(
        writer.chunk_schema().arrow_schema_ref().as_ref(),
        writer.chunk_schema().slot_ids(),
    );
    let root_layout = protocol_layout(
        root.chunk_schema().arrow_schema_ref().as_ref(),
        root.chunk_schema().slot_ids(),
    );
    TableFinishOperatorFactory::new_compiled(
        3,
        targets,
        WriterMultiplexRelationTemplate::try_new(&writer_layout)?,
        RootWriteResultRelationTemplate::try_new(&root_layout)?,
        None,
        &TableFinishRuntimeBinding::new(validator),
    )
}

fn factory(targets: usize) -> TableFinishOperatorFactory {
    protocol_factory(
        (0..targets)
            .map(|value| target(u32::try_from(value).unwrap()))
            .collect(),
        Arc::new(AcceptEveryCarrier::default()),
    )
    .expect("actual compiled finish constructor")
}

fn install_protocol_creator(operator: &mut dyn Operator) {
    let tracker = LayoutProbe::new("finish protocol schema creator");
    let failures = Arc::new(RuntimeErrorState::default());
    let construction = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            tracker, failures,
        ).expect("actual protocol construction host");
    operator.set_construction_factory(construction);
}

fn metadata_function_set() -> Arc<crate::runtime::function_set::SealedExecutionFunctionSet> {
    let mut builder = crate::runtime::function_set::ExecutionFunctionSetBuilder::new();
    novarocks_functions::FunctionBundleContributor::contribute(
        &crate::test_catalogue::AggregateFunctions,
        builder.catalog_builder_mut(),
    )
    .unwrap();
    Arc::new(
        builder
            .seal()
            .expect("P14 metadata-only execution catalogue"),
    )
}

fn writer_rows(rows: Vec<RawRow>) -> Chunk {
    let mut kinds = Vec::with_capacity(rows.len());
    let mut ordinals = Vec::with_capacity(rows.len());
    let mut row_counts = Vec::with_capacity(rows.len());
    let mut payloads = BinaryBuilder::new();
    for (kind, ordinal, row_count, payload) in rows {
        kinds.push(kind);
        ordinals.push(ordinal);
        row_counts.push(row_count);
        match payload {
            Some(bytes) => payloads.append_value(&bytes),
            None => payloads.append_null(),
        }
    }
    // Arrow permits constructing a null bitmap against a non-null field;
    // the operator must still validate the row rather than trusting schema
    // metadata as proof about an untrusted Exchange batch.
    let relation = WriterMultiplexRelationSchema::empty();
    let layout = protocol_layout(
        relation.chunk_schema().arrow_schema_ref().as_ref(),
        relation.chunk_schema().slot_ids(),
    );
    let creator = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            LayoutProbe::new("finish protocol input declaration"),
            Arc::new(RuntimeErrorState::default()),
        ).unwrap();
    let chunk_schema = creator.create_compiled_chunk_schema(&layout).unwrap();
    let schema = chunk_schema.arrow_schema_ref();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int8Array::from(kinds)),
        Arc::new(Int32Array::from(ordinals)),
        Arc::new(Int64Array::from(row_counts)),
        Arc::new(payloads.finish()) as ArrayRef,
    ];
    let batch = RecordBatch::try_new(schema, columns).expect("writer relation batch");
    Chunk::try_new_with_chunk_schema(batch, chunk_schema).expect("writer relation chunk")
}

type CompositeRow = (i8, i32, Option<i64>, Option<Vec<u8>>, Vec<Option<Vec<u8>>>);

fn composite_rows(schema: &WriterMultiplexRelationSchema, rows: Vec<CompositeRow>) -> Chunk {
    let mut kinds = Vec::with_capacity(rows.len());
    let mut ordinals = Vec::with_capacity(rows.len());
    let mut row_counts = Vec::with_capacity(rows.len());
    let mut fragments = BinaryBuilder::new();
    let channels = schema.contract().auxiliary_channels().len();
    let mut auxiliary = (0..channels)
        .map(|_| BinaryBuilder::new())
        .collect::<Vec<_>>();
    for (kind, target, row_count, fragment, values) in rows {
        assert_eq!(values.len(), channels);
        kinds.push(kind);
        ordinals.push(target);
        row_counts.push(row_count);
        match fragment {
            Some(bytes) => fragments.append_value(bytes),
            None => fragments.append_null(),
        }
        for (builder, value) in auxiliary.iter_mut().zip(values) {
            match value {
                Some(bytes) => builder.append_value(bytes),
                None => builder.append_null(),
            }
        }
    }
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(Int8Array::from(kinds)),
        Arc::new(Int32Array::from(ordinals)),
        Arc::new(Int64Array::from(row_counts)),
        Arc::new(fragments.finish()),
    ];
    columns.extend(
        auxiliary
            .into_iter()
            .map(|mut builder| Arc::new(builder.finish()) as ArrayRef),
    );
    let batch = RecordBatch::try_new(schema.chunk_schema().arrow_schema_ref(), columns)
        .expect("composite writer batch");
    Chunk::try_new_with_chunk_schema(batch, Arc::clone(schema.chunk_schema()))
        .expect("composite writer chunk")
}

fn composite_runtime_state(
    function_set: Arc<crate::runtime::function_set::SealedExecutionFunctionSet>,
    _tracker: Option<Arc<LayoutProbe>>,
) -> RuntimeState {
    let runtime = Arc::new(
        ExecutionRuntime::new(
            ExecutionRuntimeConfig {
                driver_threads: 1,
                driver_time_slice: crate::runtime::execution_runtime::DEFAULT_DRIVER_TIME_SLICE,
                exchange_send_buffer_bytes: 1024,
                partitioning_buffer_bytes:
                    crate::runtime::execution_runtime::DEFAULT_PARTITIONING_BUFFER_BYTES,
                operator_buffer_chunks: 1,
                local_exchange_buffer_mem_limit_per_driver: 1024,
                local_exchange_max_buffered_rows: 1024,
                runtime_filter_scan_wait_time_ms_override: None,
                runtime_filter_wait_timeout_ms_override: None,
                sink_io_worker_threads: 1,
                sink_io_max_blocking_threads: 1,
            },
            function_set,
            crate::runtime::execution_runtime::test_memory_manager(),
        )
        .expect("composite test runtime"),
    );
    RuntimeState::for_local_execution(None, None, None, None, None, Some(runtime))
}

fn install_composite_construction(
    operator: &mut dyn Operator,
    state: &RuntimeState,
    tracker: Arc<LayoutProbe>,
) {
    operator.set_construction_factory(
            crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
                crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
                tracker, state.error_state(),
            ).unwrap(),
        );
}

/// The checked program owns every final slot and complete result type
/// used by scripted child-output probes. Two-target cases compose real
/// single-writer programs for a direct factory component test; they do not
/// assert that the physical compiler admits a multi-writer union.
struct CompositeFactory {
    inner: TableFinishOperatorFactory,
    program: Arc<novarocks_local_program::LocalProgram>,
    node: novarocks_local_program::ProgramNodeId,
}
impl std::ops::Deref for CompositeFactory {
    type Target = TableFinishOperatorFactory;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}
impl std::ops::DerefMut for CompositeFactory {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

fn composite_fixture(
    target_count: usize,
    channel_count: usize,
    max_output_rows: usize,
) -> (
    CompositeFactory,
    RuntimeState,
    WriterMultiplexRelationSchema,
) {
    let program = compiled_fixture::compile(target_count, channel_count, max_output_rows);
    let (node, _) = program
        .graph()
        .nodes()
        .iter()
        .enumerate()
        .find(|(_, item)| {
            matches!(
                item.kind(),
                novarocks_local_program::ProgramNodeKind::TableFinish { .. }
            )
        })
        .expect("actual compiled finish");
    let node = novarocks_local_program::ProgramNodeId::new(node);
    let state = composite_runtime_state(metadata_function_set(), None);
    let binding = TableFinishRuntimeBinding::new(Arc::new(AcceptEveryCarrier::default()));
    let factory = crate::exec::operators::compiled_writer::compiled_table_finish_factory(
        &program,
        node,
        3,
        &binding,
        &state.error_state(),
    )
    .expect("actual compiled finish owner");
    let novarocks_local_program::ProgramNodeKind::TableFinish {
        writer_multiplex_layout,
        ..
    } = program.graph().nodes()[node.index()].kind()
    else {
        unreachable!()
    };
    // Input arrays are fixed test data. Their schema/slots come from the
    // program's actual typed transport, not from guessed carrier types.
    let schema_creator = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            LayoutProbe::new("composite input schema creator"), state.error_state(),
        ).unwrap();
    let template = WriterMultiplexRelationTemplate::try_new(writer_multiplex_layout).unwrap();
    let writer_schema = template.prepare(schema_creator.as_ref()).unwrap();
    (
        CompositeFactory {
            inner: factory,
            program,
            node,
        },
        state,
        writer_schema,
    )
}

fn scripted_final_chunk(
    fixture: &CompositeFactory,
    rows: Vec<(i32, Vec<Option<Vec<u8>>>)>,
) -> Chunk {
    use crate::exec::chunk::ChunkSlotSchema;
    use novarocks_local_program::{ProgramCallSite, ProgramNodeKind, ProgramStateTemplate};
    use novarocks_scalar_types::ValueTypeStorageLifetime;
    let ProgramNodeKind::TableFinish {
        writer_multiplex_layout,
        final_aggregates,
        ..
    } = fixture.program.graph().nodes()[fixture.node.index()].kind()
    else {
        unreachable!()
    };
    let unpivot = final_aggregates.unpivot.as_ref().unwrap();
    let grouping = writer_multiplex_layout
        .value_binding(unpivot.grouping_input_slot_id)
        .unwrap();
    let mut slots = vec![
        ChunkSlotSchema::try_new_typed(
            unpivot.grouping_output_slot_id,
            Arc::new(Field::new("write_target_ordinal", DataType::Int32, false)),
            grouping.clone(),
            None,
            ValueTypeStorageLifetime::pure(),
        )
        .unwrap(),
    ];
    let mut values = (0..final_aggregates.calls.len())
        .map(|_| BinaryBuilder::new())
        .collect::<Vec<_>>();
    let mut groups = Vec::with_capacity(rows.len());
    for (group, row_values) in rows {
        assert_eq!(row_values.len(), values.len());
        groups.push(group);
        for (builder, value) in values.iter_mut().zip(row_values) {
            match value {
                Some(value) => builder.append_value(value),
                None => builder.append_null(),
            }
        }
    }
    let mut columns = vec![Arc::new(Int32Array::from(groups)) as ArrayRef];
    for (index, (call, mut builder)) in final_aggregates.calls.iter().zip(values).enumerate() {
        let Some(ProgramStateTemplate::Aggregate { kernel, .. }) =
            fixture
                .program
                .state_template(ProgramCallSite::WriterFinal {
                    node: fixture.node,
                    call: index as u32,
                })
        else {
            panic!("actual prepared final handle")
        };
        let declared = kernel.contract().final_type();
        assert_eq!(declared.data_type(), &DataType::Binary);
        assert!(declared.nullable());
        slots.push(
            ChunkSlotSchema::try_new_typed(
                call.final_output_slot_id,
                Arc::new(
                    declared
                        .try_to_field(format!("final_aggregate_{index}"))
                        .unwrap(),
                ),
                declared.typed_binding().clone(),
                None,
                ValueTypeStorageLifetime::pure(),
            )
            .unwrap(),
        );
        columns.push(Arc::new(builder.finish()));
    }
    let schema =
        Arc::new(ChunkSchema::try_new_typed(slots, ValueTypeStorageLifetime::pure()).unwrap());
    let batch = RecordBatch::try_new(schema.arrow_schema_ref(), columns).unwrap();
    Chunk::try_new_with_chunk_schema(batch, schema).expect("scripted typed final output")
}

/// A readiness-only injection at the exact existing ChildStep boundary.
/// It does not evaluate Unpivot or manufacture an artifact. Value and
/// constant evaluation remain covered by the actual compiled owner tests.
struct GroupedReadinessProbe {
    child: ChildStep,
    observable: Arc<Observable>,
}
impl GroupedReadinessProbe {
    fn new(operator: Box<dyn Operator>, failures: Arc<RuntimeErrorState>) -> Self {
        let observable = Arc::new(Observable::new());
        let mut child = ChildStep::new(operator, observable.clone());
        child.bind_failure_port(failures).unwrap();
        child.prepare().unwrap();
        Self { child, observable }
    }
}
impl OperatorLifecycle for GroupedReadinessProbe {
    fn name(&self) -> &str {
        "GROUPED_READINESS_PROBE"
    }
}
impl SourceKernel for GroupedReadinessProbe {
    fn control_observable(&self) -> Option<Arc<Observable>> {
        Some(self.observable.clone())
    }
    fn poll_output(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        let output = self.child.advance(ctx)?;
        Ok(StepResult::new(output, self.child.work_next(), 0))
    }
}
impl GroupedUnpivotKernel for GroupedReadinessProbe {
    fn visit_targets(&self, _: &mut dyn FnMut(u32) -> ExecutionResult<()>) -> ExecutionResult<()> {
        Ok(())
    }
}

fn row_count_row(ordinal: i32, rows: i64) -> RawRow {
    (
        WriterRowKind::RowCount.to_wire(),
        Some(ordinal),
        Some(rows),
        None,
    )
}

fn fragment_row(ordinal: i32, bytes: Vec<u8>) -> RawRow {
    (
        WriterRowKind::CommitFragment.to_wire(),
        Some(ordinal),
        None,
        Some(bytes),
    )
}

fn finish_columns(chunk: &Chunk) -> (Int8Array, Int32Array, Int64Array, BinaryArray) {
    let kinds = chunk.columns()[0]
        .as_any()
        .downcast_ref::<Int8Array>()
        .expect("kind")
        .clone();
    let ordinals = chunk.columns()[1]
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("ordinal")
        .clone();
    let row_counts = chunk.columns()[2]
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("row count")
        .clone();
    let fragments = chunk.columns()[3]
        .as_any()
        .downcast_ref::<BinaryArray>()
        .expect("fragment")
        .clone();
    (kinds, ordinals, row_counts, fragments)
}

fn run(operator: &mut Box<dyn Operator>, chunks: Vec<Chunk>) -> ExecutionResult<Vec<Chunk>> {
    let state = RuntimeState::default();
    let mut calls = TestDriver::new(operator.as_mut(), &state);
    for chunk in chunks {
        calls.input_without_output(chunk)?;
    }
    let idle = calls.drive()?;
    assert!(
        idle.output.is_none(),
        "table finish must emit nothing before EOS"
    );
    assert!(matches!(idle.next, NextStep::NeedInput));
    calls.signal_eos()?;
    calls.collect_until_finished()
}

/// The validator runs inside TableFinish's actual fragment consumer. Check
/// its allocation origin independently of Arrow, then drain and verify the
/// copied bytes and the final instance measurement after owner exit.
#[test]
fn table_finish_records_fragment_validation_on_the_finish_instance() {
    use novarocks_memory::attribution::{AttributingAllocator, binding::flush_current};
    use std::alloc::{GlobalAlloc, Layout, System};

    struct Validator(novarocks_memory::lane::RecordRef);
    impl ConnectorCommitFragmentCarrierValidator for Validator {
        fn validate(
            &self,
            ordinal: WriteTargetOrdinal,
            bytes: &[u8],
        ) -> Result<(), ConnectorError> {
            assert_eq!(ordinal, target(0));
            assert_eq!(bytes.len(), 1024);
            let allocator = AttributingAllocator::new(System);
            let layout = Layout::from_size_align(bytes.len(), 8).unwrap();
            // SAFETY: this tagged allocation stays live while observing the
            // validator's origin. Its original allocator and layout release it.
            let origin = unsafe {
                let address = allocator.alloc(layout);
                assert!(!address.is_null());
                flush_current();
                let origin = novarocks_memory::lane::RecordRef::read(address.add(layout.size()));
                allocator.dealloc(address, layout);
                flush_current();
                origin
            };
            assert_eq!(origin, self.0);
            Ok(())
        }
    }

    let measurements = crate::runtime::task_measurements::TaskExecutionMeasurements::default();
    let role = "TableFinishOperator";
    let measurement = measurements.driver_operator(3, role, role).unwrap();
    let binding =
        crate::runtime::query_memory::limited_test_binding().for_operator(role, Some(measurement));
    let instance = binding
        .operator_memory_context()
        .unwrap()
        .context()
        .unwrap();
    let factory =
        protocol_factory(vec![target(0)], Arc::new(Validator(instance.record_ref()))).unwrap();
    assert_eq!(
        instance.consumer(),
        &novarocks_memory::MemoryConsumer::Named(role)
    );
    assert_eq!(factory.memory_role(), role);
    let state = RuntimeState::default().with_query_memory(Some(binding));
    let mut operator = factory.create(1, 0);
    install_composite_construction(
        operator.as_mut(),
        &state,
        LayoutProbe::new("finish fragment"),
    );
    operator.prepare().unwrap();
    operator.bind_runtime_state(&state).unwrap();
    let mut driver = TestDriver::new(operator.as_mut(), &state);
    let bytes = vec![37; 1024];
    driver
        .input_without_output(writer_rows(vec![
            row_count_row(0, 7),
            fragment_row(0, bytes.clone()),
        ]))
        .unwrap();
    driver.signal_eos().unwrap();
    let outputs = driver.collect_until_finished().unwrap();
    assert_eq!(outputs.len(), 2);
    assert_eq!(finish_columns(&outputs[0]).2.value(0), 7);
    assert_eq!(finish_columns(&outputs[1]).3.value(0), bytes);
    drop(outputs);
    operator.close().unwrap();
    drop(operator);
    drop(state);
    let (operators, truncated) = measurements.operator_snapshot();
    assert!(!truncated);
    assert_eq!(operators.len(), 1);
    assert_eq!(operators[0].operator().as_str(), role);
    assert!(operators[0].peak_memory_bytes().unwrap() >= 1024);
}

#[test]
fn table_finish_runs_at_dop_one_and_rejects_any_other_parallelism() {
    let factory = factory(1);
    let mut single = factory.create(1, 0);
    install_protocol_creator(single.as_mut());
    assert!(single.prepare().is_ok());

    let mut wide = factory.create(4, 0);
    let error = wide.prepare().expect_err("DOP > 1 must fail closed");
    assert!(error.detail().contains("must run at DOP 1"));

    let mut second_driver = factory.create(1, 1);
    let error = second_driver
        .prepare()
        .expect_err("a second driver must fail closed");
    assert!(error.detail().contains("must run at DOP 1"));
}

#[test]
fn table_finish_checked_sums_row_counts_from_many_senders_in_any_order() {
    let factory = factory(2);
    let mut operator = factory.create(1, 0);
    install_protocol_creator(operator.as_mut());
    operator.prepare().expect("prepare");
    let outputs = run(
        &mut operator,
        vec![
            writer_rows(vec![
                fragment_row(1, b"second-target".to_vec()),
                row_count_row(1, 7),
            ]),
            writer_rows(vec![row_count_row(0, 5)]),
            writer_rows(vec![
                row_count_row(0, 0),
                fragment_row(0, b"first-target".to_vec()),
            ]),
        ],
    )
    .expect("finish");
    let mut prepared = Vec::new();
    let mut summaries = 0;
    for output in &outputs {
        let (kinds, ordinals, row_counts, fragments) = finish_columns(output);
        for row in 0..output.len() {
            match RootRowKind::from_wire(kinds.value(row)).expect("root row kind") {
                RootRowKind::DeleteVerification => {
                    panic!("write did not declare delete verification")
                }
                RootRowKind::RowCount => {
                    summaries += 1;
                    assert!(ordinals.is_null(row));
                    assert_eq!(row_counts.value(row), 12);
                    assert!(fragments.is_null(row));
                }
                RootRowKind::PreparedFragment => {
                    assert!(row_counts.is_null(row));
                    prepared.push((ordinals.value(row), fragments.value(row).to_vec()));
                }
                RootRowKind::ArtifactDraft => panic!("fragment-only finish emitted artifact"),
            }
        }
    }
    assert_eq!(summaries, 1);
    prepared.sort_unstable();
    assert_eq!(
        prepared,
        vec![
            (0, b"first-target".to_vec()),
            (1, b"second-target".to_vec())
        ]
    );
}

#[test]
fn table_finish_emits_only_a_summary_when_no_writer_staged_anything() {
    let factory = factory(1);
    let mut operator = factory.create(1, 0);
    install_protocol_creator(operator.as_mut());
    operator.prepare().expect("prepare");
    let outputs = run(&mut operator, vec![writer_rows(vec![row_count_row(0, 0)])]).expect("finish");
    assert_eq!(outputs.len(), 1);
    let output = &outputs[0];
    assert_eq!(output.len(), 1);
    let (kinds, _, row_counts, _) = finish_columns(output);
    assert_eq!(kinds.value(0), RootRowKind::RowCount.to_wire());
    assert_eq!(row_counts.value(0), 0);
}

#[test]
fn table_finish_rejects_inconsistent_null_and_kind_combinations() {
    let payload_mismatch = "payload does not match its row kind";
    let cases: Vec<(Vec<RawRow>, &str)> = vec![
        // ROW_COUNT with no row count
        (
            vec![(WriterRowKind::RowCount.to_wire(), Some(0), None, None)],
            payload_mismatch,
        ),
        // ROW_COUNT carrying a commit fragment
        (
            vec![(
                WriterRowKind::RowCount.to_wire(),
                Some(0),
                Some(1),
                Some(b"x".to_vec()),
            )],
            payload_mismatch,
        ),
        // COMMIT_FRAGMENT carrying a row count
        (
            vec![(
                WriterRowKind::CommitFragment.to_wire(),
                Some(0),
                Some(1),
                Some(b"x".to_vec()),
            )],
            payload_mismatch,
        ),
        // COMMIT_FRAGMENT with no fragment
        (
            vec![(WriterRowKind::CommitFragment.to_wire(), Some(0), None, None)],
            payload_mismatch,
        ),
        // both payloads null
        (
            vec![(WriterRowKind::CommitFragment.to_wire(), Some(0), None, None)],
            payload_mismatch,
        ),
        (
            vec![(0, Some(0), Some(1), None)],
            "unknown connector writer row kind",
        ),
        (vec![(3, Some(0), Some(1), None)], payload_mismatch),
    ];

    for (rows, expected) in cases {
        let factory = factory(1);
        let mut operator = factory.create(1, 0);
        install_protocol_creator(operator.as_mut());
        operator.prepare().expect("prepare");
        let state = RuntimeState::default();
        let error = complete_input(operator.as_mut(), &state, writer_rows(rows))
            .expect_err("invalid row shape");
        assert!(
            error.detail().contains(expected),
            "expected {expected:?} in error {error:?}"
        );
    }
}

#[test]
fn table_finish_rejects_a_target_ordinal_outside_the_sealed_set() {
    let factory = factory(2);
    let mut operator = factory.create(1, 0);
    install_protocol_creator(operator.as_mut());
    operator.prepare().expect("prepare");
    let state = RuntimeState::default();
    let error = complete_input(
        operator.as_mut(),
        &state,
        writer_rows(vec![row_count_row(2, 1)]),
    )
    .expect_err("ordinal outside the sealed set");
    assert!(
        error
            .detail()
            .contains("outside the sealed set of 2 targets")
    );
}

#[test]
fn table_finish_rejects_a_non_canonical_carrier_before_it_enters_the_set() {
    let factory = protocol_factory(vec![target(0)], Arc::new(RejectEveryCarrier)).unwrap();
    let mut operator = factory.create(1, 0);
    install_protocol_creator(operator.as_mut());
    operator.prepare().expect("prepare");
    let state = RuntimeState::default();
    let error = complete_input(
        operator.as_mut(),
        &state,
        writer_rows(vec![fragment_row(0, b"junk".to_vec())]),
    )
    .expect_err("foreign carrier");
    assert!(
        error
            .detail()
            .contains("not a canonical carrier of the expected connector")
    );
}

#[test]
fn table_finish_row_count_overflow_is_an_error_not_a_saturating_counter() {
    let factory = factory(1);
    let mut operator = factory.create(1, 0);
    install_protocol_creator(operator.as_mut());
    operator.prepare().expect("prepare");
    let state = RuntimeState::default();
    let mut processor = TestDriver::new(operator.as_mut(), &state);
    // The accumulator stays unsigned and checked, so two maximal signed
    // row counts fit and the third must fail rather than wrap.
    for _ in 0..2 {
        processor
            .input_without_output(writer_rows(vec![row_count_row(0, i64::MAX)]))
            .expect("within the unsigned accumulator");
    }
    let error = processor
        .input_without_output(writer_rows(vec![row_count_row(0, i64::MAX)]))
        .expect_err("row count overflow");
    assert!(error.detail().contains("row count overflowed"));
}

#[test]
fn table_finish_rejects_a_negative_row_count_as_corrupt_data() {
    // The relation's carrier is signed, so a corrupt negative value is
    // newly expressible. It must be rejected, never reinterpreted as a
    // huge unsigned row count the client would see as truth.
    let factory = factory(1);
    let mut operator = factory.create(1, 0);
    install_protocol_creator(operator.as_mut());
    operator.prepare().expect("prepare");
    let state = RuntimeState::default();
    let error = complete_input(
        operator.as_mut(),
        &state,
        writer_rows(vec![row_count_row(0, -1)]),
    )
    .expect_err("a negative row count is corrupt data");
    assert!(
        error.detail().contains("payload does not match"),
        "unexpected error {error:?}"
    );
}

#[test]
fn table_finish_rejects_a_negative_target_ordinal_as_corrupt_data() {
    let factory = factory(1);
    let mut operator = factory.create(1, 0);
    install_protocol_creator(operator.as_mut());
    operator.prepare().expect("prepare");
    let state = RuntimeState::default();
    let error = complete_input(
        operator.as_mut(),
        &state,
        writer_rows(vec![row_count_row(-1, 1)]),
    )
    .expect_err("a negative target ordinal is corrupt data");
    assert!(
        error.detail().contains("target ordinal is negative"),
        "unexpected error {error:?}"
    );
}

#[test]
fn table_finish_streams_a_large_prepared_set_in_byte_bounded_batches() {
    let factory = factory(1);
    let mut operator = factory.create(1, 0);
    let mut emitted_bytes = 0usize;

    install_protocol_creator(operator.as_mut());
    operator.prepare().expect("prepare");
    let state = RuntimeState::default();
    let fragments = 34u8;
    let fragment_size = 2 * 1024 * 1024;
    let wide = ROOT_FRAGMENT_BATCH_TARGET_BYTES + 1024;
    for index in 0..fragments {
        let width = if index == 0 { wide } else { fragment_size };
        complete_input(
            operator.as_mut(),
            &state,
            writer_rows(vec![fragment_row(0, vec![index; width])]),
        )
        .expect("bounded prepared fragment");
    }
    operator.finish_for_test(&state).expect("gather EOS");
    let outputs = TestDriver::new(operator.as_mut(), &state)
        .collect_until_finished()
        .expect("stream prefix");
    let mut fragment_batches = 0;
    let mut seen = 0;
    for (index, output) in outputs.iter().enumerate() {
        let kinds = output.columns()[0]
            .as_any()
            .downcast_ref::<Int8Array>()
            .unwrap();
        if index == 0 {
            assert_eq!(kinds.len(), 1);
            assert_eq!(kinds.value(0), RootRowKind::RowCount.to_wire());
            continue;
        }
        fragment_batches += 1;
        emitted_bytes += output.columns()[3]
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap()
            .value_data()
            .len();
        let payloads = output.columns()[3]
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        if index == 1 {
            assert_eq!(output.len(), 1);
            assert!(output.logical_bytes() > ROOT_FRAGMENT_BATCH_TARGET_BYTES);
        } else {
            assert!(output.logical_bytes() <= ROOT_FRAGMENT_BATCH_TARGET_BYTES);
        }
        for (row, payload) in payloads.iter().enumerate() {
            assert_eq!(kinds.value(row), RootRowKind::PreparedFragment.to_wire());
            let payload = payload.unwrap();
            assert_eq!(payload.len(), if seen == 0 { wide } else { fragment_size });
            assert!(payload.iter().all(|&byte| byte == seen));
            seen += 1;
        }
    }
    assert_eq!(seen, fragments);
    assert_eq!(
        fragment_batches, 4,
        "wide row then the longest fitting prefixes"
    );
    drop(outputs);
    assert_eq!(
        emitted_bytes,
        wide + usize::from(fragments - 1) * fragment_size
    );
}

#[test]
fn table_finish_emits_nothing_before_eos_and_releases_its_buffer_on_abort() {
    let factory = factory(1);
    let mut operator = factory.create(1, 0);
    install_protocol_creator(operator.as_mut());
    operator.prepare().expect("prepare");
    let state = RuntimeState::default();
    {
        let mut processor = TestDriver::new(operator.as_mut(), &state);
        processor
            .input_without_output(writer_rows(vec![
                row_count_row(0, 11),
                fragment_row(0, vec![3; 4096]),
                fragment_row(0, vec![4; 4096]),
            ]))
            .expect("accumulate");
        assert!(matches!(
            processor.next(),
            NextStep::NeedInput | NextStep::Finished
        ));
        assert!(
            processor
                .drive()
                .map(|step| step.output)
                .expect("pull before EOS")
                .is_none()
        );
    }

    operator.cancel();
    let mut processor = TestDriver::new(operator.as_mut(), &state);
    assert!(
        processor
            .drive()
            .map(|step| step.output)
            .expect("pull after abort")
            .is_none()
    );
    let ended = operator.drive_for_test(&state).unwrap();
    assert!(ended.output.is_none());
    assert!(matches!(ended.next, NextStep::Finished));
}

#[test]
fn native_finish_applies_accepted_rows_before_eos_and_signals_once() {
    use crate::exec::pipeline::{driver_step::DriverTurn, shape::StepOperator, step::InputResult};
    let tracker = LayoutProbe::new("native finish quantum custody");
    let factory = factory(1);
    let mut operator = factory.create_operator(1, 0);

    install_protocol_creator(&mut operator);
    operator.prepare().unwrap();
    let state = RuntimeState::default();
    operator.bind_runtime_state(&state).unwrap();
    let error = state.error_state();
    let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
    let mut value_conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut ctx = DriverStep::new(&error, &mut work, &mut value_conversions);
    assert!(matches!(
        operator.try_push(
            &mut ctx,
            RawInput::for_test(writer_rows(vec![
                row_count_row(0, 9),
                fragment_row(0, vec![3; 2048])
            ]))
        ),
        InputResult::Accepted(Ok(_))
    ));
    operator.finish(&mut ctx).unwrap();
    assert_eq!(operator.kernel_for_test().rows.get(), 0);
    assert!(operator.kernel_for_test().prefix_output.is_none());
    let applied = operator.drive(&mut ctx).unwrap();
    assert!(applied.output.is_none());
    assert!(matches!(applied.next, NextStep::Runnable));
    assert_eq!(operator.kernel_for_test().rows.get(), 9);
    assert_eq!(operator.kernel_for_test().fragments.len(), 1);
    assert_eq!(operator.kernel_for_test().phase, FinishPhase::Consuming);
    assert!(operator.kernel_for_test().prefix_output.is_none());
    let summary = operator.drive(&mut ctx).unwrap().output.unwrap();
    assert_eq!(
        summary.columns()[0]
            .as_any()
            .downcast_ref::<Int8Array>()
            .unwrap()
            .value(0),
        RootRowKind::RowCount.to_wire()
    );
    assert_eq!(
        summary.columns()[2]
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        9
    );
    operator.finish(&mut ctx).unwrap();
    let mut outputs = vec![summary];
    let mut finished = false;
    for _ in 0..8 {
        let result = operator.drive(&mut ctx).unwrap();
        if let Some(output) = result.output {
            outputs.push(output);
        }
        if matches!(result.next, NextStep::Finished) {
            finished = true;
            break;
        }
    }
    assert!(finished);
    assert_eq!(outputs.len(), 2);
    let repeated = operator.drive(&mut ctx).unwrap();
    assert!(repeated.output.is_none());
    assert!(matches!(repeated.next, NextStep::Finished));
    assert_eq!(
        outputs[1].columns()[0]
            .as_any()
            .downcast_ref::<Int8Array>()
            .unwrap()
            .value(0),
        RootRowKind::PreparedFragment.to_wire()
    );
    assert_eq!(
        outputs[1].columns()[3]
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap()
            .value(0),
        vec![3; 2048]
    );
    operator.begin_exit().unwrap();
    operator.close().unwrap();
    drop(outputs);
    drop(operator);
    assert_eq!(tracker.current(), 0);
}

#[test]
fn table_finish_drops_its_buffer_when_a_row_is_rejected() {
    let factory = factory(1);
    let mut operator = factory.create(1, 0);
    install_protocol_creator(operator.as_mut());
    operator.prepare().expect("prepare");
    let state = RuntimeState::default();
    let mut processor = TestDriver::new(operator.as_mut(), &state);
    processor
        .input_without_output(writer_rows(vec![fragment_row(0, vec![1; 1024])]))
        .expect("first fragment");
    let error = processor
        .input_without_output(writer_rows(vec![(
            WriterRowKind::CommitFragment.to_wire(),
            Some(0),
            Some(1),
            Some(vec![2; 1024]),
        )]))
        .expect_err("invalid row");
    assert!(
        error
            .detail()
            .contains("payload does not match its row kind")
    );
    let finish_error = processor
        .signal_eos()
        .expect_err("a failed stream cannot be repaired into a summary");
    assert!(
        finish_error.same_occurrence(&error),
        "EOS preserves the original accepted failure"
    );
    assert!(processor.drive().unwrap_err().same_occurrence(&error));
}

#[test]
fn table_finish_rejects_a_writer_row_that_arrives_after_eos() {
    use crate::exec::pipeline::step::InputResult;
    let factory = factory(1);
    let mut operator = factory.create(1, 0);
    install_protocol_creator(operator.as_mut());
    operator.prepare().unwrap();
    let state = RuntimeState::default();
    with_step(&state, |ctx| {
        let step = operator.as_mut();
        step.finish(ctx).unwrap();
        let raw = RawInput::for_test(writer_rows(vec![row_count_row(0, 1)]));
        let original = raw.original_for_test().columns()[0].clone();
        match step.try_push(ctx, raw) {
            InputResult::Rejected { input, failure } => {
                use novarocks_failure_types::FailureProjection;
                assert!(Arc::ptr_eq(
                    &original,
                    &input.original_for_test().columns()[0]
                ));
                assert_eq!(
                    failure.failure_fact().class(),
                    novarocks_failure_types::FailureClass::Invariant
                );
            }
            _ => panic!("input EOS cannot accept or defer another raw value"),
        }
    });
}

#[test]
fn table_finish_requires_a_non_empty_duplicate_free_target_set() {
    assert!(protocol_factory(Vec::new(), Arc::new(AcceptEveryCarrier::default())).is_err());
    assert!(
        protocol_factory(
            vec![target(1), target(1)],
            Arc::new(AcceptEveryCarrier::default())
        )
        .is_err()
    );
}

/// A query within one sealed write session may compile exactly one
/// writer at its own ordinal. Query `k` therefore
/// expects `[k]`, which is correctly not dense from zero. Denseness belongs
/// to the session's sealed target set, not to any one query.
#[test]
fn table_finish_accepts_a_single_writer_query_at_a_non_zero_ordinal() {
    let factory = protocol_factory(vec![target(2)], Arc::new(AcceptEveryCarrier::default()))
        .expect("a single-writer query at ordinal 2");
    assert!(factory.expected_targets.contains(&target(2)));
    assert!(!factory.expected_targets.contains(&target(0)));
    assert!(!factory.expected_targets.contains(&target(1)));

    let mut operator = factory.create(1, 0);
    install_protocol_creator(operator.as_mut());
    operator.prepare().expect("prepare");
    let state = RuntimeState::default();
    let mut processor = TestDriver::new(operator.as_mut(), &state);
    processor
        .input_without_output(writer_rows(vec![row_count_row(2, 5)]))
        .expect("its own writer's rows are accepted");
    let error = processor
        .input_without_output(writer_rows(vec![row_count_row(0, 1)]))
        .expect_err("a target this query never compiled a writer for");
    assert!(error.detail().contains("outside the sealed set"), "{error}");
}

#[test]
fn composite_finish_demultiplexes_interleaved_rows_merges_sparse_partials_and_streams_unpivot() {
    let (factory, state, writer_schema) = composite_fixture(2, 2, 1);
    let mut operator = factory.create(1, 0);
    install_composite_construction(
        operator.as_mut(),
        &state,
        LayoutProbe::new("composite finish construction"),
    );
    operator.prepare().expect("prepare");
    operator.bind_runtime_state(&state).expect("bind aggregate");
    complete_input(
        operator.as_mut(),
        &state,
        composite_rows(
            &writer_schema,
            vec![
                (
                    WriterRowKind::CommitFragment.to_wire(),
                    1,
                    None,
                    Some(b"fragment-one".to_vec()),
                    vec![None, None],
                ),
                (
                    WriterRowKind::AggregatePartial.to_wire(),
                    0,
                    None,
                    None,
                    vec![Some(b"zero-a".to_vec()), None],
                ),
                (
                    WriterRowKind::RowCount.to_wire(),
                    1,
                    Some(7),
                    None,
                    vec![None, None],
                ),
                (
                    WriterRowKind::AggregatePartial.to_wire(),
                    1,
                    None,
                    None,
                    vec![Some(b"one-a".to_vec()), None],
                ),
            ],
        ),
    )
    .expect("first interleaved batch");
    complete_input(
        operator.as_mut(),
        &state,
        composite_rows(
            &writer_schema,
            vec![
                (
                    WriterRowKind::RowCount.to_wire(),
                    0,
                    Some(5),
                    None,
                    vec![None, None],
                ),
                (
                    WriterRowKind::AggregatePartial.to_wire(),
                    0,
                    None,
                    None,
                    vec![None, Some(b"zero-b".to_vec())],
                ),
                (
                    WriterRowKind::CommitFragment.to_wire(),
                    0,
                    None,
                    Some(b"fragment-zero".to_vec()),
                    vec![None, None],
                ),
                (
                    WriterRowKind::AggregatePartial.to_wire(),
                    1,
                    None,
                    None,
                    vec![None, Some(b"one-b".to_vec())],
                ),
            ],
        ),
    )
    .expect("second interleaved batch");
    let mut processor = TestDriver::new(operator.as_mut(), &state);
    assert!(
        matches!(processor.next(), NextStep::NeedInput | NextStep::Finished),
        "Gather has not reached EOS"
    );
    assert!(
        processor
            .drive()
            .map(|step| step.output)
            .expect("early pull")
            .is_none()
    );
    processor
        .signal_eos()
        .expect("all gather inputs reached EOS");

    let mut outputs = Vec::new();
    for chunk in TestDriver::new(operator.as_mut(), &state)
        .collect_until_finished()
        .expect("root output")
    {
        {
            outputs.push(chunk);
        }
    }
    assert!(
        outputs.len() >= 6,
        "summary and fragments stream separately before four bounded artifacts"
    );
    let mut summaries = 0;
    let mut prepared = Vec::new();
    let mut artifacts = Vec::new();
    for output in &outputs {
        let kinds = output.columns()[0]
            .as_any()
            .downcast_ref::<Int8Array>()
            .expect("kind");
        for row in 0..output.len() {
            match RootRowKind::from_wire(kinds.value(row)).expect("root kind") {
                RootRowKind::DeleteVerification => {
                    panic!("write did not declare delete verification")
                }
                RootRowKind::RowCount => {
                    summaries += 1;
                    let counts = output.columns()[2]
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("row counts");
                    assert_eq!(counts.value(row), 12);
                }
                RootRowKind::PreparedFragment => {
                    let targets = output.columns()[1]
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .expect("targets");
                    let fragments = output.columns()[3]
                        .as_any()
                        .downcast_ref::<BinaryArray>()
                        .expect("fragments");
                    prepared.push((targets.value(row), fragments.value(row).to_vec()));
                }
                RootRowKind::ArtifactDraft => {
                    let targets = output.columns()[1]
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .expect("targets");
                    let bodies = output.columns()[6]
                        .as_any()
                        .downcast_ref::<BinaryArray>()
                        .expect("bodies");
                    let types = output.columns()[5]
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .expect("blob types");
                    let fields = output.columns()[4]
                        .as_any()
                        .downcast_ref::<ListArray>()
                        .expect("input fields");
                    assert_eq!(types.value(row), "test/blob-v1");
                    let ids = fields.value(row);
                    let ids = ids.as_any().downcast_ref::<Int32Array>().expect("ids");
                    artifacts.push((targets.value(row), ids.value(0), bodies.value(row).to_vec()));
                }
            }
        }
    }
    prepared.sort();
    artifacts.sort();
    assert_eq!(summaries, 1);
    assert_eq!(
        prepared,
        vec![
            (0, b"fragment-zero".to_vec()),
            (1, b"fragment-one".to_vec())
        ]
    );
    assert_eq!(
        artifacts,
        vec![
            (0, 1, b"zero-a".to_vec()),
            (0, 2, b"zero-b".to_vec()),
            (1, 3, b"one-a".to_vec()),
            (1, 4, b"one-b".to_vec()),
        ]
    );
}

#[test]
fn composite_finish_streams_multiple_final_aggregate_batches_exactly_once() {
    let (factory, state, writer_schema) = composite_fixture(2, 1, 8);
    let final_batches = vec![
        scripted_final_chunk(&factory, vec![(0, vec![Some(b"zero".to_vec())])]),
        scripted_final_chunk(&factory, vec![(1, vec![Some(b"one".to_vec())])]),
    ];
    let mut operator = factory.create_operator(1, 0);
    install_composite_construction(
        &mut operator,
        &state,
        LayoutProbe::new("composite finish construction"),
    );
    operator.prepare().expect("prepare");
    operator.bind_runtime_state(&state).expect("bind");
    operator
        .kernel_for_test_mut()
        .install_aggregate(Box::new(Transform::hydrating(ScriptedFinalAggregate::new(
            final_batches,
            true,
            true,
        ))))
        .unwrap();
    complete_input(
        &mut operator,
        &state,
        composite_rows(
            &writer_schema,
            vec![
                (
                    WriterRowKind::AggregatePartial.to_wire(),
                    0,
                    None,
                    None,
                    vec![Some(b"partial-zero".to_vec())],
                ),
                (
                    WriterRowKind::AggregatePartial.to_wire(),
                    1,
                    None,
                    None,
                    vec![Some(b"partial-one".to_vec())],
                ),
            ],
        ),
    )
    .expect("partial input");
    operator.finish_for_test(&state).expect("gather EOS");

    let mut artifacts = BTreeMap::new();
    let mut summaries = 0;
    let mut calls = TestDriver::new(&mut operator, &state);
    loop {
        let step = calls.advance_to_boundary().expect("root output");
        let finished = matches!(step.next, NextStep::Finished);
        let Some(output) = step.output else {
            if finished {
                break;
            }
            continue;
        };
        let kinds = output.columns()[0]
            .as_any()
            .downcast_ref::<Int8Array>()
            .expect("kind");
        let targets = output.columns()[1]
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("target");
        let bodies = output.columns()[ROOT_WRITE_RESULT_BODY_INDEX]
            .as_any()
            .downcast_ref::<BinaryArray>()
            .expect("body");
        for row in 0..output.len() {
            match RootRowKind::from_wire(kinds.value(row)).expect("kind") {
                RootRowKind::DeleteVerification => {
                    panic!("write did not declare delete verification")
                }
                RootRowKind::RowCount => summaries += 1,
                RootRowKind::PreparedFragment => panic!("unexpected fragment"),
                RootRowKind::ArtifactDraft => {
                    assert!(
                        artifacts
                            .insert(targets.value(row), bodies.value(row).to_vec())
                            .is_none(),
                        "each target must be emitted exactly once"
                    );
                }
            }
        }
        if finished {
            break;
        }
    }
    assert_eq!(summaries, 1);
    assert_eq!(artifacts.len(), 2);
    assert_eq!(artifacts[&0], b"zero");
    assert_eq!(artifacts[&1], b"one");
}

#[test]
fn composite_finish_forwards_child_readiness_before_and_after_gather_eos() {
    use crate::exec::pipeline::{shape::StepOperator, step::InputResult};
    let (factory, state, writer_schema) = composite_fixture(1, 1, 8);
    let final_batch = scripted_final_chunk(&factory, vec![(0, vec![Some(b"complete".to_vec())])]);
    let scripted = ScriptedFinalAggregate::new(vec![final_batch], false, false);
    let accepting = scripted.accepting.clone();
    let ready = scripted.ready.clone();
    let observable = scripted.observable.clone();
    let mut operator = factory.create_operator(1, 0);
    let profiles = OperatorProfiles::new(crate::runtime::profile::RuntimeProfile::new(
        "final-aggregate-blocked-metrics",
    ));
    operator.set_profiles(profiles.clone());
    install_composite_construction(
        &mut operator,
        &state,
        LayoutProbe::new("composite finish construction"),
    );
    operator.prepare().unwrap();
    operator.bind_runtime_state(&state).unwrap();
    operator
        .kernel_for_test_mut()
        .install_aggregate(Box::new(Transform::hydrating(scripted)))
        .unwrap();
    let source_identity = operator.control_observable().unwrap();
    assert!(Arc::ptr_eq(
        &source_identity,
        &operator.control_observable().unwrap()
    ));
    with_step(&state, |ctx| {
        let input = composite_rows(
            &writer_schema,
            vec![
                (
                    WriterRowKind::RowCount.to_wire(),
                    0,
                    Some(7),
                    None,
                    vec![None],
                ),
                (
                    WriterRowKind::AggregatePartial.to_wire(),
                    0,
                    None,
                    None,
                    vec![Some(b"partial".to_vec())],
                ),
            ],
        );
        assert!(matches!(
            operator.try_push(ctx, RawInput::for_test(input)),
            InputResult::Accepted(Ok(_))
        ));
        let result = operator.drive(ctx).unwrap();
        let NextStep::Wait(wait) = result.next else {
            panic!("the accepted parent retains a blocked child raw");
        };
        assert!(!wait.is_ready());
        assert!(Arc::ptr_eq(&wait.observable, &source_identity));
        let coverage = operator.kernel_for_test().aggregate_coverage.clone();
        assert_eq!(operator.kernel_for_test().rows.get(), 7);
        std::thread::sleep(Duration::from_millis(1));
        accepting.store(true, Ordering::Release);
        observable.notify_observers();
        assert!(wait.is_ready());
        for _ in 0..8 {
            let result = operator.drive(ctx).unwrap();
            assert!(result.output.is_none());
            if matches!(result.next, NextStep::NeedInput) {
                break;
            }
        }
        assert_eq!(
            operator.kernel_for_test().aggregate_coverage,
            coverage,
            "resume cannot accept writer rows again"
        );
        assert_eq!(
            operator.kernel_for_test().rows.get(),
            7,
            "a child admission retry never re-applies the parent row count"
        );
        operator.finish(ctx).unwrap();
    });
    let mut summaries = 0;
    let mut parked = None;
    for _ in 0..12 {
        let result = with_step(&state, |ctx| operator.drive(ctx)).unwrap();
        if let Some(output) = result.output {
            summaries += output.len();
        }
        if let NextStep::Wait(wait) = result.next {
            parked = Some(wait);
            break;
        }
    }
    let wait =
        parked.expect("finalization reports its exact event instead of pending physical exit");
    assert!(!wait.is_ready());
    assert!(Arc::ptr_eq(&source_identity, &wait.observable));
    assert!(
        operator.pending_finish().is_none(),
        "waiting computation remains normal dataflow"
    );
    ready.store(true, Ordering::Release);
    observable.notify_observers();
    assert!(wait.is_ready());
    let mut artifacts = 0;
    for _ in 0..32 {
        let result = with_step(&state, |ctx| operator.drive(ctx)).unwrap();
        if let Some(output) = result.output {
            artifacts += output.len();
        }
        if matches!(result.next, NextStep::Finished) {
            break;
        }
    }
    assert_eq!(summaries, 1);
    assert_eq!(artifacts, 1);
    operator.close().unwrap();
    assert!(
        profiles
            .common
            .counter_value("FinalAggregateBlockedCount")
            .is_some_and(|count| count >= 1)
    );
    assert!(
        profiles
            .common
            .counter_value("FinalAggregateBlockedTime")
            .is_some_and(|elapsed| elapsed > 0)
    );
}

#[test]
fn composite_finish_forwards_grouped_unpivot_child_readiness() {
    let (factory, state, _writer_schema) = composite_fixture(1, 1, 8);
    let child = crate::exec::pipeline::shape::fanout::test_support::Probe::new(true);
    let child_observable = child.event.clone();
    let grouped = GroupedReadinessProbe::new(
        crate::exec::pipeline::shape::fanout::test_support::sink(child),
        state.error_state(),
    );

    let mut operator = factory.create_operator(1, 0);
    use crate::exec::pipeline::shape::StepOperator;
    let source_identity = operator
        .control_observable()
        .expect("stable source observable while consuming");
    operator
        .kernel_for_test_mut()
        .install_grouped_unpivot(grouped, state.error_state());
    operator.kernel_for_test_mut().phase = FinishPhase::Producing;
    let generation = source_identity.generation();

    child_observable.notify_observers();

    assert!(Arc::ptr_eq(
        &source_identity,
        &operator
            .control_observable()
            .expect("same source observable while producing")
    ));
    assert_eq!(source_identity.generation(), generation + 1);
}

#[test]
fn composite_finish_counts_final_aggregate_work_wait_as_one_interval() {
    let (factory, state, writer_schema) = composite_fixture(1, 1, 8);
    let final_batch = scripted_final_chunk(&factory, vec![(0, vec![Some(b"complete".to_vec())])]);
    let scripted = ScriptedFinalAggregate::new(vec![final_batch], true, false);
    let ready = Arc::clone(&scripted.ready);
    let observable = scripted.observable.clone();
    let mut operator = factory.create_operator(1, 0);
    let profiles = OperatorProfiles::new(crate::runtime::profile::RuntimeProfile::new(
        "driver-pending-finalize-metrics",
    ));
    operator.set_profiles(profiles.clone());
    install_composite_construction(
        &mut operator,
        &state,
        LayoutProbe::new("composite finish construction"),
    );
    operator.prepare().expect("prepare");
    operator.bind_runtime_state(&state).expect("bind");
    operator
        .kernel_for_test_mut()
        .install_aggregate(Box::new(Transform::hydrating(scripted)))
        .unwrap();
    complete_input(
        &mut operator,
        &state,
        composite_rows(
            &writer_schema,
            vec![(
                WriterRowKind::AggregatePartial.to_wire(),
                0,
                None,
                None,
                vec![Some(b"partial".to_vec())],
            )],
        ),
    )
    .expect("partial input");

    with_step(&state, |ctx| operator.finish(ctx)).unwrap();
    let wait = await_final_wait(&mut operator, &state);
    for _ in 0..3 {
        assert!(matches!(
            with_step(&state, |ctx| operator.drive(ctx)).unwrap().next,
            NextStep::Wait(_)
        ));
    }
    std::thread::sleep(Duration::from_millis(1));
    ready.store(true, Ordering::Release);
    observable.notify_observers();
    assert!(wait.is_ready());
    assert!(
        TestDriver::new(&mut operator, &state)
            .collect_until_finished()
            .is_ok()
    );
    operator.close().expect("close");
    assert_eq!(
        profiles.common.counter_value("FinalAggregateBlockedCount"),
        Some(1),
        "repeated work-wait observations belong to one continuous wait"
    );
    assert!(
        profiles
            .common
            .counter_value("FinalAggregateBlockedTime")
            .is_some_and(|elapsed| elapsed > 0),
        "the finalization work wait contributes wall time"
    );
}

#[test]
fn composite_finish_closes_final_aggregate_work_wait_on_failure() {
    let (factory, state, writer_schema) = composite_fixture(1, 1, 8);
    let scripted = ScriptedFinalAggregate::new(Vec::new(), true, false);
    let mut operator = factory.create_operator(1, 0);
    let profiles = OperatorProfiles::new(crate::runtime::profile::RuntimeProfile::new(
        "failed-driver-pending-finalize-metrics",
    ));
    operator.set_profiles(profiles.clone());
    install_composite_construction(
        &mut operator,
        &state,
        LayoutProbe::new("composite finish construction"),
    );
    operator.prepare().expect("prepare");
    operator.bind_runtime_state(&state).expect("bind");
    operator
        .kernel_for_test_mut()
        .install_aggregate(Box::new(Transform::hydrating(scripted)))
        .unwrap();
    complete_input(
        &mut operator,
        &state,
        composite_rows(
            &writer_schema,
            vec![(
                WriterRowKind::AggregatePartial.to_wire(),
                0,
                None,
                None,
                vec![Some(b"partial".to_vec())],
            )],
        ),
    )
    .expect("partial input");
    with_step(&state, |ctx| operator.finish(ctx)).unwrap();
    let wait = await_final_wait(&mut operator, &state);
    assert!(!wait.is_ready());
    std::thread::sleep(Duration::from_millis(1));

    operator.on_driver_failure();
    let ended = operator.drive_for_test(&state).unwrap();
    assert!(ended.output.is_none());
    assert!(matches!(ended.next, NextStep::Finished));
    assert!(operator.pending_finish().is_none());
    let elapsed_after_failure = profiles
        .common
        .counter_value("FinalAggregateBlockedTime")
        .expect("failure must publish the closed interval");
    std::thread::sleep(Duration::from_millis(1));
    operator.close().expect("close after failure");
    assert_eq!(
        profiles.common.counter_value("FinalAggregateBlockedCount"),
        Some(1)
    );
    assert_eq!(
        profiles.common.counter_value("FinalAggregateBlockedTime"),
        Some(elapsed_after_failure),
        "failure must stop the timer rather than leave a live interval"
    );
}

#[test]
fn composite_finish_surfaces_error_only_finalization_without_waiting_for_output() {
    let (factory, state, writer_schema) = composite_fixture(1, 1, 8);
    let mut operator = factory.create_operator(1, 0);
    install_composite_construction(
        &mut operator,
        &state,
        LayoutProbe::new("composite finish construction"),
    );
    operator.prepare().expect("prepare");
    operator.bind_runtime_state(&state).expect("bind");
    operator
        .kernel_for_test_mut()
        .install_aggregate(Box::new(Transform::hydrating(ErrorOnlyFinalAggregate)))
        .unwrap();
    complete_input(
        &mut operator,
        &state,
        composite_rows(
            &writer_schema,
            vec![(
                WriterRowKind::AggregatePartial.to_wire(),
                0,
                None,
                None,
                vec![Some(b"partial".to_vec())],
            )],
        ),
    )
    .expect("partial input");
    let error = finish_failure(&mut operator, &state);
    assert!(error.detail().contains("failed asynchronously"), "{error}");
    assert!(
        operator
            .drive_for_test(&state)
            .unwrap_err()
            .same_occurrence(&error)
    );
}

#[test]
fn composite_finish_fails_closed_when_final_aggregate_rejects_finalize() {
    let (factory, state, writer_schema) = composite_fixture(1, 1, 8);
    let tracker = LayoutProbe::new("table-finish-finalize-error");
    let mut operator = factory.create_operator(1, 0);

    install_composite_construction(&mut operator, &state, tracker.clone());
    operator.prepare().expect("prepare");
    operator.bind_runtime_state(&state).expect("bind");
    operator
        .kernel_for_test_mut()
        .install_aggregate(Box::new(Transform::hydrating(FinalizeErrorAggregate)))
        .unwrap();
    complete_input(
        &mut operator,
        &state,
        composite_rows(
            &writer_schema,
            vec![
                (
                    WriterRowKind::CommitFragment.to_wire(),
                    0,
                    None,
                    Some(vec![7; 4096]),
                    vec![None],
                ),
                (
                    WriterRowKind::AggregatePartial.to_wire(),
                    0,
                    None,
                    None,
                    vec![Some(b"partial".to_vec())],
                ),
            ],
        ),
    )
    .expect("writer input");
    let error = finish_failure(&mut operator, &state);
    assert!(
        error.detail().contains("synchronous finalize failure"),
        "{error}"
    );
    assert!(
        operator
            .drive_for_test(&state)
            .unwrap_err()
            .same_occurrence(&error)
    );
    operator.begin_exit().unwrap();
    operator.close().unwrap();
    drop(operator);
    assert_eq!(tracker.current(), 0, "failed finalize releases all buffers");
}

#[cfg(novarocks_dev_controls)]
#[test]
fn final_aggregate_guard_rejects_merge_without_root_output() {
    let (mut factory, state, writer_schema) = composite_fixture(1, 1, 8);
    factory.aggregate_guard = Arc::new(RejectAggregateBoundary(
        TableWriteAggregateBoundary::FinalMerge,
    ));
    let mut operator = factory.create_operator(1, 0);
    install_composite_construction(
        &mut operator,
        &state,
        LayoutProbe::new("composite finish construction"),
    );
    operator.prepare().expect("prepare");
    operator.bind_runtime_state(&state).expect("bind");

    let error = complete_input(
        &mut operator,
        &state,
        composite_rows(
            &writer_schema,
            vec![(
                WriterRowKind::AggregatePartial.to_wire(),
                0,
                None,
                None,
                vec![Some(b"partial".to_vec())],
            )],
        ),
    )
    .expect_err("final merge fault");

    assert!(error.detail().contains("FinalMerge"), "{error}");
    let expected = ConnectorError::new(ConnectorErrorKind::Internal, "rejected FinalMerge");
    assert_eq!(
        novarocks_failure_types::FailureProjection::failure_fact(&error),
        novarocks_failure_types::FailureProjection::failure_fact(&expected),
        "the final merge keeps the original Connector category and reason"
    );
    assert!(
        matches!(error.cause(), crate::runtime::task::ExecutionFailureCause::Domain(source)
                if source.downcast_ref::<ConnectorError>() == Some(&expected)),
        "the original typed Connector source survives the final merge boundary"
    );
    assert!(
        matches!(operator.initial_step(), NextStep::Finished),
        "the Root operator must fail closed"
    );
    assert!(
        operator
            .drive_for_test(&state)
            .unwrap_err()
            .same_occurrence(&error),
        "a failed Root cannot emit a successful result row"
    );
}

#[cfg(novarocks_dev_controls)]
#[test]
fn final_aggregate_guard_rejects_finalize_without_root_output() {
    let (mut factory, state, writer_schema) = composite_fixture(1, 1, 8);
    factory.aggregate_guard = Arc::new(RejectAggregateBoundary(
        TableWriteAggregateBoundary::FinalFinalize,
    ));
    let mut operator = factory.create_operator(1, 0);
    install_composite_construction(
        &mut operator,
        &state,
        LayoutProbe::new("composite finish construction"),
    );
    operator.prepare().expect("prepare");
    operator.bind_runtime_state(&state).expect("bind");
    complete_input(
        &mut operator,
        &state,
        composite_rows(
            &writer_schema,
            vec![(
                WriterRowKind::AggregatePartial.to_wire(),
                0,
                None,
                None,
                vec![Some(b"partial".to_vec())],
            )],
        ),
    )
    .expect("partial input before finalize fault");

    let error = finish_failure(&mut operator, &state);

    assert!(error.detail().contains("FinalFinalize"), "{error}");
    assert!(
        matches!(operator.initial_step(), NextStep::Finished),
        "the Root operator must fail closed"
    );
    assert!(
        operator
            .drive_for_test(&state)
            .unwrap_err()
            .same_occurrence(&error),
        "a failed Root cannot emit a successful result row"
    );
}

#[test]
fn composite_finish_streams_more_than_one_thousand_channels_and_releases_memory() {
    let channels = 1_001usize;
    let (factory, state, writer_schema) = composite_fixture(1, channels, 64);
    let tracker = LayoutProbe::new("table-finish-wide-unpivot");
    let mut operator = factory.create_operator(1, 0);

    install_composite_construction(&mut operator, &state, tracker.clone());
    let creator_bytes = tracker.current();
    assert!(
        creator_bytes > 0,
        "the original construction owner is tracked"
    );
    operator.prepare().expect("prepare");
    let prepared_schema_bytes = tracker.current();
    assert!(prepared_schema_bytes >= creator_bytes);
    operator.bind_runtime_state(&state).expect("bind");
    complete_input(
        &mut operator,
        &state,
        composite_rows(
            &writer_schema,
            vec![(
                WriterRowKind::AggregatePartial.to_wire(),
                0,
                None,
                None,
                (0..channels)
                    .map(|index| Some(vec![u8::try_from(index % 251).expect("byte")]))
                    .collect(),
            )],
        ),
    )
    .expect("wide partial input");
    operator.finish_for_test(&state).expect("gather EOS");

    let mut outputs = Vec::new();
    for output in TestDriver::new(&mut operator, &state)
        .collect_until_finished()
        .expect("root output")
    {
        {
            outputs.push(output);
        }
    }
    let mut artifact_rows = 0usize;
    let mut artifact_batches = 0usize;
    for output in &outputs {
        let kinds = output.columns()[0]
            .as_any()
            .downcast_ref::<Int8Array>()
            .expect("kind");
        let in_batch = (0..output.len())
            .filter(|row| kinds.value(*row) == RootRowKind::ArtifactDraft.to_wire())
            .count();
        artifact_rows += in_batch;
        artifact_batches += usize::from(in_batch > 0);
    }
    assert_eq!(artifact_rows, channels);
    assert!(
        artifact_batches > 1,
        "wide Unpivot must emit multiple batches"
    );
    drop(outputs);
    operator.begin_exit().unwrap();
    operator.close().unwrap();
    assert_eq!(
        tracker.current(),
        prepared_schema_bytes,
        "only the live operator creator and actually prepared relation schemas remain"
    );
    drop(operator);
    assert_eq!(
        tracker.current(),
        0,
        "all final/Unpivot/output memory released"
    );
    assert!(tracker.peak() > 0);
}

#[test]
fn composite_finish_fails_closed_on_missing_channel_coverage_at_eos() {
    let (factory, state, writer_schema) = composite_fixture(1, 2, 16);
    let mut operator = factory.create(1, 0);
    install_composite_construction(
        operator.as_mut(),
        &state,
        LayoutProbe::new("composite finish construction"),
    );
    operator.prepare().expect("prepare");
    operator.bind_runtime_state(&state).expect("bind aggregate");
    complete_input(
        operator.as_mut(),
        &state,
        composite_rows(
            &writer_schema,
            vec![(
                WriterRowKind::AggregatePartial.to_wire(),
                0,
                None,
                None,
                vec![Some(b"present".to_vec()), None],
            )],
        ),
    )
    .expect("one sparse partial");
    let error = finish_failure(operator.as_mut(), &state);
    assert!(
        error
            .detail()
            .contains("no non-null aggregate partial for channel 1")
    );
    assert!(
        operator
            .drive_for_test(&state)
            .unwrap_err()
            .same_occurrence(&error)
    );
}

#[test]
fn composite_finish_rejects_all_null_partial_and_schema_drift_at_nearest_ingress() {
    let (factory, state, writer_schema) = composite_fixture(1, 2, 16);
    let mut all_null = factory.create(1, 0);
    install_composite_construction(
        all_null.as_mut(),
        &state,
        LayoutProbe::new("composite finish construction"),
    );
    all_null.prepare().expect("prepare");
    all_null.bind_runtime_state(&state).expect("bind aggregate");
    let error = complete_input(
        all_null.as_mut(),
        &state,
        composite_rows(
            &writer_schema,
            vec![(
                WriterRowKind::AggregatePartial.to_wire(),
                0,
                None,
                None,
                vec![None, None],
            )],
        ),
    )
    .expect_err("an all-null partial carries no contribution");
    assert!(
        error
            .detail()
            .contains("payload does not match its row kind")
    );

    // An independent invalid invocation has its own Task failure scope.
    let (factory, state, _) = composite_fixture(1, 2, 16);
    let mut drifted = factory.create(1, 0);
    install_composite_construction(
        drifted.as_mut(),
        &state,
        LayoutProbe::new("composite finish construction"),
    );
    drifted.prepare().expect("prepare");
    drifted.bind_runtime_state(&state).expect("bind aggregate");
    let error = complete_input(
        drifted.as_mut(),
        &state,
        writer_rows(vec![row_count_row(0, 1)]),
    )
    .expect_err("the four-column legacy schema is not the frozen multiplex schema");
    assert!(
        error
            .detail()
            .contains("schema drifted from the frozen plan")
    );
}

#[test]
fn composite_finish_cancel_releases_fragment_final_and_output_memory() {
    let (factory, base_state, writer_schema) = composite_fixture(1, 1, 1);
    let tracker = LayoutProbe::new("table-finish-test");
    let state = composite_runtime_state(
        Arc::clone(
            base_state
                .execution_runtime()
                .expect("runtime")
                .function_set(),
        ),
        Some(Arc::clone(&tracker)),
    );
    let mut operator = factory.create(1, 0);

    install_composite_construction(operator.as_mut(), &state, tracker.clone());
    operator.prepare().expect("prepare");
    operator.bind_runtime_state(&state).expect("bind aggregate");
    complete_input(
        operator.as_mut(),
        &state,
        composite_rows(
            &writer_schema,
            vec![
                (
                    WriterRowKind::CommitFragment.to_wire(),
                    0,
                    None,
                    Some(vec![7; 4096]),
                    vec![None],
                ),
                (
                    WriterRowKind::AggregatePartial.to_wire(),
                    0,
                    None,
                    None,
                    vec![Some(vec![8; 4096])],
                ),
            ],
        ),
    )
    .expect("buffer input");
    assert!(tracker.current() > 0);
    operator.finish_for_test(&state).expect("finalize");
    operator.cancel();
    drop(operator);
    assert_eq!(tracker.current(), 0, "cancel releases every retained owner");
}
#[test]
fn composite_cleanup_errors_keep_actual_grouped_exit_and_original_failure_binding() {
    use crate::exec::pipeline::operator::{
        ExitObservation, ExitProgress, FinishWatch, InputEncodingPolicy,
    };
    struct CleanupAggregate {
        failure: ExecutionFailure,
        begins: Arc<AtomicUsize>,
        closes: Arc<AtomicUsize>,
    }
    impl OperatorLifecycle for CleanupAggregate {
        fn name(&self) -> &str {
            "ACTUAL_TABLE_FINISH_CLEANUP"
        }
        fn begin_exit(&mut self) -> ExecutionResult<()> {
            self.begins.fetch_add(1, Ordering::SeqCst);
            Err(self.failure.clone())
        }
        fn close(&mut self) -> ExecutionResult<()> {
            self.closes.fetch_add(1, Ordering::SeqCst);
            Err(self.failure.clone())
        }
    }
    impl InputEncodingPolicy for CleanupAggregate {}
    impl crate::exec::pipeline::shape::TransformKernel for CleanupAggregate {
        fn apply(
            &mut self,
            _: &mut DriverStep<'_>,
            _: crate::exec::pipeline::input::PreparedInput,
        ) -> ExecutionResult<StepResult> {
            unreachable!("lifecycle test has no aggregate data work")
        }
    }
    struct Resource {
        data: Vec<u64>,
        drops: Arc<AtomicUsize>,
    }
    impl Drop for Resource {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }
    struct Release(Arc<tokio::sync::Semaphore>);
    impl Drop for Release {
        fn drop(&mut self) {
            self.0.add_permits(1);
        }
    }
    struct Wake(Arc<Observable>);
    impl futures::task::ArcWake for Wake {
        fn wake_by_ref(this: &Arc<Self>) {
            this.0.notify_observers();
        }
    }
    struct GatedGrouped {
        join: Option<tokio::task::JoinHandle<()>>,
        event: Arc<Observable>,
        joined: Arc<AtomicBool>,
        begins: Arc<AtomicUsize>,
        closes: Arc<AtomicUsize>,
    }
    impl OperatorLifecycle for GatedGrouped {
        fn name(&self) -> &str {
            "ACTUAL_GATED_GROUPED_EXIT"
        }
        fn begin_exit(&mut self) -> ExecutionResult<()> {
            self.begins.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        fn close(&mut self) -> ExecutionResult<()> {
            assert!(
                self.joined.load(Ordering::Acquire),
                "real grouped task must join before close"
            );
            self.closes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        fn observe_exit(&mut self) -> ExitObservation {
            use std::{
                future::Future,
                task::{Context, Poll},
            };
            let Some(join) = self.join.as_mut() else {
                return ExitObservation::exited();
            };
            let wake = Arc::new(Wake(self.event.clone()));
            let waker = futures::task::waker_ref(&wake);
            let mut cx = Context::from_waker(&waker);
            match std::pin::Pin::new(join).poll(&mut cx) {
                Poll::Pending => ExitObservation::pending(FinishWatch::Notify(self.event.clone())),
                Poll::Ready(result) => {
                    result.expect("actual grouped task exit");
                    self.join = None;
                    self.joined.store(true, Ordering::Release);
                    ExitObservation::exited()
                }
            }
        }
    }
    impl SourceKernel for GatedGrouped {
        fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
            Ok(StepResult::new(None, NextStep::Finished, 0))
        }
    }
    impl GroupedUnpivotKernel for GatedGrouped {
        fn visit_targets(
            &self,
            _: &mut dyn FnMut(u32) -> ExecutionResult<()>,
        ) -> ExecutionResult<()> {
            Ok(())
        }
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .build()
        .unwrap();
    let (factory, state, _) = composite_fixture(1, 1, 8);
    let failures = state.error_state();
    let mut operator = factory.create_operator(1, 0);
    install_composite_construction(
        &mut operator,
        &state,
        LayoutProbe::new("actual table finish exit construction"),
    );
    operator.prepare().unwrap();
    operator.bind_runtime_state(&state).unwrap();
    let begin = Arc::new(AtomicUsize::new(0));
    let close = Arc::new(AtomicUsize::new(0));
    let cleanup = finish_contract(FinishContractSite::Binding, "actual child cleanup error");
    operator
        .kernel_for_test_mut()
        .install_aggregate(Box::new(Transform::hydrating(CleanupAggregate {
            failure: cleanup,
            begins: begin.clone(),
            closes: close.clone(),
        })))
        .unwrap();
    let gate = Release(Arc::new(tokio::sync::Semaphore::new(0)));
    let task_gate = gate.0.clone();
    let drops = Arc::new(AtomicUsize::new(0));
    let resource = Arc::new(Resource {
        data: vec![5, 8, 13],
        drops: drops.clone(),
    });
    let weak = Arc::downgrade(&resource);
    let event = Arc::new(Observable::new());
    let joined = Arc::new(AtomicBool::new(false));
    let grouped_begins = Arc::new(AtomicUsize::new(0));
    let grouped_closes = Arc::new(AtomicUsize::new(0));
    let grouped = GatedGrouped {
        join: Some(runtime.spawn(async move {
            let original = resource;
            task_gate.acquire().await.unwrap().forget();
            assert_eq!(original.data, [5, 8, 13]);
        })),
        event: event.clone(),
        joined: joined.clone(),
        begins: grouped_begins.clone(),
        closes: grouped_closes.clone(),
    };
    operator
        .kernel_for_test_mut()
        .install_grouped_unpivot(grouped, failures.clone());
    operator.begin_exit().unwrap();
    assert_eq!(begin.load(Ordering::SeqCst), 1);
    assert_eq!(
        grouped_begins.load(Ordering::SeqCst),
        1,
        "aggregate cleanup error cannot skip grouped sibling"
    );
    let mut observations = Vec::new();
    operator.visit_exits(&mut |observation| observations.push(observation));
    assert!(
        observations
            .iter()
            .any(|observation| matches!(observation.progress, ExitProgress::Pending(_)))
    );
    assert!(
        observations
            .iter()
            .all(|observation| observation.failure.is_none())
    );
    assert!(failures.error().is_none());
    assert_eq!(weak.upgrade().unwrap().data, [5, 8, 13]);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    assert!(!joined.load(Ordering::Acquire));
    gate.0.add_permits(1);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let mut pending = false;
        operator.visit_exits(&mut |observation| {
            assert!(observation.failure.is_none());
            pending |= !matches!(observation.progress, ExitProgress::Exited);
        });
        if !pending {
            break;
        }
        assert!(Instant::now() < deadline, "actual grouped join must exit");
        std::thread::yield_now();
    }
    assert!(joined.load(Ordering::Acquire));
    assert!(weak.upgrade().is_none());
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    operator.close().unwrap();
    operator.close().unwrap();
    operator.begin_exit().unwrap();
    assert_eq!(begin.load(Ordering::SeqCst), 1);
    assert_eq!(close.load(Ordering::SeqCst), 1);
    assert_eq!(grouped_begins.load(Ordering::SeqCst), 1);
    assert_eq!(grouped_closes.load(Ordering::SeqCst), 1);
    assert!(
        failures.error().is_none(),
        "cleanup never enters original Runtime originating error"
    );
}
/// Real physical binding / package / compiler author. This contains no
/// aggregate or expression calculator, and no erased execution registry.
mod compiled_fixture {
    use super::*;
    use crate::exec::operators::table_writer::tests::adapter;
    use arrow::array::{MapArray, StructArray};
    use novarocks_connector_api::connector::write_stack::{
        root_write_result_schema, writer_output_schema,
    };
    use novarocks_connector_api::{
        ConnectorWriteRecipeCompiler, PureConnectorManifestEntry, PureConnectorProgramCatalog,
        PureConnectorProgramDefinition,
    };
    use novarocks_connector_types::{
        ConnectorCodecCategory, ConnectorEncodedPayload, ConnectorEnvelopeHeader,
        ConnectorWriteFieldBinding, ConnectorWriteFieldToken, ConnectorWriteInputShape,
        ConnectorWriteRecipeDraft, PureConnectorCompileError,
    };
    use novarocks_expression_types::RootScope;
    use novarocks_expression_types::{BoundFunction, PhysicalCallRequest};
    use novarocks_functions::{
        AggregateStateFormatIdentity, ConstantValidation, EngineFunctionCatalogBuilder,
        FunctionBindingRequest, FunctionId, FunctionKind, FunctionOverloadId, FunctionResultType,
        InstalledPureKernel, PureEngineFunctionCatalog, PureImplementationDeclaration,
        PureImplementationId, PureKernelAbi,
    };
    use novarocks_local_compiler::{
        LocalCompileOptions, compile_fragment, validate_fragment_connectors,
    };
    use novarocks_local_program::{KernelAbiVersion, LocalProgram};
    use novarocks_physical_plan::{
        AggregateBinding, AggregatePhase, ConstantPool, ConstantPoolId, ConstantReference,
        Distribution, Edge, EdgeDestination, EdgeId, EdgeKind, EdgePartitioning, EdgeSource,
        FragmentId, FragmentPackageAdmission, FragmentSink, FrozenFragmentPruning, NodeId,
        NodeKind, OutputPort, PhysicalCallSite, PhysicalNode, PhysicalPlan, PhysicalProperties,
        PipelineDopDomain, PlanLimits, PlanVersionId, PropertyProofProjectionLimits,
        ROOT_WRITE_RESULT_SCHEMA_REVISION, ResultField, ResultPort, RowMultiplicity,
        SetOperationKind, StaticFunctionArgument, UnpivotConstant, ValueOrigin,
        WRITER_MULTIPLEX_SCHEMA_REVISION, WriterAggregateCall, WriterDerivedKind, WriterFinishSpec,
        WriterGroupedUnpivotMapping, WriterGroupedUnpivotSpec, WriterRelationField,
        WriterRelationFieldRole, WriterRelationSchema, WriterTarget, WriterTargetField,
        extract_fragment_packages,
    };
    use novarocks_scalar_types::{
        CompileControlError, CompilePhase, EvaluationDemand, FunctionValueType, PureCompileControl,
        SemanticParameters,
    };
    use std::collections::BTreeMap;
    use std::num::NonZeroUsize;
    const LIST_POOL: ConstantPoolId = ConstantPoolId::new(1);
    const MAP_POOL: ConstantPoolId = ConstantPoolId::new(2);
    const BLOB_TYPE: &str = "test/blob-v1";
    pub(super) struct FixtureControl;
    impl PureCompileControl for FixtureControl {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            Ok(())
        }
    }
    fn ty(data_type: DataType, nullable: bool) -> FunctionValueType {
        FunctionValueType::new(data_type, nullable)
    }
    fn property(distribution: Distribution) -> PhysicalProperties {
        PhysicalProperties {
            distribution,
            row_multiplicity: RowMultiplicity::SingleCopy,
            ordering: Box::default(),
        }
    }
    fn dop() -> PipelineDopDomain {
        PipelineDopDomain {
            min: 1,
            max: 1,
            requires_power_of_two: false,
        }
    }
    fn catalog() -> PureEngineFunctionCatalog {
        let actual = crate::test_catalogue::metadata(&[&crate::test_catalogue::AggregateFunctions]);
        let mut builder = EngineFunctionCatalogBuilder::new();
        builder
            .register(
                actual
                    .definition("any_value", FunctionKind::Aggregate)
                    .unwrap()
                    .clone(),
            )
            .unwrap();
        builder
            .seal_pure([InstalledPureKernel {
                function: FunctionId::try_new("builtin.aggregate/any_value/v1").unwrap(),
                kind: FunctionKind::Aggregate,
                implementation: PureImplementationDeclaration {
                    overload: FunctionOverloadId::try_new(
                        "builtin.aggregate/any_value/(any)->derived",
                    )
                    .unwrap(),
                    implementation: PureImplementationId::try_new(
                        "builtin.aggregate/any_value/selected-v1",
                    )
                    .unwrap(),
                    abi: PureKernelAbi::AggregateV1,
                },
                aggregate_state_format: Some(
                    AggregateStateFormatIdentity::try_new("novarocks/any_value/state-v1").unwrap(),
                ),
            }])
            .unwrap()
    }
    fn draft(channels: usize) -> ConnectorWriteRecipeDraft {
        let binding = adapter().binding().clone();
        let payload = ConnectorEncodedPayload::new(
            ConnectorEnvelopeHeader::new(
                binding.connector_name().clone(),
                binding.catalog_handle().clone(),
                ConnectorCodecCategory::WriteHandle,
            ),
            bytes::Bytes::from_static(b"finish-test-writer-handle"),
        );
        ConnectorWriteRecipeDraft::try_new(
            binding,
            payload,
            ConnectorWriteInputShape::Data {
                fields: (0..channels)
                    .map(|ordinal| {
                        ConnectorWriteFieldBinding::try_new_typed(
                            ConnectorWriteFieldToken::from_bytes({
                                let mut bytes = [0u8; 32];
                                bytes[..8].copy_from_slice(&(ordinal as u64 + 1).to_le_bytes());
                                bytes
                            }),
                            Field::new(format!("source_{ordinal}"), DataType::Binary, true),
                            ty(DataType::Binary, true),
                        )
                        .unwrap()
                    })
                    .collect(),
            },
        )
        .unwrap()
    }
    struct KeepDraft;
    impl ConnectorWriteRecipeCompiler for KeepDraft {
        type Error = ConnectorError;
        fn compile_private(
            &self,
            draft: &ConnectorWriteRecipeDraft,
            _: &dyn PureCompileControl,
        ) -> Result<ConnectorWriteRecipeDraft, PureConnectorCompileError<ConnectorError>> {
            Ok(draft.clone())
        }
    }
    fn relation_fields(
        builder: &mut crate::exec::operators::family_fixture::constant_sources::FragmentBuilder,
        owner: NodeId,
        root: bool,
    ) -> Box<[WriterRelationField]> {
        let schema = if root {
            root_write_result_schema()
        } else {
            writer_output_schema()
        };
        schema
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| {
                let (role, kind) = match index {
                    0 => (
                        WriterRelationFieldRole::Kind,
                        WriterDerivedKind::RelationKind,
                    ),
                    1 => (
                        WriterRelationFieldRole::TargetOrdinal,
                        WriterDerivedKind::WriteTargetOrdinal,
                    ),
                    2 => (
                        WriterRelationFieldRole::RowCount,
                        WriterDerivedKind::AffectedRows,
                    ),
                    3 => (
                        WriterRelationFieldRole::CommitFragment,
                        WriterDerivedKind::CommitFragment,
                    ),
                    _ => (
                        WriterRelationFieldRole::Auxiliary,
                        WriterDerivedKind::RelationAuxiliary,
                    ),
                };
                let ty = ty(field.data_type().clone(), field.is_nullable());
                let value = builder
                    .add_value(
                        ty.clone(),
                        ValueOrigin::WriterDerived {
                            writer_node: owner,
                            kind,
                        },
                    )
                    .unwrap();
                WriterRelationField {
                    value,
                    name: field.name().as_str().into(),
                    ty,
                    role,
                }
            })
            .collect()
    }

    fn any_value_binding(
        catalog: &PureEngineFunctionCatalog,
        input: &FunctionValueType,
        phase: AggregatePhase,
    ) -> AggregateBinding {
        let arguments = [StaticFunctionArgument::Value {
            value_type: input.clone(),
            constant: None,
        }];
        let bound = catalog
            .metadata()
            .resolve_bound_trusted(
                "any_value",
                FunctionKind::Aggregate,
                FunctionBindingRequest {
                    arguments: &arguments,
                    logical_argument_count: 1,
                    expected_result_type: None,
                },
                &FixtureControl,
            )
            .unwrap();
        let aggregate = bound.selected.aggregate.clone().unwrap();
        let FunctionResultType::Scalar(result_type) = bound.selected.result_type.clone() else {
            panic!("any_value returns one scalar")
        };
        AggregateBinding {
            function: BoundFunction {
                legacy_metadata: None,
                function_id: bound.function_id,
                overload: bound.selected.overload.clone(),
                kind: FunctionKind::Aggregate,
                argument_types: bound.selected.argument_types.clone(),
                result_type,
            },
            phase,
            logical_argument_count: 1,
            merge_state: Some(novarocks_physical_plan::AggregateMergeBinding {
                state_interpretation: None,
                state_argument_contract: aggregate.state_argument_contract,
                intermediate_type: aggregate.intermediate_type,
                state_format: aggregate.state_format,
            }),
        }
    }

    fn any_value_request(binding: &AggregateBinding) -> PhysicalCallRequest {
        let [novarocks_scalar_types::FunctionArgumentType::Value(input)] =
            binding.function.argument_types.as_ref()
        else {
            panic!("any_value has one value argument")
        };
        PhysicalCallRequest {
            json_path: None,
            arguments: Box::from([StaticFunctionArgument::Value {
                value_type: input.clone(),
                constant: None,
            }]),
            logical_argument_count: 1,
            expected_result_type: None,
        }
    }

    fn constants() -> ConstantValidation {
        const MAX_FIXTURE_ROWS: u64 = 4096;
        novarocks_functions::ConstantValidation::bounded(novarocks_functions::ConstantPolicy {
            max_rows: MAX_FIXTURE_ROWS,
            max_array_nodes: 128,
            // List CV admission conservatively bounds each selected row
            // by the entire child extent, not by this fixture's offsets.
            // Cover the declared 4096-row parent/child envelope, including
            // the unchanged 1001-channel streaming/lifetime stimulus.
            max_logical_elements: MAX_FIXTURE_ROWS * (MAX_FIXTURE_ROWS + 1),
            max_retained_buffer_bytes: 1 << 20,
            max_type_depth: 64,
            max_type_nodes: 4096,
            max_dictionary_depth: 64,
            max_metadata_bytes: 1 << 20,
            max_library_validation_work: 1 << 20,
            max_library_validation_bytes: 1 << 20,
        })
    }

    fn pools(count: usize) -> [(ConstantPoolId, ConstantPool); 2] {
        let root = root_write_result_schema();
        let list_type = ty(
            root.field(ROOT_WRITE_RESULT_INPUT_FIELDS_INDEX)
                .data_type()
                .clone(),
            false,
        );
        let DataType::List(item) = &list_type.data_type() else {
            unreachable!()
        };
        let raw = ListArray::from_iter_primitive::<arrow::datatypes::Int32Type, _, _>(
            (1..=count).map(|id| Some(vec![Some(i32::try_from(id).unwrap())])),
        );
        let lists = ListArray::try_new(
            Arc::clone(item),
            raw.offsets().clone(),
            raw.values().clone(),
            None,
        )
        .unwrap()
        .to_data();
        let list = ConstantPool::try_new(
            Arc::new(list_type.try_to_field("input_fields").unwrap()),
            list_type,
            lists,
            constants(),
            CompilePhase::Validate,
            &FixtureControl,
        )
        .unwrap();
        let map_type = ty(
            root.field(ROOT_WRITE_RESULT_PROPERTIES_INDEX)
                .data_type()
                .clone(),
            false,
        );
        let DataType::Map(entries, sorted) = &map_type.data_type() else {
            unreachable!()
        };
        let DataType::Struct(fields) = entries.data_type() else {
            unreachable!()
        };
        let children = StructArray::try_new(
            fields.clone(),
            vec![
                Arc::new(StringArray::from(Vec::<&str>::new())) as ArrayRef,
                Arc::new(StringArray::from(Vec::<&str>::new())),
            ],
            None,
        )
        .unwrap();
        let empty =
            ListArray::from_iter_primitive::<arrow::datatypes::Int32Type, _, _>([Some(Vec::<
                Option<i32>,
            >::new(
            ))]);
        let maps = MapArray::try_new(
            Arc::clone(entries),
            empty.offsets().clone(),
            children,
            None,
            *sorted,
        )
        .unwrap()
        .to_data();
        let map = ConstantPool::try_new(
            Arc::new(map_type.try_to_field("properties").unwrap()),
            map_type,
            maps,
            constants(),
            CompilePhase::Validate,
            &FixtureControl,
        )
        .unwrap();
        [(LIST_POOL, list), (MAP_POOL, map)]
    }

    fn with_requests<'a>(
        fragment: crate::exec::operators::family_fixture::constant_sources::Fragment,
        sites: impl Iterator<Item = (PhysicalCallSite, &'a AggregateBinding)>,
        catalog: &PureEngineFunctionCatalog,
        parameters: &SemanticParameters,
    ) -> crate::exec::operators::family_fixture::constant_sources::Fragment {
        let (fragment, constants) = fragment.into_parts();
        let mut entries = fragment
            .call_requests()
            .entries()
            .iter()
            .map(|(site, request)| (*site, request.clone()))
            .collect::<Vec<_>>();
        for (site, binding) in sites {
            entries.push((site, any_value_request(binding)));
        }
        let fragment = fragment
            .with_call_requests_observed(entries, &FixtureControl)
            .unwrap();
        let frozen = crate::exec::operators::family_fixture::freeze_materialized_writer_calls(
            &fragment,
            catalog,
            parameters,
            novarocks_scalar_types::DecimalOverflowPolicy::ReportError,
            &FixtureControl,
        );
        let fragment = fragment
            .with_frozen_calls_observed(frozen, &FixtureControl)
            .unwrap();
        crate::exec::operators::family_fixture::constant_sources::Fragment::from_parts(
            fragment, constants,
        )
    }

    fn plan(
        target_count: usize,
        channel_count: usize,
        max_output_rows: usize,
        first_target: usize,
    ) -> (
        PhysicalPlan,
        BTreeMap<WriteTargetOrdinal, ConnectorWriteRecipeDraft>,
    ) {
        let fixture_sources =
            crate::exec::operators::family_fixture::constant_sources::Sources::new();

        assert!(target_count > 0 && channel_count > 0);
        let catalog = catalog();
        let parameters = SemanticParameters::try_new([]).unwrap();
        let mut plan = crate::exec::operators::family_fixture::constant_sources::PlanBuilder::new(
            PlanVersionId::try_new([29; 16]).unwrap(),
            &fixture_sources,
        )
        .with_semantic_parameters(parameters.clone());
        let mut consumer =
            crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
                FragmentId::new(target_count as u32 + 1),
                &fixture_sources,
            );
        let mut receivers = Vec::new();
        let mut received_fields = Vec::<Box<[WriterRelationField]>>::new();
        let mut drafts = BTreeMap::new();
        for local_index in 0..target_count {
            let target_index = first_target + local_index;
            let ordinal = target(target_index as u32);
            let edge = EdgeId::new(local_index as u32 + 1);
            let fragment_id = FragmentId::new(local_index as u32 + 1);
            let mut producer =
                crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
                    fragment_id,
                    &fixture_sources,
                );
            let source = producer.reserve_node_id().unwrap();
            let input = (0..channel_count)
                .map(|output_ordinal| {
                    producer
                        .add_value(
                            ty(DataType::Binary, true),
                            ValueOrigin::NodeOutput {
                                node: source,
                                output_ordinal: output_ordinal as u32,
                            },
                        )
                        .unwrap()
                })
                .collect::<Vec<_>>();
            producer
                .insert_node_unchecked(PhysicalNode {
                    expressions: None,
                    id: source,
                    inputs: Box::default(),
                    required_inputs: Box::default(),
                    output_properties: property(Distribution::Singleton),
                    output: OutputPort {
                        node: source,
                        columns: input.clone().into_boxed_slice(),
                    },
                    kind: NodeKind::Values {
                        rows: Box::default(),
                    },
                })
                .unwrap();
            let writer = producer.reserve_node_id().unwrap();
            let mut fields = relation_fields(&mut producer, writer, false).into_vec();
            for channel in 0..channel_count {
                let value = producer
                    .add_value(
                        ty(DataType::Binary, true),
                        ValueOrigin::WriterDerived {
                            writer_node: writer,
                            kind: WriterDerivedKind::RelationAuxiliary,
                        },
                    )
                    .unwrap();
                fields.push(WriterRelationField {
                    value,
                    name: format!("partial_{channel}").into(),
                    ty: ty(DataType::Binary, true),
                    role: WriterRelationFieldRole::Auxiliary,
                });
            }
            let phase = AggregatePhase::Partial;
            let partial = (0..channel_count)
                .map(|channel| WriterAggregateCall {
                    input: input[channel],
                    binding: any_value_binding(&catalog, &ty(DataType::Binary, true), phase),
                    output: fields[4 + channel].value,
                })
                .collect::<Box<[_]>>();
            let recipe = draft(channel_count);
            let projected_target_fields_0: Box<[novarocks_physical_plan::WriterTargetField]> =
                recipe
                    .input()
                    .fields_iter()
                    .zip(&input)
                    .map(|(binding, value)| WriterTargetField {
                        storage_type: None,
                        projected: producer
                            .add_value(
                                binding
                                    .execution_type()
                                    .expect("typed connector input")
                                    .clone(),
                                novarocks_physical_plan::ValueOrigin::WriterDerived {
                                    writer_node: writer,
                                    kind:
                                        novarocks_physical_plan::WriterDerivedKind::ProjectedInput,
                                },
                            )
                            .unwrap(),
                        provider_name: binding.field().name().clone().into(),
                        token: binding.token(),
                        input: *value,
                        ty: binding
                            .execution_type()
                            .expect("typed connector input")
                            .clone(),
                        hidden: false,
                    })
                    .collect();
            let partial = partial
                .iter()
                .cloned()
                .map(|mut call| {
                    call.input = projected_target_fields_0
                        .iter()
                        .find(|field| field.input == call.input)
                        .expect("fixture aggregate reads a projected field")
                        .projected;
                    call
                })
                .collect::<Box<[_]>>();
            producer
                .insert_node_unchecked(PhysicalNode {
                    expressions: None,
                    id: writer,
                    inputs: Box::from([source]),
                    required_inputs: Box::from([property(Distribution::Singleton)]),
                    output_properties: property(Distribution::Unconstrained),
                    output: OutputPort {
                        node: writer,
                        columns: fields.iter().map(|field| field.value).collect(),
                    },
                    kind: NodeKind::TableWriter {
                        target: WriterTarget {
                            handle: recipe.payload().clone(),
                            write_target_ordinal: ordinal,
                            input: input.clone().into_boxed_slice(),
                            required_distribution: Distribution::Singleton,
                            target_fields: projected_target_fields_0,
                            output_schema: WriterRelationSchema {
                                revision: WRITER_MULTIPLEX_SCHEMA_REVISION,
                                fields: fields.clone().into_boxed_slice(),
                            },
                            partial_aggregates: partial.clone(),
                        },
                    },
                })
                .unwrap();
            crate::exec::operators::family_fixture::seal_no_call_units(&mut producer);
            let fragment = with_requests(
                producer
                    .finish_structure(
                        writer,
                        FragmentSink::Stream { edge },
                        dop(),
                        PlanLimits::FROZEN,
                        &FixtureControl,
                        novarocks_physical_plan::StagePlacementPolicy::Singleton,
                    )
                    .unwrap(),
                partial.iter().enumerate().map(|(call, item)| {
                    (
                        PhysicalCallSite::WriterPartial {
                            node: writer,
                            call: call as u32,
                        },
                        &item.binding,
                    )
                }),
                &catalog,
                &parameters,
            );
            plan.add_fragment(fragment).unwrap();
            drafts.insert(ordinal, recipe);
            let exchange = consumer.reserve_node_id().unwrap();
            let imported = fields
                .iter()
                .map(|field| {
                    let value = consumer
                        .add_value(
                            field.ty.clone(),
                            ValueOrigin::ExchangeImport {
                                edge,
                                source_value: field.value,
                            },
                        )
                        .unwrap();
                    WriterRelationField {
                        value,
                        name: field.name.clone(),
                        ty: field.ty.clone(),
                        role: field.role,
                    }
                })
                .collect::<Box<[_]>>();
            let mapping = fields
                .iter()
                .zip(&imported)
                .map(|(source, destination)| (source.value, destination.value))
                .collect::<Box<[_]>>();
            consumer
                .insert_node_unchecked(PhysicalNode {
                    expressions: None,
                    id: exchange,
                    inputs: Box::default(),
                    required_inputs: Box::default(),
                    output_properties: property(Distribution::Singleton),
                    output: OutputPort {
                        node: exchange,
                        columns: imported.iter().map(|field| field.value).collect(),
                    },
                    kind: NodeKind::ExchangeSource {
                        edge,
                        imports: mapping.clone(),
                    },
                })
                .unwrap();
            plan.add_edge(Edge {
                role: novarocks_physical_plan::OutputRole::WriterResults,
                delivery: novarocks_physical_plan::DeliveryRequirement::MustDrain,
                id: edge,
                kind: EdgeKind::Stream,
                source: EdgeSource {
                    port: novarocks_physical_plan::FragmentOutputPort::Root,
                    fragment: fragment_id,
                    projection: fields.iter().map(|field| field.value).collect(),
                },
                destination: EdgeDestination {
                    fragment: consumer.id(),
                    node: exchange,
                    receive_mapping: mapping,
                },
                partitioning: EdgePartitioning {
                    source: Distribution::Singleton,
                    source_multiplicity: RowMultiplicity::SingleCopy,
                    destination: Distribution::Singleton,
                    destination_multiplicity: RowMultiplicity::SingleCopy,
                    routing_only: Box::default(),
                },
            })
            .unwrap();
            receivers.push(exchange);
            received_fields.push(imported);
        }
        let (input_node, input_fields) = if target_count == 1 {
            (receivers[0], received_fields.remove(0))
        } else {
            let union = consumer.reserve_node_id().unwrap();
            let fields = received_fields[0]
                .iter()
                .enumerate()
                .map(|(output_ordinal, field)| {
                    let value = consumer
                        .add_value(
                            field.ty.clone(),
                            ValueOrigin::NodeOutput {
                                node: union,
                                output_ordinal: output_ordinal as u32,
                            },
                        )
                        .unwrap();
                    WriterRelationField {
                        value,
                        name: field.name.clone(),
                        ty: field.ty.clone(),
                        role: field.role,
                    }
                })
                .collect::<Box<[_]>>();
            consumer
                .insert_node_unchecked(PhysicalNode {
                    expressions: None,
                    id: union,
                    inputs: receivers.into_boxed_slice(),
                    required_inputs: (0..target_count)
                        .map(|_| property(Distribution::Singleton))
                        .collect(),
                    output_properties: property(Distribution::Singleton),
                    output: OutputPort {
                        node: union,
                        columns: fields.iter().map(|field| field.value).collect(),
                    },
                    kind: NodeKind::SetOp {
                        kind: SetOperationKind::UnionAll,
                        input_mappings: received_fields
                            .iter()
                            .map(|fields| {
                                fields.iter().map(|field| field.value).collect::<Box<[_]>>()
                            })
                            .collect(),
                    },
                })
                .unwrap();
            (union, fields)
        };
        let finish = consumer.reserve_node_id().unwrap();
        let outputs = relation_fields(&mut consumer, finish, true);
        let phase = AggregatePhase::Final;
        let finals = (0..channel_count)
            .map(|channel| {
                let binding = any_value_binding(&catalog, &ty(DataType::Binary, true), phase);
                let output = consumer
                    .add_value(
                        binding.function.result_type.clone(),
                        ValueOrigin::WriterDerived {
                            writer_node: finish,
                            kind: WriterDerivedKind::RelationAuxiliary,
                        },
                    )
                    .unwrap();
                WriterAggregateCall {
                    input: input_fields[4 + channel].value,
                    binding,
                    output,
                }
            })
            .collect::<Box<[_]>>();
        let grouping_output = consumer
            .add_value(
                ty(DataType::Int32, false),
                ValueOrigin::WriterDerived {
                    writer_node: finish,
                    kind: WriterDerivedKind::GroupingKey,
                },
            )
            .unwrap();
        let mut mappings = Vec::new();
        for target_index in first_target..first_target + target_count {
            for channel in 0..channel_count {
                let blob = consumer.constant(
                    finish,
                    ty(DataType::Utf8, false),
                    crate::exec::operators::family_fixture::constant_sources::utf8(
                        BLOB_TYPE.into(),
                    ),
                );
                let blob = consumer
                    .unit(finish)
                    .unwrap()
                    .root(blob, EvaluationDemand::Value, RootScope::Port(0))
                    .unwrap();
                mappings.push(WriterGroupedUnpivotMapping {
                    write_target_ordinal: target(target_index as u32),
                    input: finals[channel].output,
                    constants: Box::from([
                        UnpivotConstant::Int32List(ConstantReference {
                            pool: LIST_POOL,
                            ordinal: (target_index * channel_count + channel) as u32,
                        }),
                        UnpivotConstant::Scalar(blob),
                        UnpivotConstant::Utf8Map(ConstantReference {
                            pool: MAP_POOL,
                            ordinal: 0,
                        }),
                    ]),
                });
            }
        }
        let ordinals = (first_target..first_target + target_count)
            .map(|index| target(index as u32))
            .collect::<Box<[_]>>();
        let grouping_input = input_fields[1].value;
        consumer
            .insert_node_unchecked(PhysicalNode {
                expressions: None,
                id: finish,
                inputs: Box::from([input_node]),
                required_inputs: Box::from([property(Distribution::Singleton)]),
                output_properties: property(Distribution::Singleton),
                output: OutputPort {
                    node: finish,
                    columns: outputs.iter().map(|field| field.value).collect(),
                },
                kind: NodeKind::TableFinish(WriterFinishSpec {
                    count_mode: novarocks_physical_plan::FinishCountMode::WriterReported,
                    inputs: novarocks_physical_plan::FinishInputs {
                        writer_results: 0,
                        summaries: Default::default(),
                    },
                    summaries: Default::default(),
                    expected_target_ordinals: ordinals.clone(),
                    input_schema: WriterRelationSchema {
                        revision: WRITER_MULTIPLEX_SCHEMA_REVISION,
                        fields: input_fields,
                    },
                    output_schema: WriterRelationSchema {
                        revision: ROOT_WRITE_RESULT_SCHEMA_REVISION,
                        fields: outputs.clone(),
                    },
                    final_aggregates: finals.clone(),
                    grouped_unpivot: Some(WriterGroupedUnpivotSpec {
                        statistics_target_ordinals: ordinals,
                        grouping_input,
                        grouping_output,
                        passthrough_output: outputs[1].value,
                        value_output: outputs[ROOT_WRITE_RESULT_BODY_INDEX].value,
                        literal_outputs: Box::from([
                            outputs[ROOT_WRITE_RESULT_INPUT_FIELDS_INDEX].value,
                            outputs[ROOT_WRITE_RESULT_BLOB_TYPE_INDEX].value,
                            outputs[ROOT_WRITE_RESULT_PROPERTIES_INDEX].value,
                        ]),
                        mappings: mappings.into_boxed_slice(),
                        max_output_rows: u64::try_from(max_output_rows)
                            .expect("fixture output row limit fits the frozen u64 contract"),
                        max_output_bytes: 32 * 1024 * 1024,
                    }),
                }),
            })
            .unwrap();
        crate::exec::operators::family_fixture::seal_no_call_units(&mut consumer);
        let consumer = with_requests(
            consumer
                .finish_structure(
                    finish,
                    FragmentSink::Result,
                    dop(),
                    PlanLimits::FROZEN,
                    &FixtureControl,
                    novarocks_physical_plan::StagePlacementPolicy::Singleton,
                )
                .unwrap(),
            finals.iter().enumerate().map(|(call, item)| {
                (
                    PhysicalCallSite::WriterFinal {
                        node: finish,
                        call: call as u32,
                    },
                    &item.binding,
                )
            }),
            &catalog,
            &parameters,
        );
        let consumer_id = consumer.id();
        plan.add_fragment(consumer).unwrap();
        for (id, pool) in pools((first_target + target_count) * channel_count) {
            plan.insert_constant_pool(id, pool).unwrap();
        }
        plan.set_result_port(ResultPort {
            fragment: consumer_id,
            output: OutputPort {
                node: finish,
                columns: outputs.iter().map(|field| field.value).collect(),
            },
            fields: outputs
                .iter()
                .map(|field| ResultField {
                    domain: crate::test_result_domain::result_value_domain(&field.ty),
                    name: field.name.clone(),
                    alias: None,
                    value: field.value,
                    ty: field.ty.clone(),
                })
                .collect(),
        })
        .unwrap();
        (
            plan.finish_observed(&FixtureControl)
                .expect("real writer/union/finish plan validates"),
            drafts,
        )
    }
    /// The two-target cases exercise the finish factory component. The
    /// physical compiler deliberately rejects a multi-writer union; this
    /// checked local composition does not claim whole-plan admission.
    pub(super) fn compile(
        target_count: usize,
        channel_count: usize,
        max_output_rows: usize,
    ) -> Arc<LocalProgram> {
        use novarocks_local_program as lp;
        let first = compile_single_target(0, channel_count, max_output_rows);
        if target_count == 1 {
            return first;
        }
        assert_eq!(
            target_count, 2,
            "the retained component cases have two targets"
        );
        // Compile the second ordinal independently, including its original
        // offset constant-pool rows (N+1..2N), through the real codec and
        // LocalCompiler. Neither call nor constant results are calculated
        // by this fixture.
        let second = compile_single_target(1, channel_count, max_output_rows);
        let graph = first.graph();
        let node = graph.root();
        let mut kind = graph.nodes()[node.index()].kind().clone();
        let lp::ProgramNodeKind::TableFinish {
            expected_targets,
            final_aggregates,
            ..
        } = &mut kind
        else {
            panic!("real compiler produces TableFinish")
        };
        let lp::ProgramNodeKind::TableFinish {
            expected_targets: second_targets,
            final_aggregates: second_final,
            ..
        } = second.graph().nodes()[second.graph().root().index()].kind()
        else {
            panic!("real second compiler produces TableFinish")
        };
        assert_eq!(expected_targets.as_slice(), &[target(0)]);
        assert_eq!(second_targets.as_slice(), &[target(1)]);
        assert_eq!(final_aggregates.calls.len(), second_final.calls.len());
        assert_eq!(node, second.graph().root());
        assert_eq!(
            graph.nodes()[node.index()].output_layout().schema(),
            second.graph().nodes()[node.index()]
                .output_layout()
                .schema()
        );
        for call in 0..final_aggregates.calls.len() {
            let site = lp::ProgramCallSite::WriterFinal {
                node,
                call: call as u32,
            };
            let (
                Some(lp::ProgramStateTemplate::Aggregate { kernel: left, .. }),
                Some(lp::ProgramStateTemplate::Aggregate { kernel: right, .. }),
            ) = (first.state_template(site), second.state_template(site))
            else {
                panic!("both actual programs prepare the same final call family")
            };
            assert_eq!(
                left.contract().intermediate_type(),
                right.contract().intermediate_type()
            );
            assert_eq!(left.contract().final_type(), right.contract().final_type());
            assert_eq!(
                left.contract().state_format(),
                right.contract().state_format()
            );
        }
        for (left, right) in final_aggregates.calls.iter().zip(&second_final.calls) {
            assert_eq!(
                left.intermediate_input_slot_id,
                right.intermediate_input_slot_id
            );
            assert_eq!(left.final_output_slot_id, right.final_output_slot_id);
        }
        expected_targets.extend_from_slice(second_targets);
        let unpivot = final_aggregates.unpivot.as_mut().unwrap();
        let other = second_final.unpivot.as_ref().unwrap();
        assert_eq!(unpivot.grouping_input_slot_id, other.grouping_input_slot_id);
        assert_eq!(
            unpivot.grouping_output_slot_id,
            other.grouping_output_slot_id
        );
        assert_eq!(
            unpivot.literal_output_slot_ids,
            other.literal_output_slot_ids
        );
        let original_count = unpivot.mappings.len();
        assert_eq!(original_count, channel_count);
        let mut units = first.units().to_vec();
        let mut imported_units = BTreeMap::new();
        for (channel, source) in other.mappings.iter().enumerate() {
            assert_eq!(source.grouping_key, 1);
            let mut mapping = source.clone();
            assert_eq!(
                mapping.input_value_slot_id,
                unpivot.mappings[channel].input_value_slot_id
            );
            for (constant, value) in mapping.constants.iter_mut().enumerate() {
                let lp::UnpivotConstant::Scalar { expr_id, nullable } = value else {
                    continue;
                };
                let lp::UnpivotConstant::Scalar {
                    expr_id: first_id,
                    nullable: first_nullable,
                } = &unpivot.mappings[channel].constants[constant]
                else {
                    panic!("compiled scalar literal positions agree")
                };
                // Validate both actual BLOB roots before retaining the
                // second source unit at its new real table position.
                // Local definition/use ordinals remain in that unit.
                let left_unit = first.unit(first_id.unit).unwrap();
                let left_root = left_unit.root(first_id.root).unwrap();
                let left = left_unit.definitions().node(left_root.definition).unwrap();
                let right_unit = second.unit(expr_id.unit).unwrap();
                let right_root = right_unit.root(expr_id.root).unwrap();
                let right = right_unit
                    .definitions()
                    .node(right_root.definition)
                    .unwrap();
                assert_eq!(left.value_type(), right.value_type());
                assert_eq!(*nullable, *first_nullable);
                let (
                    novarocks_expression::StaticExprKind::Constant(left_value),
                    novarocks_expression::StaticExprKind::Constant(right_value),
                ) = (left.kind(), right.kind())
                else {
                    panic!("LocalCompiler admits physical literals as checked constants")
                };
                assert!(
                    left_value
                        .equals_observed(right_value, CompilePhase::Validate, &FixtureControl)
                        .unwrap()
                );
                assert_eq!(
                    left_value
                        .try_utf8_borrowed_observed(CompilePhase::Validate, &FixtureControl)
                        .unwrap(),
                    Some(BLOB_TYPE)
                );
                assert_eq!(
                    right_value
                        .try_utf8_borrowed_observed(CompilePhase::Validate, &FixtureControl)
                        .unwrap(),
                    Some(BLOB_TYPE)
                );
                let imported = *imported_units.entry(expr_id.unit).or_insert_with(|| {
                    let id = lp::ProgramUnitId::new(units.len());
                    units.push(Arc::clone(right_unit));
                    id
                });
                *expr_id = lp::ProgramRootRef::new(imported, expr_id.root);
            }
            // Array/map constants retain the values admitted by the second
            // program's actual frozen ConstantReferences without retagging.
            unpivot.mappings.push(mapping);
        }
        let mut nodes = graph.nodes().to_vec();
        let original = &nodes[node.index()];
        nodes[node.index()] = lp::ProgramNode::new_local(
            node,
            original.physical_sources().to_vec(),
            kind,
            original.output_layout().clone(),
        );
        let graph = lp::LocalProgramGraph::try_new_with_sink_for_compile(
            nodes,
            node,
            &units,
            graph.profile(),
            graph.requirements().clone(),
            graph.sink().cloned(),
            &FixtureControl,
        )
        .expect("component graph validates without changing compiler capability");
        let operators = first
            .provenance()
            .operators()
            .values()
            .cloned()
            .collect::<Vec<_>>();
        let sources = operators
            .iter()
            .flat_map(|item| item.sources.iter().copied())
            .collect();
        Arc::new(
            lp::LocalProgram::try_new(
                graph,
                units,
                first
                    .resolved_calls()
                    .calls()
                    .iter()
                    .map(|(&site, call)| (site, call.specialization().clone()))
                    .collect(),
                first
                    .channels()
                    .channels()
                    .iter()
                    .map(|(&site, ty)| (site, ty.clone()))
                    .collect(),
                operators,
                &sources,
                lp::CompiledProgramFacts {
                    input_completion: novarocks_local_program::InputCompletion::MayShortCircuit,
                    writes: first.write_recipes().clone(),
                    exchange_inputs: first.exchange_inputs().clone(),
                    scan_inputs: first.scan_inputs().clone(),
                    aggregates: first.aggregates().clone(),
                },
                &FixtureControl,
            )
            .expect("factory component retains checked call, type, source and binding owners"),
        )
    }
    fn compile_single_target(
        first_target: usize,
        channel_count: usize,
        max_output_rows: usize,
    ) -> Arc<LocalProgram> {
        let catalog = catalog();
        let target_count = 1;
        let (plan, drafts) = plan(target_count, channel_count, max_output_rows, first_target);
        let mut pruning = BTreeMap::new();
        let mut admissions = BTreeMap::new();
        for &id in plan.fragments().keys() {
            pruning.insert(
                id,
                FrozenFragmentPruning::try_new(id, vec![], &FixtureControl).unwrap(),
            );
            admissions.insert(
                id,
                FragmentPackageAdmission {
                    plan_limits: PlanLimits::FROZEN,
                    source_retained_bytes: 64 * 1024 * 1024,
                    property_projection_limits: PropertyProofProjectionLimits {
                        max_request_bytes: 16 * 1024 * 1024,
                        max_coexisting_bytes: 256 * 1024 * 1024,
                        max_projection_work: 16 * 1024 * 1024,
                    },
                },
            );
        }
        let mut packages = extract_fragment_packages(
            &plan,
            &BTreeMap::new(),
            &drafts,
            &pruning,
            &admissions,
            &FixtureControl,
        )
        .unwrap();
        let connector = adapter().binding().connector_name().clone();
        let connectors = PureConnectorProgramCatalog::try_new(
            &[PureConnectorManifestEntry::new(
                connector.clone(),
                false,
                true,
            )],
            vec![PureConnectorProgramDefinition::new(
                connector,
                None,
                Some(Arc::new(KeepDraft)
                    as Arc<
                        dyn ConnectorWriteRecipeCompiler<Error = ConnectorError>,
                    >),
            )],
            &FixtureControl,
        )
        .unwrap();
        let package = Arc::new(
            packages
                .remove(&FragmentId::new(target_count as u32 + 1))
                .unwrap(),
        );
        let validated =
            validate_fragment_connectors(package, &connectors, &FixtureControl).unwrap();
        Arc::new(
            compile_fragment(
                validated,
                &catalog,
                LocalCompileOptions {
                    pipeline_dop: NonZeroUsize::new(1).unwrap(),
                    root_sink_dop: Some(NonZeroUsize::new(1).unwrap()),
                    kernel_abi: KernelAbiVersion::CURRENT,
                    constants: constants(),
                },
                &FixtureControl,
            )
            .expect("actual local compiler accepts frozen any_value writer statistics"),
        )
    }
}
fn prepare_logical_finish(operator: &mut dyn Operator, state: &RuntimeState) {
    install_composite_construction(operator, state, LayoutProbe::new("logical finish creator"));
    operator.bind_runtime_state(state).unwrap();
    operator.prepare().unwrap();
}
#[test]
fn typed_finish_cannot_replace_one_kinds_missing_source_with_another_complete_kind() {
    use crate::exec::operators::{
        logical_change_summary::tests::IngressFixture, setop::union_all_shared::UnionAllSharedState,
    };
    use novarocks_result_types::{PerKind, SummaryKind, SummaryValue};
    for missing in SummaryKind::ALL {
        let state = IngressFixture::task_state(&RuntimeState::default());
        let writers = UnionAllSharedState::new_with_limits(1, 901, 1, 1);
        writers
            .push_chunk(writer_rows(vec![row_count_row(0, 0)]))
            .unwrap();
        writers.producer_finished();
        let counts = IngressFixture::new(1, &state);
        let verification = IngressFixture::new_kind(1, &state, SummaryKind::DeleteVerification);
        let factory = factory(1).with_logical_input(
            writers,
            PerKind {
                write_counts: Some(counts.input()),
                delete_verification: Some(verification.input()),
            },
        );
        let mut source = factory.create(1, 0);
        prepare_logical_finish(source.as_mut(), &state);
        for (kind, input) in [
            (SummaryKind::WriteCounts, &counts),
            (SummaryKind::DeleteVerification, &verification),
        ] {
            input.send_value(
                0,
                1,
                (kind != missing).then_some(SummaryValue::zero(kind)),
                true,
            );
        }
        let mut failure = None;
        for _ in 0..100 {
            match source.drive_for_test(&state) {
                Ok(step) => assert!(
                    step.output.is_none(),
                    "incomplete typed coverage never emits a Root record"
                ),
                Err(error) => {
                    failure = Some(error);
                    break;
                }
            }
        }
        assert!(
            failure
                .expect("normal End with missing source must fail")
                .to_string()
                .contains(&missing.to_string())
        );
        source.cancel();
        source.close().unwrap();
    }
}
#[test]
fn typed_finish_waits_for_every_kind_end_and_emits_exact_verification_after_row_count() {
    use crate::exec::operators::{
        logical_change_summary::tests::IngressFixture, setop::union_all_shared::UnionAllSharedState,
    };
    use crate::exec::pipeline::driver_step::{DriverTurn, WorkPages};
    use novarocks_connector_api::connector::{ENGINE_OUTPUT_POLICY, ScanOutputPolicy};
    use novarocks_result_types::{
        DeleteVerificationCounts, LogicalChangeCounts, PerKind, SummaryKind, SummaryValue,
    };
    use std::num::{NonZeroU32, NonZeroU64};

    let pages = WorkPages::new(ScanOutputPolicy {
        max_rows: NonZeroU32::MIN,
        ..ENGINE_OUTPUT_POLICY
    });
    for with_counts in [false, true] {
        let state = IngressFixture::task_state(&RuntimeState::default());
        let writers = UnionAllSharedState::new_with_limits(1, 901, 1, 1);
        writers
            .push_chunk(writer_rows(vec![row_count_row(0, 5)]))
            .unwrap();
        writers.producer_finished();
        let counts = with_counts.then(|| IngressFixture::new(1, &state));
        let verification = IngressFixture::new_kind(1, &state, SummaryKind::DeleteVerification);
        let expected = DeleteVerificationCounts::try_new(9, 7, 2, u128::MAX - 17).unwrap();
        let factory = factory(1).with_logical_input(
            writers.clone(),
            PerKind {
                write_counts: counts.as_ref().map(IngressFixture::input),
                delete_verification: Some(verification.input()),
            },
        );
        let mut source = factory.create(1, 0);
        prepare_logical_finish(source.as_mut(), &state);
        if let Some(counts) = &counts {
            counts.send(
                0,
                1,
                Some(LogicalChangeCounts::try_new(2, 3, 4).unwrap()),
                true,
            );
        }
        verification.send_value(
            0,
            1,
            Some(SummaryValue::DeleteVerification(expected)),
            false,
        );
        let errors = state.error_state();
        let mut work = DriverTurn::with_pages(NonZeroU64::MIN, pages);
        let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
        {
            let mut ctx = DriverStep::new(&errors, &mut work, &mut conversions);
            assert_eq!(ctx.step_work().take(pages.rows(), 1), 1);
            let step = source.drive(&mut ctx).unwrap();
            assert!(step.output.is_none());
            assert!(matches!(step.next, NextStep::Runnable));
            assert_eq!(ctx.step_work().visits(), 1);
        }
        let mut blocked = None;
        for _ in 0..120 {
            let mut ctx = DriverStep::new(&errors, &mut work, &mut conversions);
            let step = source.drive(&mut ctx).unwrap();
            assert!(ctx.step_work().visits() <= 1);
            assert!(
                step.output.is_none(),
                "coverage DATA and another kind's EOS cannot finalize verification"
            );
            assert!(!matches!(step.next, NextStep::Finished));
            if let NextStep::Wait(wait) = step.next {
                blocked = Some(wait);
                break;
            }
        }
        let blocked = blocked.expect("the one-row sweep must finish and park on the summary End");
        assert_eq!(blocked.reason, WaitReason::Input);
        assert!(
            Arc::ptr_eq(&blocked.observable, &source.control_observable().unwrap()),
            "the combined wait must keep the original source observable"
        );
        assert!(!blocked.is_ready());
        {
            let mut ctx = DriverStep::new(&errors, &mut work, &mut conversions);
            assert_eq!(source.poll_control(&mut ctx).unwrap(), ControlStep::Active);
            assert_eq!(ctx.step_work().visits(), 0);
            assert!(matches!(
                source.drive(&mut ctx).unwrap().next,
                NextStep::Wait(wait) if wait.observed_generation == blocked.observed_generation
            ));
        }
        assert!(
            writers.need_input(),
            "writer input drains independently of verification End"
        );
        verification.send_value(0, 2, None, true);
        assert!(
            blocked.is_ready(),
            "the original End notification wakes the sweep"
        );
        let mut outputs = Vec::new();
        let mut finished = false;
        for _ in 0..240 {
            let mut ctx = DriverStep::new(&errors, &mut work, &mut conversions);
            let step = source.drive(&mut ctx).unwrap();
            assert!(ctx.step_work().visits() <= 1);
            outputs.extend(step.output);
            if matches!(step.next, NextStep::Finished) {
                finished = true;
                break;
            }
        }
        assert!(finished);
        assert_eq!(outputs.len(), 2);
        let kinds = outputs
            .iter()
            .map(|output| {
                output.columns()[0]
                    .as_any()
                    .downcast_ref::<Int8Array>()
                    .unwrap()
                    .value(0)
            })
            .collect::<Vec<_>>();
        assert_eq!(
            kinds,
            [
                RootRowKind::RowCount.to_wire(),
                RootRowKind::DeleteVerification.to_wire()
            ]
        );
        assert_eq!(
            outputs[0].columns()[2]
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            if with_counts { 9 } else { 5 }
        );
        let verification = &outputs[1];
        for column in &verification.columns()[1..8] {
            assert!(column.is_null(0));
        }
        let (counts, fingerprint) = expected.into_wire();
        for (column, count) in verification.columns()[8..11].iter().zip(counts) {
            assert_eq!(
                column
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0),
                count
            );
        }
        assert_eq!(
            verification.columns()[11]
                .as_any()
                .downcast_ref::<arrow::array::FixedSizeBinaryArray>()
                .unwrap()
                .value(0),
            &fingerprint
        );
        source.close().unwrap();
    }
}
#[test]
fn logical_finish_drain_preserves_selected_but_unaccepted_inputs() {
    use crate::exec::operators::{
        logical_change_summary::tests::IngressFixture, setop::union_all_shared::UnionAllSharedState,
    };
    use crate::exec::pipeline::{
        driver_step::{DriverTurn, WorkPages},
        shape::SourceDrain,
    };
    use novarocks_connector_api::connector::{ENGINE_OUTPUT_POLICY, ScanOutputPolicy};
    use novarocks_result_types::{LogicalChangeCounts, PerKind};
    use std::num::{NonZeroU32, NonZeroU64};

    let state = IngressFixture::task_state(&RuntimeState::default());
    let writers = UnionAllSharedState::new_with_limits(1, 901, 1, 1);
    let ingress = IngressFixture::new(1, &state);
    let factory = factory(1).with_logical_input(
        writers.clone(),
        PerKind {
            write_counts: Some(ingress.input()),
            delete_verification: None,
        },
    );
    let mut source = factory.create(1, 0);
    prepare_logical_finish(source.as_mut(), &state);
    writers
        .push_chunk(writer_rows(vec![row_count_row(0, 5)]))
        .unwrap();
    ingress.send(
        0,
        1,
        Some(LogicalChangeCounts::try_new(2, 3, 4).unwrap()),
        false,
    );
    let queued = || {
        ingress
            .registry
            .snapshot_receiver_state(ingress.key)
            .unwrap()
            .queued_units
    };
    let control = state.error_state();
    let pages = WorkPages::new(ScanOutputPolicy {
        max_rows: NonZeroU32::MIN,
        ..ENGINE_OUTPUT_POLICY
    });
    let mut work = DriverTurn::with_pages(NonZeroU64::MIN, pages);
    let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut step = |source: &mut dyn Operator, draining| {
        let mut ctx =
            DriverStep::new(&control, &mut work, &mut conversions).with_source_drain(draining);
        let result = source.drive(&mut ctx).unwrap();
        assert!(ctx.step_work().visits() <= 1);
        result
    };
    // A one-row selection sweep crosses a page with Summary selected,
    // but neither the Unit nor the writer batch has been accepted.
    for _ in 0..2 {
        assert!(step(source.as_mut(), false).output.is_none());
    }
    let mut parked = false;
    for _ in 0..32 {
        match source.source_drain().unwrap() {
            Some(SourceDrain::Wait { fact, .. }) => {
                assert!(!fact.is_ready());
                assert!(Arc::ptr_eq(
                    &fact.observable,
                    &source.control_observable().unwrap()
                ));
                parked = true;
                break;
            }
            Some(SourceDrain::Settle) => assert!(step(source.as_mut(), true).output.is_none()),
            other => panic!("unexpected drain with queued data: {other:?}"),
        }
    }
    assert!(parked);
    assert!(!writers.need_input());
    assert_eq!(queued(), 1);
    for _ in 0..32 {
        if writers.need_input() && queued() == 0 {
            break;
        }
        assert!(step(source.as_mut(), false).output.is_none());
    }
    assert!(writers.need_input());
    assert_eq!(queued(), 0);
    source.cancel();
    source.close().unwrap();
}

#[test]
fn logical_finish_under_pool_pressure_settles_accepted_input_and_requires_both_ends() {
    use crate::exec::operators::{
        logical_change_summary::tests::IngressFixture, setop::union_all_shared::UnionAllSharedState,
    };
    use crate::exec::pipeline::{
        driver::{Driver, DriverState},
        operator::BlockedReason,
        step::InputResult,
    };
    use crate::runtime::execution_runtime::{
        component_worker_runtime, test_execution_function_set,
    };
    use novarocks_result_types::{LogicalChangeCounts, PerKind};

    const FULL: u64 = novarocks_memory::MemoryTrackingContext::TASK_GUARANTEE_BYTES as u64;
    const TURN: Duration = Duration::from_secs(1);
    struct PressureSink {
        writers: UnionAllSharedState,
        growth: novarocks_memory::MemoryGrowth,
        outputs: Arc<AtomicUsize>,
    }
    impl OperatorLifecycle for PressureSink {
        fn name(&self) -> &str {
            "LOGICAL_FINISH_PRESSURE_SINK"
        }
    }
    impl StepOperator for PressureSink {
        fn initial_step(&self) -> NextStep {
            NextStep::NeedInput
        }
        fn poll_control(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<ControlStep> {
            // Post growth in the original Task's active step immediately
            // after the writer batch has left the one-row queue.
            if self.growth.remaining_bytes() == 0 && self.writers.need_input() {
                if !ctx.take_control_visit() {
                    return Ok(ControlStep::PagePending);
                }
                self.growth.set_bytes(FULL).unwrap();
            }
            Ok(ControlStep::Active)
        }
        fn try_push(&mut self, _: &mut DriverStep<'_>, input: RawInput) -> InputResult {
            assert_eq!(input.rows(), 1);
            assert_eq!(finish_columns(input.original_for_test()).2.value(0), 9);
            assert_eq!(self.growth.remaining_bytes(), FULL);
            self.outputs.fetch_add(1, Ordering::Relaxed);
            InputResult::Accepted(Ok(StepResult::new(None, NextStep::NeedInput, 1)))
        }
        fn drive(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
            Ok(StepResult::new(None, NextStep::Finished, 0))
        }
        fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<()> {
            Ok(())
        }
    }

    for writer_first in [true, false] {
        let (runtime, manager, _notification) =
            component_worker_runtime(test_execution_function_set());
        let pool = manager.pool().unwrap();
        pool.publish_capacity_bytes(FULL);
        let base =
            RuntimeState::for_local_execution(None, None, None, None, None, Some(runtime.clone()));
        let state = Arc::new(
            Arc::into_inner(IngressFixture::task_state(&base))
                .unwrap()
                .with_test_query_memory(),
        );
        let memory = state.query_memory().unwrap().memory_context().clone();
        assert!(std::ptr::eq(memory.query().pool(), pool));
        let writers = UnionAllSharedState::new_with_limits(1, 901, 1, 1);
        writers
            .push_chunk(writer_rows(vec![row_count_row(0, 5)]))
            .unwrap();
        let ingress = IngressFixture::new(1, &state);
        let factory = factory(1).with_logical_input(
            writers.clone(),
            PerKind {
                write_counts: Some(ingress.input()),
                delete_verification: None,
            },
        );
        assert_eq!(factory.memory_role(), "TableFinishOperator");
        let mut source = factory.create(1, 0);
        let local = state.as_ref().clone().with_query_memory(Some(
            state
                .query_memory()
                .unwrap()
                .clone()
                .for_operator(factory.memory_role(), None),
        ));
        prepare_logical_finish(source.as_mut(), &local);
        ingress.send(
            0,
            1,
            Some(LogicalChangeCounts::try_new(2, 3, 4).unwrap()),
            false,
        );
        let outputs = Arc::new(AtomicUsize::new(0));
        let sink = PressureSink {
            writers: writers.clone(),
            growth: memory.growth(),
            outputs: outputs.clone(),
        };
        let mut driver = Driver::new(0, vec![source, Box::new(sink)], None, vec![], state, None);
        for end_writer in [writer_first, !writer_first] {
            assert_eq!(
                driver.process(TURN),
                DriverState::Blocked(BlockedReason::Memory)
            );
            assert!(memory.is_task_restricted());
            assert!(writers.need_input());
            assert_eq!(
                ingress
                    .registry
                    .snapshot_receiver_state(ingress.key)
                    .unwrap()
                    .queued_units,
                0
            );
            assert_eq!(outputs.load(Ordering::Relaxed), 0);
            let (observable, generation, _) = driver.blocked_observable_snapshot().unwrap();
            if end_writer {
                writers.producer_finished();
            } else {
                ingress.send(0, 2, None, true);
            }
            assert_ne!(observable.generation(), generation);
        }
        assert_eq!(driver.process(TURN), DriverState::Finished);
        assert_eq!(outputs.load(Ordering::Relaxed), 1);
        runtime.shutdown_driver_execution().unwrap();
    }
}

#[test]
fn logical_change_summary_finish_drains_writers_before_summary_end() {
    use crate::exec::operators::{
        logical_change_summary::tests::IngressFixture, setop::union_all_shared::UnionAllSharedState,
    };
    use crate::exec::pipeline::driver_step::DriverTurn;
    for summary_first in [true, false] {
        let state = RuntimeState::default();
        let shared = UnionAllSharedState::new_with_limits(1, 901, 1, 1);
        let state = IngressFixture::task_state(&state);
        let ingress = IngressFixture::new(1, &state);
        shared
            .push_chunk(writer_rows(vec![row_count_row(0, 5), row_count_row(1, 7)]))
            .unwrap();
        assert!(!shared.need_input());
        let factory = factory(2).with_logical_input(
            shared.clone(),
            novarocks_result_types::PerKind {
                write_counts: Some(ingress.input()),
                delete_verification: None,
            },
        );
        let mut source = factory.create(1, 0);
        prepare_logical_finish(source.as_mut(), &state);
        let errors = state.error_state();
        let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
        let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
        let mut outputs = Vec::new();
        for _ in 0..20 {
            let step = source
                .drive(&mut DriverStep::new(&errors, &mut work, &mut conversions))
                .unwrap();
            assert!(step.output.is_none());
        }
        assert!(
            shared.need_input(),
            "writer input must drain while the independent summary is pending"
        );
        if summary_first {
            ingress.send(
                0,
                1,
                Some(novarocks_local_program::LogicalChangeCounts::try_new(2, 3, 4).unwrap()),
                true,
            );
        } else {
            shared.producer_finished();
        }
        for _ in 0..20 {
            let step = source
                .drive(&mut DriverStep::new(&errors, &mut work, &mut conversions))
                .unwrap();
            assert!(
                step.output.is_none(),
                "one normal EOS cannot finalize both roles"
            );
        }
        if summary_first {
            shared.producer_finished();
        } else {
            ingress.send(
                0,
                1,
                Some(novarocks_local_program::LogicalChangeCounts::try_new(2, 3, 4).unwrap()),
                true,
            );
        }
        let mut done = false;
        for _ in 0..100 {
            let step = source
                .drive(&mut DriverStep::new(&errors, &mut work, &mut conversions))
                .unwrap();
            outputs.extend(step.output);
            if matches!(step.next, NextStep::Finished) {
                done = true;
                break;
            }
        }
        assert!(
            done,
            "bounded steps must preserve the service cursor and finish"
        );
        assert_eq!(outputs.len(), 1);
        assert_eq!(
            finish_columns(&outputs[0]).2.value(0),
            9,
            "physical 5+7 is not the logical 2+3+4"
        );
    }
}
#[test]
fn logical_change_summary_finish_real_driver_drains_early_statistics_under_a_tiny_waterline() {
    use crate::exec::operators::{
        ResultSinkBuffer, ResultSinkFactory, logical_change_summary::tests::IngressFixture,
        setop::union_all_shared::UnionAllSharedState,
    };
    use crate::exec::pipeline::driver::{Driver, DriverState};
    let (fixture, state, schema) = composite_fixture(2, 1, 1);
    let state = Arc::new(state);
    let shared = UnionAllSharedState::new_with_limits(1, 902, 1, 1);
    let state = IngressFixture::task_state(&state);
    let ingress = Arc::new(IngressFixture::new(1, &state));
    // Each legal partial is larger than the whole local waterline. The
    // producer cannot reach its logical summary until finish dequeues it.
    shared
        .push_chunk(composite_rows(
            &schema,
            vec![(
                WriterRowKind::AggregatePartial.to_wire(),
                0,
                None,
                None,
                vec![Some(b"early-zero".to_vec())],
            )],
        ))
        .unwrap();
    let more = vec![
        composite_rows(
            &schema,
            vec![(
                WriterRowKind::AggregatePartial.to_wire(),
                1,
                None,
                None,
                vec![Some(b"early-one".to_vec())],
            )],
        ),
        composite_rows(
            &schema,
            vec![
                (
                    WriterRowKind::RowCount.to_wire(),
                    0,
                    Some(5),
                    None,
                    vec![None],
                ),
                (
                    WriterRowKind::RowCount.to_wire(),
                    1,
                    Some(7),
                    None,
                    vec![None],
                ),
            ],
        ),
    ];
    let factory = fixture.inner.with_logical_input(
        shared.clone(),
        novarocks_result_types::PerKind {
            write_counts: Some(ingress.input()),
            delete_verification: None,
        },
    );
    let mut source = factory.create(1, 0);
    prepare_logical_finish(source.as_mut(), &state);
    let output = ResultSinkBuffer::new();
    let mut sink = ResultSinkFactory::new(output.clone()).create(1, 0);
    sink.set_construction_factory(super::super::logical_change_summary::tests::creator(&state));
    sink.prepare().unwrap();
    let mut driver = Driver::new(0, vec![source, sink], None, vec![], state, None);
    std::thread::scope(|scope| {
        let shared = shared.clone();
        let ingress = ingress.clone();
        let producer = scope.spawn(move || {
            for chunk in more {
                let deadline = Instant::now() + Duration::from_secs(5);
                while !shared.need_input() {
                    assert!(
                        Instant::now() < deadline,
                        "finish must free writer partial capacity before summary exists"
                    );
                    std::thread::yield_now();
                }
                shared.push_chunk(chunk).unwrap();
            }
            shared.producer_finished();
            ingress.send(
                0,
                1,
                Some(novarocks_local_program::LogicalChangeCounts::try_new(2, 3, 4).unwrap()),
                true,
            );
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut done = false;
        while Instant::now() < deadline {
            match driver.process(Duration::from_millis(2)) {
                DriverState::Finished => {
                    done = true;
                    break;
                }
                DriverState::Failed(error) => panic!("actual finish driver failed: {error}"),
                _ => std::thread::yield_now(),
            }
        }
        producer.join().unwrap();
        assert!(
            done,
            "both independently progressing inputs must reach real driver completion"
        );
    });
    let chunks = output.take_chunks();
    let mut summaries = 0;
    let mut artifacts = 0;
    for chunk in &chunks {
        let (kinds, _, counts, _) = finish_columns(chunk);
        for row in 0..chunk.len() {
            if kinds.value(row) == RootRowKind::RowCount.to_wire() {
                summaries += 1;
                assert_eq!(counts.value(row), 9);
            } else if kinds.value(row) == RootRowKind::ArtifactDraft.to_wire() {
                artifacts += 1;
            }
        }
    }
    assert_eq!(summaries, 1);
    assert_eq!(
        artifacts, 2,
        "existing final aggregate and grouped Unpivot remain the statistics owners"
    );
}
#[test]
fn logical_change_summary_finish_rejects_normal_missing_and_withdrawn_writer_but_preserves_original_control()
 {
    use crate::exec::operators::{
        logical_change_summary::tests::IngressFixture, setop::union_all_shared::UnionAllSharedState,
    };
    for abandoned in [false, true] {
        let state = RuntimeState::default();
        let shared = UnionAllSharedState::new_with_limits(1, 903, 1024, 1024);
        let state = IngressFixture::task_state(&state);
        let ingress = IngressFixture::new(1, &state);
        if abandoned {
            shared.producer_abandoned();
        } else {
            shared.producer_finished();
        }
        ingress.send(0, 1, None, true);
        let mut source = factory(1)
            .with_logical_input(
                shared,
                novarocks_result_types::PerKind {
                    write_counts: Some(ingress.input()),
                    delete_verification: None,
                },
            )
            .create(1, 0);
        prepare_logical_finish(source.as_mut(), &state);
        let mut calls = TestDriver::new(source.as_mut(), &state);
        let error = calls.collect_until_finished().unwrap_err();
        assert!(
            error.detail().contains(if abandoned {
                "withdrew"
            } else {
                "incomplete source coverage"
            }),
            "{error}"
        );
    }
    let state = RuntimeState::default();
    let shared = UnionAllSharedState::new_with_limits(1, 904, 1024, 1024);
    let state = IngressFixture::task_state(&state);
    let ingress = IngressFixture::new(1, &state);
    shared.producer_finished();
    ingress.send(0, 1, None, true);
    let mut source = factory(1)
        .with_logical_input(
            shared,
            novarocks_result_types::PerKind {
                write_counts: Some(ingress.input()),
                delete_verification: None,
            },
        )
        .create(1, 0);
    prepare_logical_finish(source.as_mut(), &state);
    let original = finish_contract(
        FinishContractSite::Relation,
        "original required input failure",
    );
    crate::runtime::task::ExecutionFailureReporter::report_failure(
        state.error_state().as_ref(),
        original.clone(),
    );
    assert!(
        source
            .drive_for_test(&state)
            .unwrap_err()
            .same_occurrence(&original)
    );
}
#[test]
fn logical_change_summary_finish_steps_include_real_statistics_and_grouped_unpivot() {
    use crate::exec::operators::{
        logical_change_summary::tests::IngressFixture, setop::union_all_shared::UnionAllSharedState,
    };
    use crate::exec::pipeline::driver_step::DriverTurn;
    let (fixture, state, schema) = composite_fixture(2, 1, 1);
    let shared = UnionAllSharedState::new_with_limits(1, 905, 1, 1);
    let state = IngressFixture::task_state(&state);
    let ingress = IngressFixture::new(1, &state);
    shared
        .push_chunk(composite_rows(
            &schema,
            vec![
                (
                    WriterRowKind::AggregatePartial.to_wire(),
                    0,
                    None,
                    None,
                    vec![Some(b"group-zero".to_vec())],
                ),
                (
                    WriterRowKind::AggregatePartial.to_wire(),
                    1,
                    None,
                    None,
                    vec![Some(b"group-one".to_vec())],
                ),
                (
                    WriterRowKind::RowCount.to_wire(),
                    0,
                    Some(5),
                    None,
                    vec![None],
                ),
                (
                    WriterRowKind::RowCount.to_wire(),
                    1,
                    Some(7),
                    None,
                    vec![None],
                ),
            ],
        ))
        .unwrap();
    shared.producer_finished();
    ingress.send(
        0,
        1,
        Some(novarocks_local_program::LogicalChangeCounts::try_new(2, 3, 4).unwrap()),
        true,
    );
    let mut source = fixture
        .inner
        .with_logical_input(
            shared,
            novarocks_result_types::PerKind {
                write_counts: Some(ingress.input()),
                delete_verification: None,
            },
        )
        .create(1, 0);
    prepare_logical_finish(source.as_mut(), &state);
    let errors = state.error_state();
    let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
    let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut chunks = Vec::new();
    let mut done = false;
    for _ in 0..1024 {
        let step = source
            .drive(&mut DriverStep::new(&errors, &mut work, &mut conversions))
            .unwrap();
        chunks.extend(step.output);
        if matches!(step.next, NextStep::Finished) {
            done = true;
            break;
        }
    }
    assert!(
        done,
        "real final aggregate and grouped Unpivot must receive their quantum"
    );
    let mut summaries = 0;
    let mut artifacts = 0;
    for chunk in &chunks {
        let (kinds, _, counts, _) = finish_columns(chunk);
        for row in 0..chunk.len() {
            if kinds.value(row) == RootRowKind::RowCount.to_wire() {
                summaries += 1;
                assert_eq!(counts.value(row), 9);
            } else if kinds.value(row) == RootRowKind::ArtifactDraft.to_wire() {
                artifacts += 1;
            }
        }
    }
    assert_eq!((summaries, artifacts), (1, 2));
}
#[test]
fn logical_change_summary_finish_preloaded_separate_end_requires_no_future_producer_wake() {
    use crate::exec::operators::{
        logical_change_summary::tests::IngressFixture, setop::union_all_shared::UnionAllSharedState,
    };
    use crate::exec::pipeline::driver_step::DriverTurn;
    let (fixture, state, schema) = composite_fixture(2, 1, 1);
    let shared = UnionAllSharedState::new_with_limits(1, 905, 1, 1);
    let state = IngressFixture::task_state(&state);
    let ingress = IngressFixture::new(1, &state);
    shared
        .push_chunk(composite_rows(
            &schema,
            vec![
                (
                    WriterRowKind::AggregatePartial.to_wire(),
                    0,
                    None,
                    None,
                    vec![Some(b"group-zero".to_vec())],
                ),
                (
                    WriterRowKind::AggregatePartial.to_wire(),
                    1,
                    None,
                    None,
                    vec![Some(b"group-one".to_vec())],
                ),
                (
                    WriterRowKind::RowCount.to_wire(),
                    0,
                    Some(5),
                    None,
                    vec![None],
                ),
                (
                    WriterRowKind::RowCount.to_wire(),
                    1,
                    Some(7),
                    None,
                    vec![None],
                ),
            ],
        ))
        .unwrap();
    shared.producer_finished();
    ingress.send(
        0,
        1,
        Some(novarocks_local_program::LogicalChangeCounts::try_new(2, 3, 4).unwrap()),
        false,
    );
    ingress.send(0, 2, None, true);
    // Every producer publication, including the distinct End Unit, precedes
    // Source preparation/subscription. No producer emits another wake below.
    let mut source = fixture
        .inner
        .with_logical_input(
            shared,
            novarocks_result_types::PerKind {
                write_counts: Some(ingress.input()),
                delete_verification: None,
            },
        )
        .create(1, 0);
    prepare_logical_finish(source.as_mut(), &state);
    let errors = state.error_state();
    let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
    let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut chunks = Vec::new();
    let mut done = false;
    for _ in 0..1024 {
        let step = source
            .drive(&mut DriverStep::new(&errors, &mut work, &mut conversions))
            .unwrap();
        if let NextStep::Wait(wait) = &step.next {
            assert!(
                wait.is_ready(),
                "preloaded data and separate End parked without future producer work: wait={wait:?}"
            );
        }
        assert!(
            !matches!(step.next, NextStep::NeedInput),
            "the real Source wrapper cannot request an upstream input"
        );
        chunks.extend(step.output);
        if matches!(step.next, NextStep::Finished) {
            done = true;
            break;
        }
    }
    assert!(
        done,
        "real final aggregate and grouped Unpivot must receive their quantum"
    );
    let mut summaries = 0;
    let mut artifacts = 0;
    for chunk in &chunks {
        let (kinds, _, counts, _) = finish_columns(chunk);
        for row in 0..chunk.len() {
            if kinds.value(row) == RootRowKind::RowCount.to_wire() {
                summaries += 1;
                assert_eq!(counts.value(row), 9);
            } else if kinds.value(row) == RootRowKind::ArtifactDraft.to_wire() {
                artifacts += 1;
            }
        }
    }
    assert_eq!((summaries, artifacts), (1, 2));
    assert!(matches!(source.initial_step(), NextStep::Finished));
    assert!(state.error().is_none());
    let closes = ingress
        .registry
        .stream_close_facts(ingress.key, &ingress.streams)
        .unwrap();
    assert_eq!(closes.len(), ingress.streams.len());
    for (close, expected) in closes.iter().zip(ingress.streams.iter()) {
        assert_eq!(close.stream, *expected);
        assert!(
            matches!(close.disposition,
            novarocks_execution_types::ExchangeCloseDisposition::Consumed { final_sequence }
            if final_sequence.get() == 2),
            "finish must consume this exact source's distinct End sequence"
        );
    }
}
