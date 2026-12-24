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

//! The `TableWriter` operator: one writer per driver.
//!
//! `activate` starts a task-local actor which opens the driver's own
//! [`ConnectorBatchWriter`](novarocks_connector_api::connector::write_stack::ConnectorBatchWriter)
//! with a physical context that includes that driver's
//! id. Nothing is shared between drivers: the append path takes no cross-driver
//! lock, no driver counts the others, and a failing driver cooperatively aborts
//! only the writer its actor owns.
//!
//! While open or draining, ordinary partial aggregation may emit zero or more
//! sparse `AGGREGATE_PARTIAL` batches grouped by their Arrow backing. Only after both children
//! finish successfully does the operator emit exactly one `ROW_COUNT` row and
//! zero or more `COMMIT_FRAGMENT` rows. Canonical fragment bytes are produced
//! by the encoder port, and each fragment carries the original memory charge
//! until its output has been handed off.
//!
//! Design: ADR-0136 (docs/adr/ADR-0136-ordinary-aggregate-statistics-dataflow.md)

use crate::exec::pipeline::operator::OperatorLifecycle;
#[cfg(test)]
use crate::exec::pipeline::shape::TransformStart;
use crate::exec::pipeline::writer_failure::WriterFailure;
#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use crate::runtime::task::{ExecutionFailure, ExecutionResult};
fn writer_contract(detail: impl std::fmt::Display) -> ExecutionFailure {
    WriterFailure::FrozenContract {
        detail: novarocks_failure_types::BoundedDetail::truncating_display(detail),
    }
    .into()
}
fn writer_connector(source: novarocks_connector_types::ConnectorError) -> ExecutionFailure {
    use crate::runtime::task::connector_failure::{ConnectorCallFailure, ConnectorOperation};
    ConnectorCallFailure::new(ConnectorOperation::ValidateWriteRelation, source).into()
}
fn writer_arrow(source: arrow::error::ArrowError) -> ExecutionFailure {
    ExecutionFailure::from_domain(WriterArrowFailure(source))
}
#[derive(Debug)]
struct WriterArrowFailure(arrow::error::ArrowError);
impl std::fmt::Display for WriterArrowFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "table writer output: {}", self.0)
    }
}
impl std::error::Error for WriterArrowFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}
impl novarocks_failure_types::FailureProjection for WriterArrowFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use crate::runtime::task::ExecutionReason;
        use novarocks_failure_types::{
            FailureClass, FailureFact, RepresentationBoundary, RepresentationFacts,
            RepresentationLayout, domain,
        };
        let (class, reason) = match self.0 {
            arrow::error::ArrowError::MemoryError(_) => {
                (FailureClass::Resource, ExecutionReason::WriterArrowMemory)
            }
            arrow::error::ArrowError::OffsetOverflowError(required) => {
                return FailureFact::new(
                    FailureClass::Representation,
                    ExecutionReason::WriterArrowOffset.reason(),
                )
                .with_representation(RepresentationFacts {
                    boundary: RepresentationBoundary::SingleOutput,
                    layout: RepresentationLayout {
                        domain: domain::EXECUTION,
                        code: std::num::NonZeroU16::new(7).unwrap(),
                    },
                    required: u64::try_from(required).ok(),
                    extent_limit: None,
                    representable_prefix: None,
                });
            }
            arrow::error::ArrowError::IoError(..) | arrow::error::ArrowError::ExternalError(_) => (
                FailureClass::Unexpected,
                ExecutionReason::WriterArrowUnexpected,
            ),
            _ => (FailureClass::Invariant, ExecutionReason::WriterArrow),
        };
        FailureFact::new(class, reason.reason())
    }
}

use std::collections::VecDeque;
use std::mem::size_of;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryBuilder, Int8Array, Int32Array, Int64Array, new_null_array,
};
use arrow::record_batch::RecordBatch;

use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_api::connector::write_stack::{
    ConnectorOpenWriterRequest, ConnectorWriteExecution, WRITE_RELATION_COLUMN_COUNT,
    WRITE_RELATION_FRAGMENT_INDEX, WRITE_RELATION_ROW_COUNT_INDEX, WriterRowKind,
    row_count_to_wire, target_ordinal_to_wire,
};
use novarocks_connector_types::WriteTargetOrdinal;
use novarocks_functions::selected_copy::null_array_buffer_capacity;

use crate::exec::chunk::{Chunk, record_batch_additional_bytes, record_batch_bytes};
use crate::exec::node::table_write_relation::{
    ConnectorCommitFragmentEncoder, FragmentBatchLayout, WriterMultiplexRelationTemplate,
    WriterRelationPreparation, fragment_batch_prefix, validate_fragment_extent,
};
#[cfg(novarocks_dev_controls)]
use crate::exec::node::table_write_relation::{
    TableWriteAggregateBoundary, TableWriteAggregateFaultHook,
};
use crate::exec::node::table_writer::{
    TableWriterPhysicalContextTemplate, TableWriterRuntimeBinding, WriterResourceFactory,
    WriterResourceView,
};
use crate::exec::operators::blocked_duration::BlockedDuration;
use crate::exec::pipeline::async_writer::{AsyncWriterOwner, AsyncWriterQueueConfig};
use crate::exec::pipeline::operator::{FinishWatch, InputEncodingPolicy, Operator};
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::exec::pipeline::schedule::observer::Observable;
use crate::exec::pipeline::{
    driver_step::{DriverStep, WorkPages},
    input::{PreparedInput, RawInput},
    shape::{ControlStep, HydrateInput, Transform, TransformKernel, child::ChildStep},
    step::{AdmissionNext, NextStep, StepResult, WaitFact, WaitReason},
};
use crate::runtime::observable::ObserverSubscription;
use crate::runtime::profile::OperatorProfiles;
use crate::runtime::runtime_state::RuntimeState;

#[derive(Clone)]
#[cfg(test)]
struct LocalPreparedWriterPartial {
    calls: novarocks_local_program::PreparedWriterAggregateCalls,
    input_layout: novarocks_local_program::StaticLayout,
    output_layout: novarocks_local_program::StaticLayout,
    error: Arc<crate::runtime::runtime_state::RuntimeErrorState>,
}
/// The immutable per-node facts every driver copies when it opens its writer.
struct TableWriterPlan {
    resource_factory: Option<WriterResourceFactory>,
    physical_written_bytes: Option<novarocks_connector_api::connector::ConnectorIoBytes>,
    position_shards: Option<Arc<crate::exec::node::table_writer::PositionShardWriterSources>>,
    prepared: novarocks_connector_api::connector::write_stack::ConnectorPreparedWriter,
    target: WriteTargetOrdinal,
    execution: Arc<dyn ConnectorWriteExecution>,
    expected_schema: arrow::datatypes::SchemaRef,
    projection: Arc<dyn WriterProjectionFactory>,
    physical_template: TableWriterPhysicalContextTemplate,
    request_context: ConnectorRequestContext,
    fragment_encoder: Arc<dyn ConnectorCommitFragmentEncoder>,
    writer_multiplex_schema: WriterRelationPreparation,
    target_multiplex_batch_bytes: usize,
    partial_columns: Arc<[Option<usize>]>,
    /// Each driver's partial aggregate over its projected pages, emitting one
    /// state row whose auxiliary channels the writer packs as sparse
    /// `AGGREGATE_PARTIAL` rows, through its genuine compiled prepared calls.
    partial_aggregate_factory:
        Option<super::compiled_writer_statistics::WriterPartialOperatorFactory>,
    #[cfg(test)]
    local_partial_source: Option<LocalPreparedWriterPartial>,
    #[cfg(novarocks_dev_controls)]
    aggregate_guard: Arc<dyn TableWriteAggregateFaultHook>,
}

/// How one driver projects an input page onto the exact connector schema its
/// writer and every embedded aggregate share.
pub(crate) trait WriterPageProjection: Send {
    fn prepare(
        &mut self,
        factory: Option<&Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>>,
    ) -> ExecutionResult<()>;

    fn bind_runtime_state(&mut self, _state: &RuntimeState) -> ExecutionResult<()> {
        Ok(())
    }
    fn project(&mut self, chunk: &Chunk) -> ExecutionResult<Chunk>;
}

/// Creates each driver's own page projection; it holds no per-driver state.
pub(crate) trait WriterProjectionFactory: Send + Sync {
    fn create(&self) -> Box<dyn WriterPageProjection>;
}

/// Factory for per-driver table writers.
///
/// It deliberately holds no writer, no mutex, and no driver accounting: every
/// piece of mutable writer state lives inside the one operator that owns it.
pub struct TableWriterOperatorFactory {
    name: String,
    plan: Arc<TableWriterPlan>,
}

impl TableWriterOperatorFactory {
    /// A compiled writer: its projection evaluates the program's
    /// WriterProjection roots onto the exact connector schema, and its
    /// statistics, if any, run the program's prepared partial calls. It reads
    /// no function set. The sparse packer, guard and row limits are shared.
    pub(crate) fn try_new_compiled(
        node_id: i32,
        target: WriteTargetOrdinal,
        expected_schema: arrow::datatypes::SchemaRef,
        projection: Arc<dyn WriterProjectionFactory>,
        writer_multiplex_schema: WriterMultiplexRelationTemplate,
        partial_aggregate_factory: Option<
            super::compiled_writer_statistics::WriterPartialOperatorFactory,
        >,
        binding: &TableWriterRuntimeBinding,
        work_pages: WorkPages,
    ) -> ExecutionResult<Self> {
        if binding.execution.catalog_handle() != binding.handle().binding().catalog_handle() {
            return Err(writer_contract(
                "table writer catalog handle does not match its query-leased write execution",
            ));
        }
        let name = if node_id >= 0 {
            format!("TABLE_WRITER (id={node_id})")
        } else {
            "TABLE_WRITER".to_string()
        };
        // Partial output columns follow call order. The multiplex relation
        // also contains channels that belong only to other writer targets.
        let mut partial_columns = Vec::new();
        if let Some(factory) = &partial_aggregate_factory {
            partial_columns.resize(
                writer_multiplex_schema.slots().len() - WRITE_RELATION_COLUMN_COUNT,
                None,
            );
            for (position, output) in factory.output_positions().enumerate() {
                if partial_columns[output - WRITE_RELATION_COLUMN_COUNT]
                    .replace(position)
                    .is_some()
                {
                    return Err(writer_contract(
                        "writer partial calls share an auxiliary output",
                    ));
                }
            }
        }
        Ok(Self {
            name,
            plan: Arc::new(TableWriterPlan {
                resource_factory: binding.resource_factory,
                partial_columns: partial_columns.into(),
                physical_written_bytes: binding.physical_written_bytes.clone(),
                position_shards: binding.position_shards.clone(),
                prepared: binding.prepared.clone(),
                target,
                execution: Arc::clone(&binding.execution),
                expected_schema,
                projection,
                physical_template: binding.physical_template,
                request_context: binding.request_context.clone(),
                fragment_encoder: Arc::clone(&binding.fragment_encoder),
                writer_multiplex_schema: WriterRelationPreparation::compiled(
                    writer_multiplex_schema,
                ),
                target_multiplex_batch_bytes: usize::try_from(
                    work_pages.output_policy().soft_target_new_column_bytes,
                )
                .unwrap_or(usize::MAX),
                partial_aggregate_factory,
                #[cfg(test)]
                local_partial_source: None,
                #[cfg(novarocks_dev_controls)]
                aggregate_guard: Arc::clone(&binding.aggregate_guard),
            }),
        })
    }

    /// Fixture-only composition through the actual compiled projection and
    /// immutable prepared COUNT handles; no erased aggregate or arena bridge.
    #[cfg(test)]
    fn for_test_fixture(
        node: &tests::WriterFixture,
        state: &RuntimeState,
    ) -> ExecutionResult<Self> {
        Self::for_test_fixture_with_layouts(node, state, WorkPages::ENGINE)
            .map(|(factory, _, _)| factory)
    }

    #[cfg(test)]
    fn for_test_fixture_with_layouts(
        node: &tests::WriterFixture,
        state: &RuntimeState,
        work_pages: WorkPages,
    ) -> ExecutionResult<(
        Self,
        novarocks_local_program::StaticLayout,
        novarocks_local_program::StaticLayout,
    )> {
        let (program, projection, input_layout) = tests::compiled_projection(
            node.projection.ty.clone(),
            node.expected_schema.clone(),
            state.error_state(),
        );
        let relation_layout = tests::relation_layout(node.writer_multiplex_schema.chunk_schema());
        let relation = WriterMultiplexRelationTemplate::try_new(&relation_layout)?;
        let mut factory = Self::try_new_compiled(
            node.node_id,
            node.target,
            node.expected_schema.clone(),
            projection,
            relation,
            None,
            &node.binding,
            work_pages,
        )?;
        let novarocks_local_program::ProgramNodeKind::TableWriter { projection, .. } =
            program.graph().nodes()[program.graph().root().index()].kind()
        else {
            unreachable!()
        };
        let projection_layout = projection.layout.clone();
        if node.partial_count != 0 {
            let plan = Arc::get_mut(&mut factory.plan).expect("unpublished fixture plan");
            plan.partial_columns = (0..node.partial_count).map(Some).collect();
            plan.local_partial_source = Some(tests::prepare_count_source(
                node.partial_count,
                projection.layout.clone(),
                relation_layout,
                state,
            ));
        }
        Ok((factory, projection_layout, input_layout))
    }
}

impl TableWriterOperatorFactory {
    fn create_operator(&self, dop: i32, driver_id: i32) -> TableWriterStep {
        let plan = &self.plan;
        let physical = plan
            .physical_template
            .for_driver(u32::try_from(driver_id.max(0)).unwrap_or(u32::MAX));
        let physical_written_bytes = plan
            .physical_written_bytes
            .as_ref()
            .map(novarocks_connector_api::connector::ConnectorIoBytes::child);
        let resource_view = plan.resource_factory.map(|create| create());
        let request = ConnectorOpenWriterRequest {
            resources: resource_view.as_ref().map(|view| {
                novarocks_connector_api::connector::ConnectorExecutionResources::from_admitted_ledger(
                    view.clone(),
                )
            }),
            physical_written_bytes: physical_written_bytes
                .as_ref()
                .map(novarocks_connector_api::connector::ConnectorIoBytes::recorder),
            prepared: plan.prepared.clone(),
            target: plan.target,
            expected_schema: Arc::clone(&plan.expected_schema),
            physical,
            context: plan.request_context.clone(),
        };
        let target = plan.target;
        let fragment_encoder = Arc::clone(&plan.fragment_encoder);

        let writer = AsyncWriterOwner::new_dormant(
            Arc::clone(&plan.execution),
            request,
            AsyncWriterQueueConfig::default(),
            Box::new(move |accepted_rows, fragments| {
                encode_writer_completion(
                    target,
                    fragment_encoder.as_ref(),
                    accepted_rows,
                    fragments,
                )
            }),
        );
        let partial_aggregate = plan
            .partial_aggregate_factory
            .as_ref()
            .map(|factory| factory.create(dop, driver_id));
        let readiness_observable = Arc::new(Observable::new());
        let writer_subscription = forward_observable(&writer.observable(), &readiness_observable);
        let partial_aggregate =
            partial_aggregate.map(|partial| ChildStep::new(partial, readiness_observable.clone()));
        Transform::hydrating(TableWriterOperator {
            memory: WriteMemory::default(),
            resource_view,
            position_shards: plan.position_shards.clone(),
            name: self.name.clone(),
            projection: plan.projection.create(),
            writer,
            target,
            relation: plan.writer_multiplex_schema.clone(),
            construction: None,
            runtime_error: None,
            partial_aggregate,
            partial_columns: Arc::clone(&plan.partial_columns),
            #[cfg(test)]
            local_partial_source: plan.local_partial_source.clone(),
            #[cfg(novarocks_dev_controls)]
            aggregate_guard: Arc::clone(&plan.aggregate_guard),
            #[cfg(novarocks_dev_controls)]
            writer_diagnostics: None,
            state: TableWriterState::Open,
            physical_rows: 0,
            physical_written_bytes,
            aggregate_output: None,
            aggregate_output_row: 0,
            writer_completion: None,
            emitted_row_count: false,
            next_auxiliary: 0,

            profiles: None,
            blocked_checks: AtomicUsize::new(0),
            writer_queue_blocked_time: BlockedDuration::default(),
            composite_blocked_time: BlockedDuration::default(),
            partial_rows: 0,
            partial_bytes: 0,
            partial_batches: 0,
            partial_channels: 0,
            sparse_partial_rows: 0,
            target_multiplex_batch_bytes: plan.target_multiplex_batch_bytes,
            readiness_observable,
            _writer_subscription: writer_subscription,
            input: None,
            pending_append: None,
            pending_rows: None,
            writer_finish_requested: false,
        })
    }
}

impl OperatorFactory for TableWriterOperatorFactory {
    fn memory_role(&self) -> &'static str {
        "TableWriterOperator"
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn create(&self, dop: i32, driver_id: i32) -> Box<dyn Operator> {
        Box::new(self.create_operator(dop, driver_id))
    }

    /// A table writer has output, so it is never the pipeline's terminal sink.
    fn is_sink(&self) -> bool {
        false
    }
}

fn forward_observable(source: &Arc<Observable>, target: &Arc<Observable>) -> ObserverSubscription {
    let target = Arc::downgrade(target);
    source.subscribe(Arc::new(move || {
        if let Some(target) = target.upgrade() {
            target.notify_observers();
        }
    }))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TableWriterState {
    Open,
    Draining,
    Producing,
    Failed,
    Aborting,
    Finished,
}

struct EncodedFragment {
    bytes: Vec<u8>,
}

struct WriterCompletion {
    accepted_rows: u64,
    fragments: VecDeque<EncodedFragment>,
}

type TableWriterStep = Transform<TableWriterOperator, HydrateInput>;

struct PendingAppend {
    batch: crate::exec::pipeline::async_writer::WriterAppendBatch,
    reservation: crate::exec::pipeline::async_writer::AsyncWriterReservation<WriterCompletion>,
    rows: u64,
}

/// The driver activates with its Task state, so retain the instance selected
/// during binding for synchronous work and the writer actor alike.
#[derive(Clone, Default)]
pub(super) struct WriteMemory(Option<novarocks_memory::MemoryTrackingContext>);

impl WriteMemory {
    pub(super) fn bind(
        state: &RuntimeState,
        missing: impl FnOnce() -> ExecutionFailure,
    ) -> ExecutionResult<Self> {
        let Some(binding) = state.query_memory() else {
            return Ok(Self::default());
        };
        let memory = binding.operator_memory_context().ok_or_else(missing)?;
        let context = memory.context().map_err(|cause| {
            ExecutionFailure::from_domain(novarocks_memory_failure::CoverageFailure(cause))
        })?;
        Ok(Self(Some(context.clone())))
    }

    pub(super) fn run<T>(&self, action: impl FnOnce() -> ExecutionResult<T>) -> ExecutionResult<T> {
        match &self.0 {
            Some(memory) => memory.run(action).map_err(|cause| {
                ExecutionFailure::from_domain(novarocks_memory_failure::CoverageFailure(cause))
            })?,
            None => action(),
        }
    }
}

struct TableWriterOperator {
    memory: WriteMemory,
    resource_view: Option<Arc<dyn WriterResourceView>>,
    position_shards: Option<Arc<crate::exec::node::table_writer::PositionShardWriterSources>>,
    name: String,
    projection: Box<dyn WriterPageProjection>,
    writer: AsyncWriterOwner<WriterCompletion>,
    target: WriteTargetOrdinal,
    relation: WriterRelationPreparation,
    construction: Option<Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>>,
    runtime_error: Option<Arc<crate::runtime::runtime_state::RuntimeErrorState>>,
    partial_aggregate: Option<ChildStep>,
    #[cfg(test)]
    local_partial_source: Option<LocalPreparedWriterPartial>,
    #[cfg(novarocks_dev_controls)]
    aggregate_guard: Arc<dyn TableWriteAggregateFaultHook>,
    #[cfg(novarocks_dev_controls)]
    writer_diagnostics: Option<crate::runtime::writer_diagnostics::WriterDiagnostics>,
    state: TableWriterState,
    physical_rows: u64,
    physical_written_bytes: Option<novarocks_connector_api::connector::ConnectorIoBytes>,
    aggregate_output: Option<Chunk>,
    aggregate_output_row: usize,
    writer_completion: Option<WriterCompletion>,
    emitted_row_count: bool,
    next_auxiliary: usize,

    profiles: Option<OperatorProfiles>,
    blocked_checks: AtomicUsize,
    writer_queue_blocked_time: BlockedDuration,
    composite_blocked_time: BlockedDuration,
    partial_rows: usize,
    partial_bytes: usize,
    partial_batches: usize,
    partial_channels: usize,
    sparse_partial_rows: usize,
    target_multiplex_batch_bytes: usize,
    partial_columns: Arc<[Option<usize>]>,
    readiness_observable: Arc<Observable>,
    _writer_subscription: ObserverSubscription,
    input: Option<Chunk>,
    pending_append: Option<PendingAppend>,
    pending_rows: Option<u64>,
    writer_finish_requested: bool,
}

fn encode_writer_completion(
    target: WriteTargetOrdinal,
    fragment_encoder: &dyn ConnectorCommitFragmentEncoder,
    accepted_rows: u64,
    fragments: &[novarocks_connector_api::connector::write_stack::ConnectorCommitFragment],
) -> ExecutionResult<WriterCompletion> {
    let mut encoded = VecDeque::with_capacity(fragments.len());
    for fragment in fragments {
        let bytes = fragment_encoder.encode(target, fragment).map_err(|error| {
            crate::runtime::task::connector_failure::ConnectorCallFailure::new(
                crate::runtime::task::connector_failure::ConnectorOperation::EncodeCommitFragment,
                error,
            )
        })?;
        validate_fragment_extent(bytes.len()).map_err(writer_arrow)?;

        encoded.push_back(EncodedFragment { bytes });
    }

    Ok(WriterCompletion {
        accepted_rows,
        fragments: encoded,
    })
}

impl OperatorLifecycle for TableWriterOperator {
    fn creates_typed_storage(&self) -> bool {
        self.relation.is_compiled()
            || self
                .partial_aggregate
                .as_ref()
                .is_some_and(|partial| partial.creates_typed_storage())
    }
    fn set_construction_factory(
        &mut self,
        factory: Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>,
    ) {
        if let Some(partial) = self.partial_aggregate.as_mut() {
            partial.set_construction_factory(Arc::clone(&factory));
        }
        self.construction = Some(factory);
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn set_profiles(&mut self, profiles: OperatorProfiles) {
        if let Some(partial) = self.partial_aggregate.as_mut() {
            partial.set_profiles(profiles.clone());
        }
        self.profiles = Some(profiles);
        self.sync_metrics();
    }

    fn prepare(&mut self) -> ExecutionResult<()> {
        self.projection.prepare(self.construction.as_ref())?;
        if let Err(error) = self.relation.prepare(self.construction.as_ref()) {
            self.state = TableWriterState::Failed;
            return Err(error);
        }
        #[cfg(test)]
        if let Some(recipe) = self.local_partial_source.as_ref() {
            let deferred = (|| -> ExecutionResult<Box<dyn Operator>> {
                let factory = self
                    .construction
                    .as_ref()
                    .ok_or(crate::exec::pipeline::operator::ConstructionFailure::MissingOwner)?;
                let owner = factory.begin_compiled_layout_construction(&recipe.output_layout)?;
                let mut partial = super::compiled_writer_statistics::WriterPartialOperatorFactory::create_prepared_in(
                    recipe.calls.clone(), recipe.input_layout.clone(), recipe.output_layout.clone(),
                    recipe.error.clone(), owner.as_ref(),
                )?;
                partial.set_construction_factory(factory.clone());

                if let Some(profiles) = self.profiles.as_ref() {
                    partial.set_profiles(profiles.clone());
                }
                Ok(partial)
            })();
            match deferred {
                Ok(partial) => {
                    let mut child = ChildStep::new(partial, self.readiness_observable.clone());
                    if let Some(control) = &self.runtime_error {
                        child.bind_failure_port(control.clone())?;
                    }
                    self.partial_aggregate = Some(child);
                    self.local_partial_source = None;
                }
                Err(error) => {
                    self.state = TableWriterState::Failed;
                    return Err(error);
                }
            }
        }
        if let Some(partial) = self.partial_aggregate.as_mut()
            && let Err(error) = partial.prepare()
        {
            self.state = TableWriterState::Failed;
            return Err(error);
        }
        Ok(())
    }

    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        let incoming = state.error_state();
        if self
            .runtime_error
            .as_ref()
            .is_some_and(|old| !Arc::ptr_eq(old, &incoming))
        {
            return Err(WriterFailure::AlreadyBound.into());
        }
        let missing = || writer_contract("table writer requires an operator memory binding");
        self.memory = WriteMemory::bind(state, missing)?;
        if let Some(view) = &self.resource_view {
            view.bind_memory(self.memory.0.as_ref().ok_or_else(missing)?)?;
        }
        self.runtime_error = Some(incoming);
        #[cfg(novarocks_dev_controls)]
        {
            self.writer_diagnostics =
                crate::runtime::writer_diagnostics::WriterDiagnostics::from_runtime(state);
        }
        if let Err(error) = self.projection.bind_runtime_state(state) {
            self.state = TableWriterState::Failed;
            return Err(error);
        }
        if let Some(partial) = self.partial_aggregate.as_mut()
            && let Err(error) = partial.bind_runtime_state(state)
        {
            self.state = TableWriterState::Failed;
            return Err(error);
        }
        Ok(())
    }

    fn activate(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        if let Some(partial) = self.partial_aggregate.as_mut() {
            partial.activate(state)?;
        }
        let scope = self.memory.0.as_ref();
        let result = state
            .sink_io_executor()
            .map_err(crate::runtime::task::ExecutionFailure::from)
            .and_then(|executor| {
                self.writer.bind_with_delivery(
                    executor,
                    state.error_state(),
                    state.memory_observation(),
                    scope,
                )
            });
        if result.is_err() {
            self.state = TableWriterState::Failed;
        }
        result
    }

    fn begin_exit(&mut self) -> ExecutionResult<()> {
        // An early downstream finish may end the driver while this receiver
        // still owns an open actor. Start that exit before observing its join.
        if !matches!(self.state, TableWriterState::Finished) {
            self.stop_writer(false);
        }
        if let Some(partial) = self.partial_aggregate.as_mut() {
            partial.begin_exit()?;
        }
        Ok(())
    }
    fn observe_exit(&mut self) -> crate::exec::pipeline::operator::ExitObservation {
        use crate::exec::pipeline::operator::ExitObservation;
        let observing_exit = match self.state {
            TableWriterState::Draining => {
                self.writer_finish_requested
                    && self.partial_child_finished()
                    && !self.partial_output_available()
            }
            TableWriterState::Aborting | TableWriterState::Failed | TableWriterState::Finished => {
                true
            }
            // The actor is serving this computation, not exiting. The step
            // protocol advances it; it must not park active input dataflow.
            TableWriterState::Open | TableWriterState::Producing => false,
        };
        if observing_exit {
            self.writer.observe_actor_exit()
        } else {
            ExitObservation::exited()
        }
    }
    fn visit_exits(
        &mut self,
        visit: &mut dyn FnMut(crate::exec::pipeline::operator::ExitObservation),
    ) {
        visit(self.observe_exit());
        if let Some(partial) = self.partial_aggregate.as_mut() {
            partial.visit_exits(visit);
        }
    }
    fn close(&mut self) -> ExecutionResult<()> {
        self.finish_blocked_intervals();
        self.sync_metrics();
        if let Some(partial) = self.partial_aggregate.as_mut() {
            partial.close()?;
        }
        Ok(())
    }

    fn cancel(&mut self) {
        self.stop_writer(false);
    }
    fn on_driver_failure(&mut self) {
        self.stop_writer(true);
    }

    fn pending_finish(&self) -> Option<FinishWatch> {
        let pending = match self.state {
            TableWriterState::Draining => {
                self.writer_finish_requested
                    && self.partial_child_finished()
                    && !self.partial_output_available()
                    && (!self.writer.is_done() || !self.writer.actor_exited())
            }
            TableWriterState::Aborting => !self.writer.is_done() || !self.writer.actor_exited(),
            TableWriterState::Failed | TableWriterState::Finished => !self.writer.actor_exited(),
            TableWriterState::Open | TableWriterState::Producing => false,
        };
        if !pending {
            None
        } else if self.writer.is_done() && !self.writer.actor_exited() {
            // Terminal publication can precede the executor wrapper's exit,
            // which has no completion observable of its own.
            Some(FinishWatch::RecheckAfter(std::time::Duration::from_millis(
                1,
            )))
        } else {
            Some(FinishWatch::Notify(Arc::clone(&self.readiness_observable)))
        }
    }
}

impl InputEncodingPolicy for TableWriterOperator {}
impl TransformKernel for TableWriterOperator {
    fn control_observable(&self) -> Option<Arc<Observable>> {
        Some(self.readiness_observable.clone())
    }
    fn poll_control(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<ControlStep> {
        if let Some(error) = self.writer.error() {
            return Err(error);
        }
        if let Some(child) = self.partial_aggregate.as_mut() {
            let control = child.poll_control(ctx)?;
            if matches!(control, ControlStep::PagePending) {
                return Ok(control);
            }
            if child.is_complete() && self.state == TableWriterState::Open {
                return Err(
                    crate::exec::pipeline::writer_failure::WriterFailure::PartialDemandClosed
                        .into(),
                );
            }
            if matches!(control, ControlStep::Runnable) || child.runnable() {
                return Ok(ControlStep::Runnable);
            }
        }
        Ok(ControlStep::Active)
    }
    fn admission(
        &self,
        _: &mut DriverStep<'_>,
        _: &RawInput,
    ) -> ExecutionResult<Option<AdmissionNext>> {
        let generation = self.readiness_observable.generation();
        if let Some(error) = self.writer.error() {
            return Err(error);
        }
        if self.state == TableWriterState::Open
            && self
                .partial_aggregate
                .as_ref()
                .is_some_and(ChildStep::is_complete)
        {
            return Err(
                crate::exec::pipeline::writer_failure::WriterFailure::PartialDemandClosed.into(),
            );
        }
        let ready = self.state == TableWriterState::Open
            && self.input.is_none()
            && self.pending_append.is_none()
            && self.aggregate_output.is_none()
            && self
                .partial_aggregate
                .as_ref()
                .is_none_or(ChildStep::can_accept)
            && self.writer.can_accept();
        self.writer_queue_blocked_time
            .observe(!self.writer.can_accept());
        self.composite_blocked_time.observe(!ready);
        if ready {
            Ok(None)
        } else {
            self.blocked_checks.fetch_add(1, Ordering::Relaxed);
            Ok(Some(AdmissionNext::Wait(self.wait(generation))))
        }
    }
    fn apply(
        &mut self,
        ctx: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<StepResult> {
        self.input = Some(input.into_uncovered_chunk()?);
        self.drive(ctx)
    }
    fn drive(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        let generation = self.readiness_observable.generation();
        let result = self.advance(ctx, generation);
        match result {
            Ok(result) => Ok(result),
            Err(error) => {
                ctx.report_failure(error.clone());
                self.fail_attempt();
                Err(error)
            }
        }
    }
    fn finish(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        if self.state == TableWriterState::Open {
            self.state = TableWriterState::Draining;
            self.finish_blocked_intervals();
            #[cfg(novarocks_dev_controls)]
            if self.partial_aggregate.is_some()
                && let Err(error) = self
                    .aggregate_guard
                    .check(TableWriteAggregateBoundary::PartialFinalize)
            {
                let error: crate::runtime::task::ExecutionFailure = crate::runtime::task::connector_failure::ConnectorCallFailure::new(crate::runtime::task::connector_failure::ConnectorOperation::CheckPartialAggregateFinalize,error).into();
                ctx.report_failure(error.clone());
                self.fail_attempt();
                return Err(error);
            }
            if let Some(child) = self.partial_aggregate.as_mut() {
                child.finish_input();
            }
        }
        self.drive(ctx)
    }
}

impl TableWriterOperator {
    fn wait(&self, generation: u64) -> WaitFact {
        WaitFact {
            reason: if self.state == TableWriterState::Open {
                WaitReason::Output
            } else {
                WaitReason::Finish
            },
            observable: self.readiness_observable.clone(),
            observed_generation: generation,
            deadline: self
                .partial_aggregate
                .as_ref()
                .and_then(|child| child.wait())
                .and_then(|wait| wait.deadline),
        }
    }
    fn next_work(&self, generation: u64) -> NextStep {
        if self.input.is_some()
            || self.aggregate_output.is_some()
            || self.pending_append.as_ref().is_some_and(|_| {
                self.partial_aggregate
                    .as_ref()
                    .is_none_or(|child| !child.input_pending())
            })
            || self
                .partial_aggregate
                .as_ref()
                .is_some_and(ChildStep::runnable)
        {
            return NextStep::Runnable;
        }
        match self.state {
            TableWriterState::Open
                if self.pending_append.is_none()
                    && self
                        .partial_aggregate
                        .as_ref()
                        .is_none_or(ChildStep::can_accept) =>
            {
                NextStep::NeedInput
            }
            TableWriterState::Draining
                if self.partial_child_finished()
                    && (!self.writer_finish_requested
                        || self.writer.has_output()
                        || self.writer.is_done()) =>
            {
                NextStep::Runnable
            }
            TableWriterState::Producing => NextStep::Runnable,
            TableWriterState::Finished | TableWriterState::Failed | TableWriterState::Aborting => {
                NextStep::Finished
            }
            _ => NextStep::Wait(self.wait(generation)),
        }
    }
    fn project_input(&mut self, mut chunk: Chunk) -> ExecutionResult<()> {
        let rows = u64::try_from(chunk.len()).expect("supported row count fits u64");
        let next_rows = self.physical_rows.checked_add(rows).ok_or_else(|| {
            crate::runtime::task::ExecutionFailure::from(
                crate::exec::pipeline::writer_failure::WriterFailure::AcceptedRowsOverflow {
                    current: self.physical_rows,
                    incoming: chunk.len(),
                },
            )
        })?;
        let source = self
            .position_shards
            .as_ref()
            .map(|roster| roster.bind(chunk.position_shard_source()))
            .transpose()?;
        let projected = self.projection.project(&chunk)?;
        let batch = projected.record_batch();
        let reservation = self.writer.try_reserve_input(
            batch.num_rows(),
            record_batch_bytes(batch),
            chunk.take_memory_lease(),
            crate::exec::chunk::record_batch_shared_owner_bytes(batch, chunk.record_batch()),
            record_batch_additional_bytes(batch, chunk.record_batch()),
        )?;
        let append = if projected.chunk_schema().is_typed() {
            let factory = self
                .construction
                .as_ref()
                .ok_or(crate::exec::pipeline::operator::ConstructionFailure::MissingOwner)?;
            let owner = factory.begin_typed_construction(projected.chunk_schema())?;
            crate::exec::pipeline::async_writer::WriterAppendBatch::try_new(
                projected.batch_projection(),
                owner.as_ref(),
            )?
        } else {
            #[cfg(test)]
            {
                crate::exec::pipeline::async_writer::WriterAppendBatch::from_fixture_projection(
                    projected.batch_projection(),
                )
            }
            #[cfg(not(test))]
            return Err(
                crate::exec::pipeline::operator::ConstructionFailure::InvalidSource(
                    "writer append requires its complete execution bindings".into(),
                )
                .into(),
            );
        };
        let append = append.with_position_shard_source(source);
        drop(chunk);
        if let Some(child) = self.partial_aggregate.as_mut() {
            #[cfg(novarocks_dev_controls)]
            {
                use crate::runtime::task::connector_failure::{
                    ConnectorCallFailure, ConnectorOperation,
                };
                self.aggregate_guard
                    .check(TableWriteAggregateBoundary::PartialUpdate)
                    .map_err(|source| {
                        ExecutionFailure::from(ConnectorCallFailure::new(
                            ConnectorOperation::CheckPartialAggregateUpdate,
                            source,
                        ))
                    })?;
            }
            child.offer(projected)?;
            self.pending_append = Some(PendingAppend {
                batch: append,
                reservation,
                rows: next_rows,
            });
        } else {
            reservation.send(append)?;
            self.physical_rows = next_rows;
            self.pending_rows = Some(rows);
        }
        Ok(())
    }

    fn advance(
        &mut self,
        ctx: &mut DriverStep<'_>,
        generation: u64,
    ) -> ExecutionResult<StepResult> {
        if let Some(error) = self.writer.error() {
            return Err(error);
        }
        if let Some(chunk) = self.input.take()
            && !chunk.is_empty()
        {
            self.memory.clone().run(|| self.project_input(chunk))?;
        }
        if self.aggregate_output.is_none()
            && let Some(child) = self.partial_aggregate.as_mut()
            && child.runnable()
            && let Some(output) = child.advance(ctx)?
        {
            self.aggregate_output = Some(output);
            self.aggregate_output_row = 0;
            self.next_auxiliary = 0;
        }
        if self.pending_append.is_some()
            && self
                .partial_aggregate
                .as_ref()
                .is_none_or(|child| !child.input_pending())
        {
            let PendingAppend {
                batch,
                reservation,
                rows,
            } = self.pending_append.take().unwrap();
            self.memory.run(|| reservation.send(batch))?;
            self.pending_rows = Some(rows - self.physical_rows);
            self.physical_rows = rows;
        }
        if self.aggregate_output.is_some() {
            let output = self.take_partial_output()?;
            self.sync_metrics();
            return Ok(StepResult::new(
                output,
                self.next_work(generation),
                self.pending_rows.take().unwrap_or(0),
            ));
        }
        if self.state == TableWriterState::Draining && self.partial_child_finished() {
            if !self.writer_finish_requested {
                self.writer.request_finish()?;
                self.writer_finish_requested = true;
            }
            if let std::task::Poll::Ready(completion) = self.writer.poll_output()? {
                if completion.accepted_rows != self.physical_rows {
                    return Err(WriterFailure::RowCountDrift {
                        expected: self.physical_rows,
                        actual: completion.accepted_rows,
                    }
                    .into());
                }
                #[cfg(novarocks_dev_controls)]
                if let Some(diagnostics) = &self.writer_diagnostics {
                    for fragment in &completion.fragments {
                        diagnostics.observe_sealed_fragment(&fragment.bytes);
                    }
                }
                self.writer_completion = Some(completion);
                self.state = TableWriterState::Producing;
            }
        }
        let output = if self.state == TableWriterState::Producing {
            let output = if !self.emitted_row_count {
                self.emitted_row_count = true;
                Some(self.build_count_output(self.physical_rows)?)
            } else if self
                .writer_completion
                .as_ref()
                .is_some_and(|completion| !completion.fragments.is_empty())
            {
                Some(self.take_fragment_output()?)
            } else {
                None
            };
            if !self.has_remaining_output() {
                self.writer_completion = None;
                self.state = TableWriterState::Finished;
            }
            output
        } else {
            None
        };
        self.sync_metrics();
        Ok(StepResult::new(
            output,
            self.next_work(generation),
            self.pending_rows.take().unwrap_or(0),
        ))
    }
}

impl TableWriterOperator {
    fn stop_writer(&mut self, failed: bool) {
        if matches!(
            self.state,
            TableWriterState::Finished | TableWriterState::Aborting
        ) {
            return;
        }
        self.state = TableWriterState::Aborting;
        self.input = None;
        self.pending_append = None;
        let child = self.partial_aggregate.as_mut().map(|partial| {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                if failed {
                    partial.on_driver_failure();
                } else {
                    partial.cancel();
                }
            }))
        });
        self.writer.request_abort();
        self.aggregate_output = None;
        self.writer_completion = None;
        self.finish_blocked_intervals();
        self.sync_metrics();
        if let Some(Err(payload)) = child {
            std::panic::resume_unwind(payload);
        }
    }

    #[cfg(test)]
    fn replace_partial_aggregate_for_test(&mut self, partial: Box<dyn Operator>) {
        // A replacement is the actual child under test. Do not let prepare
        // silently overwrite it with the deferred compiled COUNT fixture.
        // Scripted partial pages carry the complete tail in relation order.
        self.partial_columns = (0..self.relation.slots().len() - WRITE_RELATION_COLUMN_COUNT)
            .map(Some)
            .collect();
        self.local_partial_source = None;
        let mut child = ChildStep::new(partial, self.readiness_observable.clone());
        if let Some(control) = &self.runtime_error {
            child
                .bind_failure_port(control.clone())
                .expect("same writer failure port");
        }
        self.partial_aggregate = Some(child);
    }
    fn partial_child_finished(&self) -> bool {
        self.partial_aggregate
            .as_ref()
            .is_none_or(ChildStep::is_complete)
    }
    fn partial_output_available(&self) -> bool {
        self.aggregate_output.is_some()
            || self
                .partial_aggregate
                .as_ref()
                .is_some_and(ChildStep::runnable)
    }

    fn has_remaining_output(&self) -> bool {
        !self.emitted_row_count
            || self
                .writer_completion
                .as_ref()
                .is_some_and(|completion| !completion.fragments.is_empty())
    }

    fn next_non_null_auxiliary(&self) -> Option<usize> {
        let aggregate = self.aggregate_output.as_ref()?;
        if self.aggregate_output_row >= aggregate.len() {
            return None;
        }
        self.partial_columns
            .iter()
            .enumerate()
            .skip(self.next_auxiliary)
            .find_map(|(index, position)| {
                let position = (*position)?;
                (!aggregate.columns()[position].is_null(self.aggregate_output_row)).then_some(index)
            })
    }

    fn build_count_output(&self, rows: u64) -> ExecutionResult<Chunk> {
        let schema = self.relation.schema()?.chunk_schema().arrow_schema_ref();
        let count = row_count_to_wire(rows).map_err(writer_connector)?;
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(Int8Array::from(vec![WriterRowKind::RowCount.to_wire()])),
            Arc::new(Int32Array::from(vec![target_ordinal_to_wire(self.target)])),
            Arc::new(Int64Array::from(vec![count])),
        ];
        columns.extend(
            schema
                .fields()
                .iter()
                .skip(WRITE_RELATION_FRAGMENT_INDEX)
                .map(|field| new_null_array(field.data_type(), 1)),
        );
        self.track_output(RecordBatch::try_new(schema, columns).map_err(writer_arrow)?)
    }

    fn take_fragment_output(&mut self) -> ExecutionResult<Chunk> {
        let schema = self.relation.schema()?.chunk_schema().arrow_schema_ref();
        let completion = self.writer_completion.as_ref().expect("writer completion");
        let (rows, payload) = fragment_batch_prefix(
            FragmentBatchLayout::Writer(schema.as_ref()),
            completion
                .fragments
                .iter()
                .map(|fragment| fragment.bytes.len()),
            self.target_multiplex_batch_bytes,
            writer_arrow,
        )?;
        let mut fragments = BinaryBuilder::with_capacity(rows, payload);
        for fragment in completion.fragments.iter().take(rows) {
            fragments.append_value(&fragment.bytes);
        }
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(Int8Array::from(vec![
                WriterRowKind::CommitFragment.to_wire();
                rows
            ])),
            Arc::new(Int32Array::from(vec![
                target_ordinal_to_wire(self.target);
                rows
            ])),
            new_null_array(
                schema.field(WRITE_RELATION_ROW_COUNT_INDEX).data_type(),
                rows,
            ),
            Arc::new(fragments.finish()),
        ];
        columns.extend(
            schema
                .fields()
                .iter()
                .skip(WRITE_RELATION_FRAGMENT_INDEX + 1)
                .map(|field| new_null_array(field.data_type(), rows)),
        );
        let output =
            self.track_output(RecordBatch::try_new(schema, columns).map_err(writer_arrow)?)?;
        let completion = self.writer_completion.as_mut().expect("writer completion");
        drop(completion.fragments.drain(..rows));
        Ok(output)
    }

    fn take_partial_output(&mut self) -> ExecutionResult<Option<Chunk>> {
        loop {
            if self.aggregate_output.is_none() {
                return Ok(None);
            }
            let Some(first) = self.next_non_null_auxiliary() else {
                self.advance_partial_row();
                continue;
            };
            let relation = self.relation.schema()?;
            let schema = relation.chunk_schema().arrow_schema_ref();
            let channels = relation.contract().auxiliary_channels();
            let aggregate = self
                .aggregate_output
                .as_ref()
                .expect("pending partial output");
            let null_bytes = |ty: &arrow::datatypes::DataType| {
                null_array_buffer_capacity(ty, 1).map_err(ExecutionFailure::from_domain)
            };
            let padding = channels
                .iter()
                .map(|channel| null_bytes(channel.data_type()))
                .collect::<ExecutionResult<Vec<_>>>()?;
            let base = size_of::<i8>() as u128
                + size_of::<i32>() as u128
                + null_bytes(schema.field(WRITE_RELATION_ROW_COUNT_INDEX).data_type())? as u128
                + null_bytes(schema.field(WRITE_RELATION_FRAGMENT_INDEX).data_type())? as u128;
            let mut bytes = base + padding.iter().map(|&bytes| bytes as u128).sum::<u128>();
            let mut selected_bytes = base;
            let mut selected = Vec::new();
            let mut best = 0;
            for (index, (position, padding)) in self
                .partial_columns
                .iter()
                .zip(padding)
                .enumerate()
                .skip(first)
            {
                let Some(position) = position else { continue };
                let array = &aggregate.columns()[*position];
                if array.is_null(self.aggregate_output_row) {
                    continue;
                }
                let data_bytes = array.get_buffer_memory_size() as u128;
                bytes = bytes - padding as u128 + data_bytes;
                selected_bytes += data_bytes;
                selected.push(index);
                if bytes <= self.target_multiplex_batch_bytes as u128 || selected.len() == 1 {
                    best = selected.len();
                }
                // Remaining null columns can be smaller when populated.
                // The selected source backings can only grow from here.
                if selected_bytes > self.target_multiplex_batch_bytes as u128
                    || selected.len() == 1 && bytes > self.target_multiplex_batch_bytes as u128
                {
                    break;
                }
            }
            let selected = &selected[..best];
            let count = selected.len();
            let output = self.build_partial_output(selected)?;
            let best_bytes = output.logical_bytes();
            self.next_auxiliary = selected[count - 1] + 1;
            self.partial_rows = self.partial_rows.saturating_add(1);
            self.partial_bytes = self.partial_bytes.saturating_add(best_bytes);
            self.partial_batches = self.partial_batches.saturating_add(1);
            self.partial_channels = self.partial_channels.saturating_add(count);
            let sparse_rows = usize::from(
                count
                    < self
                        .relation
                        .schema()?
                        .contract()
                        .auxiliary_channels()
                        .len(),
            );
            self.sparse_partial_rows = self.sparse_partial_rows.saturating_add(sparse_rows);
            crate::runtime::table_writer_metrics::observe_partial_output(
                output.len(),
                best_bytes,
                count,
                sparse_rows,
            );
            if self.next_non_null_auxiliary().is_none() {
                self.advance_partial_row();
            }
            return Ok(Some(output));
        }
    }

    fn advance_partial_row(&mut self) {
        let Some(output) = self.aggregate_output.as_ref() else {
            return;
        };
        self.aggregate_output_row = self.aggregate_output_row.saturating_add(1);
        self.next_auxiliary = 0;
        if self.aggregate_output_row >= output.len() {
            self.aggregate_output = None;
            self.aggregate_output_row = 0;
        }
    }

    fn build_partial_output(&self, selected: &[usize]) -> ExecutionResult<Chunk> {
        let mut selected = selected.iter().copied().peekable();
        let aggregate = self
            .aggregate_output
            .as_ref()
            .ok_or_else(|| writer_contract("writer partial aggregate output is missing"))?;
        let schema = self.relation.schema()?.chunk_schema().arrow_schema_ref();
        let target = target_ordinal_to_wire(self.target);
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(Int8Array::from(vec![
                WriterRowKind::AggregatePartial.to_wire(),
            ])),
            Arc::new(Int32Array::from(vec![target])),
            new_null_array(schema.field(WRITE_RELATION_ROW_COUNT_INDEX).data_type(), 1),
            new_null_array(schema.field(WRITE_RELATION_FRAGMENT_INDEX).data_type(), 1),
        ];
        for (index, channel) in self
            .relation
            .schema()?
            .contract()
            .auxiliary_channels()
            .iter()
            .enumerate()
        {
            if selected.next_if_eq(&index).is_some() {
                let position = self.partial_columns[index].expect("selected partial call");
                columns.push(aggregate.columns()[position].slice(self.aggregate_output_row, 1));
            } else {
                columns.push(new_null_array(channel.data_type(), 1));
            }
        }
        let mut output = self.track_output(
            RecordBatch::try_new(
                self.relation.schema()?.chunk_schema().arrow_schema_ref(),
                columns,
            )
            .map_err(writer_arrow)?,
        )?;
        output.retain_source_buffer_funding(aggregate);
        Ok(output)
    }

    fn track_output(&self, batch: RecordBatch) -> ExecutionResult<Chunk> {
        self.writer.check_output_memory()?;
        Chunk::try_new_with_chunk_schema(batch, Arc::clone(self.relation.schema()?.chunk_schema()))
            .map_err(Into::into)
    }

    fn fail_attempt(&mut self) {
        self.stop_writer(true);
    }

    fn finish_blocked_intervals(&self) {
        self.writer_queue_blocked_time.observe(false);
        self.composite_blocked_time.observe(false);
    }

    fn sync_metrics(&self) {
        let Some(profiles) = self.profiles.as_ref() else {
            return;
        };
        if let Some(bytes) = self
            .physical_written_bytes
            .as_ref()
            .and_then(novarocks_connector_api::connector::ConnectorIoBytes::snapshot)
        {
            profiles.common.counter_set_bytes(
                "ConnectorFileBytesWritten",
                i64::try_from(bytes).unwrap_or(i64::MAX),
            );
        }
        let writer = self.writer.metrics();
        profiles.common.counter_set_unit(
            "WriterQueueBlockedChecks",
            i64::try_from(writer.queue_blocked_checks).unwrap_or(i64::MAX),
        );
        profiles.common.counter_set_unit(
            "CompositeWriterBlockedChecks",
            i64::try_from(self.blocked_checks.load(Ordering::Relaxed)).unwrap_or(i64::MAX),
        );
        profiles.common.counter_set(
            "WriterQueueBlockedTime",
            crate::runtime::profile::ProfileUnit::TimeNs,
            crate::runtime::profile::clamp_u128_to_i64(self.writer_queue_blocked_time.elapsed_ns()),
        );
        profiles.common.counter_set_unit(
            "WriterQueueBlockedIntervals",
            i64::try_from(self.writer_queue_blocked_time.intervals()).unwrap_or(i64::MAX),
        );
        profiles.common.counter_set(
            "CompositeWriterBlockedTime",
            crate::runtime::profile::ProfileUnit::TimeNs,
            crate::runtime::profile::clamp_u128_to_i64(self.composite_blocked_time.elapsed_ns()),
        );
        profiles.common.counter_set_unit(
            "CompositeWriterBlockedIntervals",
            i64::try_from(self.composite_blocked_time.intervals()).unwrap_or(i64::MAX),
        );
        profiles.common.counter_set_unit(
            "WriterQueuePeakBatches",
            i64::try_from(writer.queue_peak_batches).unwrap_or(i64::MAX),
        );
        profiles.common.counter_set_unit(
            "WriterQueuePeakRows",
            i64::try_from(writer.queue_peak_rows).unwrap_or(i64::MAX),
        );
        profiles.common.counter_set_bytes(
            "WriterQueuePeakBytes",
            i64::try_from(writer.queue_peak_bytes).unwrap_or(i64::MAX),
        );
        profiles.common.counter_set_unit(
            "WriterAbortRequests",
            i64::try_from(writer.abort_requests).unwrap_or(i64::MAX),
        );
        profiles.common.counter_set_unit(
            "WriterPartialRows",
            i64::try_from(self.partial_rows).unwrap_or(i64::MAX),
        );
        profiles.common.counter_set_bytes(
            "WriterPartialBytes",
            i64::try_from(self.partial_bytes).unwrap_or(i64::MAX),
        );
        profiles.common.counter_set_unit(
            "WriterPartialBatches",
            i64::try_from(self.partial_batches).unwrap_or(i64::MAX),
        );
        profiles.common.counter_set_unit(
            "WriterPartialChannels",
            i64::try_from(self.partial_channels).unwrap_or(i64::MAX),
        );
        profiles.common.counter_set_unit(
            "WriterSparsePartialRows",
            i64::try_from(self.sparse_partial_rows).unwrap_or(i64::MAX),
        );
    }
}

/// Read one `TableWriter` output relation back into typed rows. It exists so
/// `TableFinish` and the tests share exactly one reader of the frozen relation.
pub(crate) struct TableWriteRelationColumns<'chunk> {
    pub kinds: &'chunk Int8Array,
    pub ordinals: &'chunk Int32Array,
    pub row_counts: &'chunk Int64Array,
    pub fragments: &'chunk BinaryArray,
}

impl<'chunk> TableWriteRelationColumns<'chunk> {
    /// Read the fixed prefix at its SPI relation positions. The caller has
    /// already proved the chunk is exactly its frozen relation, whose columns
    /// may be carried by any slots (a compiled program allocates its own).
    pub fn try_from_relation(chunk: &'chunk Chunk) -> ExecutionResult<Self> {
        use novarocks_connector_api::connector::write_stack::{
            WRITE_RELATION_FRAGMENT_INDEX, WRITE_RELATION_KIND_INDEX,
            WRITE_RELATION_ROW_COUNT_INDEX, WRITE_RELATION_TARGET_INDEX,
        };
        Self::from_positions(
            chunk,
            WRITE_RELATION_KIND_INDEX,
            WRITE_RELATION_TARGET_INDEX,
            WRITE_RELATION_ROW_COUNT_INDEX,
            WRITE_RELATION_FRAGMENT_INDEX,
        )
    }

    fn from_positions(
        chunk: &'chunk Chunk,
        kind_index: usize,
        ordinal_index: usize,
        row_count_index: usize,
        fragment_index: usize,
    ) -> ExecutionResult<Self> {
        use crate::exec::node::table_write_relation::{WriteRelationViolation, relation_failure};
        let column = |position: usize, name: &str| {
            chunk.columns().get(position).ok_or_else(|| {
                relation_failure(
                    WriteRelationViolation::Column,
                    format_args!("table write relation column {name} is outside its record batch"),
                )
            })
        };
        let kinds = column(kind_index, "kind")?
            .as_any()
            .downcast_ref::<Int8Array>()
            .ok_or_else(|| {
                relation_failure(
                    WriteRelationViolation::Column,
                    "table write relation kind column is not Int8",
                )
            })?;
        let ordinals = column(ordinal_index, "write_target_ordinal")?
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| {
                relation_failure(
                    WriteRelationViolation::Column,
                    "table write relation write_target_ordinal column is not Int32",
                )
            })?;
        let row_counts = column(row_count_index, "row_count")?
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| {
                relation_failure(
                    WriteRelationViolation::Column,
                    "table write relation row_count column is not Int64",
                )
            })?;
        let fragments = column(fragment_index, "commit_fragment")?
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| {
                relation_failure(
                    WriteRelationViolation::Column,
                    "table write relation commit_fragment column is not Binary",
                )
            })?;
        Ok(Self {
            kinds,
            ordinals,
            row_counts,
            fragments,
        })
    }
}

#[cfg(test)]
pub(crate) mod tests;
