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

//! A real Task, the compiled slot projection and the prepared writer share
//! one attempt. Only the connector and the input buffer producer are fixtures.
//! Neither an Arrow size estimate nor a connector receipt is a memory charge.

use super::*;
use crate::exec::pipeline::operator::{
    ConstructionFailure, InputConstructionFactory,
    input_construction::try_task_input_construction_factory,
};
use crate::exec::pipeline::pipeline::representation_construction_profile;
use crate::exec::pipeline::test_driver::TestDriver;
use crate::runtime::execution_runtime::test_execution_runtime;
use crate::runtime::execution_services::test_attributed_allocation;
use crate::runtime::query_memory::QueryMemoryBinding;
use crate::runtime::runtime_state::RuntimeErrorState;
use crate::runtime::task::runtime_state::{RuntimeStateInputs, build_runtime_state};
use crate::runtime::task_control::test_support::Owner;
use arrow::array::BinaryArray;
use arrow::buffer::{Buffer, OffsetBuffer};
use novarocks_cluster_types::UniqueId;
use novarocks_connector_api::connector::{
    ConnectorExecutionResources, ConnectorReservationBackend, ConnectorResourceCheckpoint,
    ConnectorResourceClass, ConnectorResourceLedger,
    write_stack::{ConnectorPreparedWriterFinish, ConnectorWriterPhysicalContext},
};
use novarocks_execution_types::TaskFailurePhase;
use novarocks_memory::{
    AttemptMemoryLimit, ExternalRef, MemoryConsumer, MemoryTrackingContext,
    attribution::{ATTRIBUTION_TOKEN_BYTES, AttributingAllocator, binding::flush_current},
    lane::RecordRef,
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::ptr::NonNull;
use std::sync::{Mutex, OnceLock};

// Wide values keep the real payload larger than row-indexed projection
// scratch. A second allocation must cross the limit on its own.
const ROWS: usize = 2048;
const WIDTH: usize = 1024;
const BYTES: usize = ROWS * WIDTH;
const PHYSICAL: u64 = (BYTES + ATTRIBUTION_TOKEN_BYTES) as u64;
const LIMIT: u64 = BYTES as u64 * 3 / 2;
const HIGH: u64 = BYTES as u64 * 8;
const WAIT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Source {
    Native,
    Connector,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Case {
    Exclusive,
    Shared,
    Copy,
}

/// The owner can leave the append thread inside an Arrow buffer. It owns
/// exactly one allocation and deallocates it with the original layout.
struct Storage {
    allocator: Arc<AttributingAllocator<System>>,
    address: NonNull<u8>,
    layout: Layout,
}
// SAFETY: initialization finishes before publication. Only immutable Arrow
// views escape, and the last Arc exclusively owns the matching deallocation.
unsafe impl Send for Storage {}
// SAFETY: there is no mutation after the original buffer has been initialized.
unsafe impl Sync for Storage {}
impl Drop for Storage {
    fn drop(&mut self) {
        // SAFETY: this is the unique owner of the matching live allocation.
        unsafe { self.allocator.dealloc(self.address.as_ptr(), self.layout) };
    }
}
impl Storage {
    fn allocate(
        allocator: Arc<AttributingAllocator<System>>,
        layout: Layout,
        origin: RecordRef,
    ) -> Self {
        // SAFETY: both fixture layouts are nonzero and in the tagged band.
        let address = NonNull::new(unsafe { allocator.alloc_zeroed(layout) }).unwrap();
        let storage = Self {
            allocator,
            address,
            layout,
        };
        // SAFETY: the attributing allocator appended the origin to this layout.
        let actual = unsafe { RecordRef::read(address.as_ptr().add(layout.size())) };
        assert_eq!(actual, origin);
        flush_current();
        storage
    }
}

/// The real ConnectorOutputMemoryToken owns one such receipt. It observes
/// lifetime only. The allocator above independently observes the physical bytes.
struct Receipt(Arc<AtomicUsize>);
impl Drop for Receipt {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
impl ConnectorReservationBackend for Receipt {
    fn bytes(&self) -> u64 {
        BYTES as u64
    }
    fn try_grow(&mut self, _: u64) -> Result<(), ConnectorError> {
        panic!("fixed input")
    }
    fn shrink_to(&mut self, bytes: u64) -> Result<(), ConnectorError> {
        assert_eq!(bytes, BYTES as u64);
        Ok(())
    }
}
#[derive(Default)]
struct Ledger {
    writer: OnceLock<RecordRef>,
    receipt_drops: Arc<AtomicUsize>,
}
impl ConnectorResourceLedger for Ledger {
    fn checkpoint(&self) -> Result<ConnectorResourceCheckpoint, ConnectorError> {
        Ok(ConnectorResourceCheckpoint::new(0))
    }
    fn try_reserve(
        &self,
        class: ConnectorResourceClass,
        bytes: u64,
    ) -> Result<Box<dyn ConnectorReservationBackend>, ConnectorError> {
        assert!(self.writer.get().is_none());
        assert_eq!(class, ConnectorResourceClass::ReaderOutput);
        assert_eq!(bytes, BYTES as u64);
        Ok(Box::new(Receipt(self.receipt_drops.clone())))
    }
    fn allocate_layout(
        &self,
        _: Layout,
        allocate: &mut dyn FnMut() -> bool,
    ) -> Result<(), ConnectorError> {
        assert_eq!(self.writer.get(), Some(&test_attributed_allocation()));
        assert!(allocate());
        Ok(())
    }
}
impl WriterResourceView for Ledger {
    fn bind_memory(&self, context: &MemoryTrackingContext) -> ExecutionResult<()> {
        self.writer.set(context.record_ref()).unwrap();
        Ok(())
    }
}

fn address(batch: &RecordBatch) -> usize {
    let column = batch
        .column(0)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    assert_eq!(column.len(), ROWS);
    column.values().as_ptr() as usize
}

struct Inputs {
    factory: Arc<dyn InputConstructionFactory>,
    schema: crate::exec::chunk::ChunkSchemaRef,
    source: Source,
    allocator: Arc<AttributingAllocator<System>>,
    ledger: Arc<Ledger>,
}
impl Inputs {
    fn make(&self, task: &MemoryTrackingContext, copy: Option<&Chunk>) -> Chunk {
        let query = task.query();
        flush_current();
        let before = (query.accounted_bytes(), query.pool().accounted_bytes());
        let storage = Storage::allocate(
            self.allocator.clone(),
            Layout::array::<u8>(BYTES).unwrap(),
            task.record_ref(),
        );
        assert_eq!(query.accounted_bytes() - before.0, PHYSICAL as i64);
        assert_eq!(query.pool().accounted_bytes() - before.1, PHYSICAL as i64);
        // SAFETY: this unpublished allocation contains BYTES initialized
        // bytes. The temporary mutable view ends before Arrow sees it.
        let values = unsafe { std::slice::from_raw_parts_mut(storage.address.as_ptr(), BYTES) };
        if let Some(original) = copy {
            let column = original.columns()[0]
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap();
            values.copy_from_slice(column.value_data());
        } else {
            for (i, value) in values.iter_mut().enumerate() {
                *value = (i / WIDTH + i % WIDTH) as u8;
            }
        }
        // SAFETY: the Arc owns the exact initialized region through the last alias.
        let buffer =
            unsafe { Buffer::from_custom_allocation(storage.address, BYTES, Arc::new(storage)) };
        let offsets = OffsetBuffer::<i32>::from_lengths(std::iter::repeat_n(WIDTH, ROWS));
        let array = BinaryArray::new(offsets, buffer, None);
        let batch =
            RecordBatch::try_new(self.schema.arrow_schema_ref(), vec![Arc::new(array)]).unwrap();
        let owner = self.factory.begin_typed_construction(&self.schema).unwrap();
        let mut chunk =
            Chunk::try_new_typed_record_batch_owned_observed::<ConstructionFailure, _, _>(
                batch,
                self.schema.clone(),
                novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
                owner.storage_lifetime(),
                |layout| owner.request(layout),
                |step| owner.observe(0, &[], step),
            )
            .unwrap();
        if self.source == Source::Connector {
            let resources = ConnectorExecutionResources::from_admitted_ledger(self.ledger.clone());
            let token = resources
                .try_reserve(ConnectorResourceClass::ReaderOutput, BYTES as u64)
                .unwrap()
                .into_output(BYTES as u64)
                .unwrap();
            chunk.attach_connector_output_memory(token).unwrap();
        }
        assert_eq!(
            chunk.source_authority().is_attached(),
            self.source == Source::Connector
        );
        assert_eq!(chunk.source_authority().owner_identity().0, None);
        chunk
    }

    fn observe(&self, task: &MemoryTrackingContext, phase: &str, live: u64, released: usize) {
        flush_current();
        let query = task.query();
        let pool = query.pool();
        let physical = self.allocator.snapshot().live_bytes;
        assert_eq!(physical, live * PHYSICAL);
        assert_eq!(
            self.ledger.receipt_drops.load(Ordering::SeqCst),
            if self.source == Source::Connector {
                released
            } else {
                0
            }
        );
        assert!(query.accounted_bytes() >= physical as i64);
        assert_eq!(
            pool.accounted_bytes(),
            query.accounted_bytes() + pool.residual_bytes()
        );
        assert_eq!(
            (
                query.outstanding_growth_bytes(),
                pool.outstanding_growth_bytes()
            ),
            (0, 0)
        );
        eprintln!(
            "source={:?} phase={phase} backing={physical} query={} pool={} outstanding={} peak={}",
            self.source,
            query.accounted_bytes(),
            pool.accounted_bytes(),
            query.outstanding_growth_bytes(),
            query.peak_bytes()
        );
    }
}

#[derive(Default)]
struct Events {
    instance: OnceLock<RecordRef>,
    input: OnceLock<usize>,
    calls: Mutex<Vec<&'static str>>,
    release_append: Notify,
}
impl Events {
    fn record(&self, call: &'static str) {
        assert_eq!(test_attributed_allocation(), *self.instance.get().unwrap());
        self.calls.lock().unwrap().push(call);
    }
    fn wait(&self, call: &'static str) {
        assert!(
            poll_until(|| self.calls.lock().unwrap().contains(&call), WAIT),
            "missing {call}"
        );
    }
}

struct ObservedProjection {
    inner: Box<dyn WriterPageProjection>,
    events: Arc<Events>,
    error: Arc<RuntimeErrorState>,
}
impl WriterPageProjection for ObservedProjection {
    fn prepare(
        &mut self,
        factory: Option<&Arc<dyn InputConstructionFactory>>,
    ) -> ExecutionResult<()> {
        assert!(factory.is_some());
        self.inner.prepare(factory)
    }
    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        assert!(Arc::ptr_eq(&self.error, &state.error_state()));
        let memory = state
            .query_memory()
            .unwrap()
            .operator_memory_context()
            .unwrap()
            .context()
            .unwrap();
        assert_eq!(self.events.instance.get(), Some(&memory.record_ref()));
        self.inner.bind_runtime_state(state)
    }
    fn project(&mut self, input: &Chunk) -> ExecutionResult<Chunk> {
        self.events.record("project");
        let expected = *self.events.input.get().unwrap();
        assert_eq!(address(input.record_batch()), expected);
        let projected = self.inner.project(input)?;
        assert_eq!(address(projected.record_batch()), expected);
        Ok(projected)
    }
}

struct Connector {
    catalog: CatalogHandle,
    physical: ConnectorWriterPhysicalContext,
    events: Arc<Events>,
}
#[async_trait::async_trait]
impl ConnectorWriteExecution for Connector {
    fn catalog_handle(&self) -> &CatalogHandle {
        &self.catalog
    }
    async fn open_writer(
        &self,
        request: ConnectorOpenWriterRequest,
    ) -> Result<Box<dyn ConnectorBatchWriter>, ConnectorError> {
        assert_eq!(request.physical, self.physical);
        let layout = Layout::from_size_align(600, 8).unwrap();
        request.resources.unwrap().allocate_exact(layout, || {
            let probe = Storage::allocate(
                Arc::new(AttributingAllocator::new(System)),
                layout,
                *self.events.instance.get().unwrap(),
            );
            drop(probe);
            flush_current();
            Ok(())
        })?;
        self.events.record("open");
        Ok(Box::new(BatchWriter {
            events: self.events.clone(),
            fragments: Vec::new(),
        }))
    }
}
struct BatchWriter {
    events: Arc<Events>,
    fragments: Vec<ConnectorCommitFragment>,
}
struct Prepared<'a>(&'a mut BatchWriter);
impl ConnectorPreparedWriterFinish for Prepared<'_> {
    fn fragments(&self) -> &[ConnectorCommitFragment] {
        &self.0.fragments
    }
    fn seal(self: Box<Self>) -> Vec<ConnectorCommitFragment> {
        self.0.events.record("seal");
        std::mem::take(&mut self.0.fragments)
    }
}
#[async_trait::async_trait]
impl ConnectorBatchWriter for BatchWriter {
    async fn append(&mut self, batch: RecordBatch) -> Result<(), ConnectorError> {
        assert_eq!(address(&batch), *self.events.input.get().unwrap());
        self.events.record("append");
        tokio::time::timeout(WAIT, self.events.release_append.notified())
            .await
            .unwrap();
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        for i in 0..ROWS {
            let row = values.value(i);
            assert_eq!(row.len(), WIDTH);
            assert!(row.iter().enumerate().all(|(j, v)| *v == (i + j) as u8));
        }
        self.events.record("returned");
        Ok(())
    }
    async fn finish(&mut self) -> Result<Vec<ConnectorCommitFragment>, ConnectorError> {
        panic!("task writer must prepare before sealing")
    }
    async fn prepare_finish(
        &mut self,
    ) -> Result<Box<dyn ConnectorPreparedWriterFinish + '_>, ConnectorError> {
        self.events.record("prepare");
        self.fragments.push(commit_fragment(b"mapped".to_vec()));
        Ok(Box::new(Prepared(self)))
    }
    fn observe_sealed_finish(&self, fragments: usize) {
        assert_eq!(fragments, 1);
        self.events.record("observed");
    }
    async fn abort(&mut self) -> Result<(), ConnectorError> {
        self.events.record("abort");
        Ok(())
    }
}
impl Drop for BatchWriter {
    fn drop(&mut self) {
        self.events.record("drop");
    }
}

fn uuid_bytes(high: i64, low: i64) -> [u8; 16] {
    let mut bytes = [0; 16];
    bytes[..8].copy_from_slice(&high.to_be_bytes());
    bytes[8..].copy_from_slice(&low.to_be_bytes());
    bytes
}

fn task_state(limit: u64) -> (Arc<RuntimeState>, TableWriterPhysicalContextTemplate) {
    let control = Arc::new(Owner::new_measured().view(TaskFailurePhase::Execution));
    let identity = control.identity();
    let execution = identity.query_execution_id();
    let id = execution.query_id();
    let key = UniqueId::new(id.low(), 1);
    let runtime = test_execution_runtime();
    let manager = runtime.memory_manager();
    let query = manager
        .open_query(
            ExternalRef::new(id.high() as u64, id.low() as u64),
            Some(limit),
        )
        .unwrap();
    assert_eq!(query.limit_bytes(), limit);
    let memory = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let binding = QueryMemoryBinding::for_worker_context(execution, manager, memory).unwrap();
    let state = build_runtime_state(RuntimeStateInputs {
        query_options: None,
        query_id: Some(id),
        task_key: Some(key),
        runtime_filter_session: None,
        execution_runtime: Some(runtime),
        query_memory: Some(binding),
        task_identity: Some(identity),
        task_control: Some(control.clone()),
        #[cfg(novarocks_dev_controls)]
        exchange_test_observer: None,
    })
    .unwrap();
    assert!(std::ptr::eq(
        state.error_state().task_execution_control().unwrap(),
        control.as_ref()
    ));
    assert_eq!(state.query_memory().unwrap().execution(), execution);
    let physical = TableWriterPhysicalContextTemplate::new(
        uuid_bytes(id.high(), id.low()),
        execution.attempt_id().get(),
        uuid_bytes(key.high(), key.low()),
        0,
    );
    (state, physical)
}

struct ProjectionFactory {
    inner: Arc<dyn WriterProjectionFactory>,
    events: Arc<Events>,
    error: Arc<RuntimeErrorState>,
}
impl WriterProjectionFactory for ProjectionFactory {
    fn create(&self) -> Box<dyn WriterPageProjection> {
        Box::new(ObservedProjection {
            inner: self.inner.create(),
            events: self.events.clone(),
            error: self.error.clone(),
        })
    }
}

fn writer(
    state: &RuntimeState,
    physical: TableWriterPhysicalContextTemplate,
    events: &Arc<Events>,
    source: Source,
) -> (TableWriterStep, Inputs) {
    let mut node = writer_fixture_with_count_partials(
        Arc::new(Connector {
            catalog: catalog_handle(),
            physical: physical.for_driver(0),
            events: events.clone(),
        }),
        1,
    );
    node.expected_schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Binary, false)]));
    node.projection = ProjectionRecipe {
        ty: novarocks_scalar_types::FunctionValueType::new(DataType::Binary, false),
        schema: node.expected_schema.clone(),
    };
    node.binding.physical_template = physical;
    node.binding.resource_factory = Some(|| Arc::new(Ledger::default()));
    let (mut factory, _, input_layout) =
        TableWriterOperatorFactory::for_test_fixture_with_layouts(&node, state, WorkPages::ENGINE)
            .unwrap();
    let plan = Arc::get_mut(&mut factory.plan).unwrap();
    let error = state.error_state();
    plan.projection = Arc::new(ProjectionFactory {
        inner: plan.projection.clone(),
        events: events.clone(),
        error: error.clone(),
    });
    let role = factory.memory_role();
    assert_eq!(role, "TableWriterOperator");
    let measurement = error
        .execution_measurements()
        .unwrap()
        .driver_operator(node.node_id, role, role)
        .unwrap();
    let binding = state
        .query_memory()
        .unwrap()
        .clone()
        .for_operator(role, Some(measurement));
    let mut operator = factory.create_operator(1, 0);
    let construction = try_task_input_construction_factory(
        representation_construction_profile().unwrap(),
        None,
        error.clone(),
    )
    .unwrap();
    operator.set_construction_factory(construction.clone());
    let inputs = Inputs {
        source,
        schema: construction
            .create_compiled_chunk_schema(&input_layout)
            .unwrap(),
        factory: construction,
        allocator: Arc::new(AttributingAllocator::new(System)),
        ledger: Arc::new(Ledger::default()),
    };
    operator
        .prepare_with_memory(binding.operator_memory_context())
        .unwrap();
    let instance = binding
        .operator_memory_context()
        .unwrap()
        .context()
        .unwrap();
    assert_eq!(instance.consumer(), &MemoryConsumer::Named(role));
    assert_eq!(instance.task_key(), binding.memory_context().task_key());
    assert_ne!(instance.record_ref(), binding.memory_context().record_ref());
    events.instance.set(instance.record_ref()).unwrap();
    let local = state.clone().with_query_memory(Some(binding));
    operator.bind_runtime_state(&local).unwrap();
    assert!(Arc::ptr_eq(
        operator.kernel_for_test().runtime_error.as_ref().unwrap(),
        &error
    ));
    operator.activate(state).unwrap();
    (operator, inputs)
}

fn verify_delivery(chunks: Vec<Chunk>) {
    let mut kinds = Vec::new();
    for chunk in chunks {
        let columns = TableWriteRelationColumns::try_from_relation(&chunk).unwrap();
        for row in 0..chunk.len() {
            let kind = WriterRowKind::from_wire(columns.kinds.value(row)).unwrap();
            match kind {
                WriterRowKind::RowCount => assert_eq!(columns.row_counts.value(row), ROWS as i64),
                WriterRowKind::CommitFragment => {
                    assert_eq!(columns.fragments.value(row), b"mapped")
                }
                WriterRowKind::AggregatePartial => {
                    let count = chunk.column_by_slot_id(SlotId::new(10_000)).unwrap();
                    assert_eq!(
                        count
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap()
                            .value(row),
                        ROWS as i64
                    );
                }
            }
            kinds.push(kind);
        }
    }
    assert_eq!(
        kinds,
        [
            WriterRowKind::AggregatePartial,
            WriterRowKind::RowCount,
            WriterRowKind::CommitFragment
        ]
    );
}

fn write(
    state: &RuntimeState,
    operator: &mut TableWriterStep,
    input: Chunk,
    events: &Events,
    inputs: &Inputs,
    copies: u64,
) {
    TestDriver::new(operator, state)
        .input_without_output(input)
        .unwrap();
    events.wait("append");
    let (rows, bytes) = operator.kernel_for_test().writer.queued_usage();
    let config = AsyncWriterQueueConfig::default();
    assert_eq!(rows, ROWS);
    assert!(
        rows < config.max_rows
            && bytes >= BYTES
            && bytes < config.max_bytes
            && config.max_batches > 1
    );
    inputs.observe(
        state.query_memory().unwrap().memory_context(),
        "append",
        copies,
        0,
    );
    eprintln!("queue rows={rows} bytes={bytes}");
    events.release_append.notify_one();
    operator.finish_for_test(state).unwrap();
    let mut output = Vec::new();
    let deadline = Instant::now() + WAIT;
    loop {
        assert!(Instant::now() < deadline);
        let result = operator.drive_for_test(state).unwrap();
        if let Some(chunk) = result.output {
            output.push(chunk);
        }
        match result.next {
            NextStep::Wait(wait) => assert!(poll_until(|| wait.is_ready(), WAIT)),
            NextStep::Finished => break,
            NextStep::Runnable => (),
            NextStep::NeedInput => panic!("writer requested another page after EOS"),
        }
    }
    verify_delivery(output);
    assert!(state.error().is_none());
}

fn run(source: Source, case: Case, limit: u64) -> u64 {
    let (state, physical) = task_state(limit);
    let binding = state.query_memory().unwrap();
    let task = binding.memory_context();
    let query = task.query();
    let events = Arc::new(Events::default());
    eprintln!(
        "case={case:?} source={source:?} rows={ROWS} capacity={BYTES} limit={limit} queue={:?} control={:?}",
        AsyncWriterQueueConfig::default(),
        state.error_state().task_identity()
    );
    let (mut operator, inputs) = task
        .run(|| writer(&state, physical, &events, source))
        .unwrap();
    events.wait("open");
    inputs.observe(task, "opened", 0, 0);
    let original = task.run(|| inputs.make(task, None)).unwrap();
    let pointer = address(original.record_batch());
    inputs.observe(task, "original", 1, 0);
    binding.check_live_limit().unwrap();
    let (input, held) = match case {
        Case::Exclusive => (original, None),
        Case::Shared => {
            let alias = original.clone();
            assert_eq!(address(alias.record_batch()), pointer);
            assert_eq!(
                alias.source_authority().owner_identity(),
                original.source_authority().owner_identity()
            );
            (original, Some(alias))
        }
        Case::Copy => {
            let copy = task.run(|| inputs.make(task, Some(&original))).unwrap();
            assert_ne!(address(copy.record_batch()), pointer);
            if source == Source::Connector {
                assert_ne!(
                    copy.source_authority().owner_identity(),
                    original.source_authority().owner_identity()
                );
            }
            inputs.observe(task, "both", 2, 0);
            (copy, Some(original))
        }
    };
    events.input.set(address(input.record_batch())).unwrap();
    let refused = case == Case::Copy && limit == LIMIT;
    if refused {
        let cause = task.check_limit().unwrap_err();
        assert_eq!(cause.limit_bytes, limit);
        assert_eq!(cause.delta_bytes, PHYSICAL);
        assert!(cause.allocated_bytes <= limit as i64);
        assert!(cause.allocated_bytes + PHYSICAL as i64 > limit as i64);
        let failure = binding.check_live_limit().unwrap_err();
        eprintln!("first={cause:?}");
        assert!(state.error().is_none());
        state.error_state().set_error(failure.clone());
        operator.begin_exit(ExitReason::Failed).unwrap();
        assert!(state.error().unwrap().same_occurrence(&failure));
        drop(input);
    } else {
        binding.check_live_limit().unwrap();
        task.run(|| {
            write(
                &state,
                &mut operator,
                input,
                &events,
                &inputs,
                if case == Case::Copy { 2 } else { 1 },
            )
        })
        .unwrap();
        operator.begin_exit(ExitReason::Finished).unwrap();
    }
    wait_for_exit(&mut operator).unwrap();
    assert!(operator.kernel_for_test().writer.actor_exited());
    assert_eq!(operator.kernel_for_test().writer.queued_usage(), (0, 0));
    drop(operator);
    let calls = events.calls.lock().unwrap();
    let expected: &[&str] = if refused {
        &["open", "abort", "drop"]
    } else {
        &[
            "open", "project", "append", "returned", "prepare", "seal", "observed", "drop",
        ]
    };
    assert_eq!(calls.as_slice(), expected);
    let error = state.error_state();
    let measurements = error.execution_measurements().unwrap();
    let written = measurements.snapshot();
    if !refused {
        assert_eq!(written.written_rows, Some(ROWS as u64));
        assert_eq!(written.logical_written_bytes, Some(BYTES as u64));
    }
    let (rows, truncated) = measurements.operator_snapshot();
    assert!(!truncated);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].operator().as_str(), "TableWriterOperator");
    assert!(rows[0].peak_memory_bytes().unwrap() >= 600);
    eprintln!(
        "actor exited, calls={calls:?} writer_peak={:?}",
        rows[0].peak_memory_bytes()
    );
    inputs.observe(
        task,
        "exit",
        u64::from(held.is_some()),
        usize::from(case != Case::Shared),
    );
    if let Some(last) = held {
        assert_eq!(address(last.record_batch()), pointer);
        std::thread::spawn(move || {
            drop(last);
            flush_current();
        })
        .join()
        .unwrap();
    }
    inputs.observe(task, "released", 0, if case == Case::Copy { 2 } else { 1 });
    drop(inputs);
    let runtime = state.execution_runtime().unwrap();
    runtime.shutdown_sink_io().unwrap();
    runtime.shutdown_driver_execution().unwrap();
    query.peak_bytes()
}

fn compare(source: Source) {
    // Measure all successful paths before using the same lower query budget.
    // The allocator counters isolate the exact input bytes even when the
    // executable also attributes auxiliary allocations to the same Task.
    for case in [Case::Exclusive, Case::Shared, Case::Copy] {
        let peak = run(source, case, HIGH);
        if case == Case::Copy {
            assert!(peak > LIMIT);
        } else {
            assert!(peak < LIMIT);
        }
    }
    for case in [Case::Exclusive, Case::Shared, Case::Copy] {
        run(source, case, LIMIT);
    }
}

/// No receipt owns these Arrow buffers. The actor must write one physical
/// allocation once, keep the alias live past exit and refuse only a real copy.
#[test]
fn writer_projection_backing_native() {
    compare(Source::Native);
}

/// The same physical observations must hold with a real ReaderOutput token.
/// Neither the queue nor a peer alias may shorten its final-owner lifetime.
#[test]
fn writer_projection_backing_connector() {
    compare(Source::Connector);
}
