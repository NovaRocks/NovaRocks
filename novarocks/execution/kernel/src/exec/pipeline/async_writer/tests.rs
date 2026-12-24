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

//! White-box tests of the writer's private queue, actor frame and shared
//! terminal state, none of which the operator's public entries expose.

mod abort;
mod exit;
mod seal;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use arrow::array::{Array, ArrayRef, Int32Array};
use arrow::datatypes::{DataType, Field, Schema};
use novarocks_connector_api::connector::write_stack::{
    ConnectorBatchWriter, ConnectorCommitFragment, ConnectorOpenWriterRequest,
    ConnectorWriteExecution,
};
use novarocks_connector_api::connector::{
    ConnectorExecutionResources, ConnectorReservationBackend, ConnectorResourceCheckpoint,
    ConnectorResourceClass, ConnectorResourceLedger,
};
use novarocks_connector_types::{CatalogHandle, ConnectorError, ConnectorErrorKind};

use super::*;
use crate::exec::operators::table_writer::tests::{
    catalog_handle, request_context, target, writer_handle,
};
use crate::exec::pipeline::operator::ExitProgress;
use crate::runtime::layout_probe::LayoutProbe;
use crate::runtime::{ExecutionRuntime, ExecutionRuntimeConfig};

#[derive(Default)]
struct Calls {
    opened: AtomicUsize,
    append_started: AtomicUsize,
    appended: AtomicUsize,
    finished: AtomicUsize,
    aborted: AtomicUsize,
}

struct ControlledExecution {
    catalog_handle: CatalogHandle,
    calls: Arc<Calls>,
    append_gate: Option<Arc<Notify>>,
    fail_append: bool,
    fail_abort: bool,
}

pub(crate) fn test_output(
    probe: &Arc<LayoutProbe>,
    bytes: usize,
) -> novarocks_connector_api::connector::ConnectorOutputMemoryToken {
    ConnectorExecutionResources::from_admitted_ledger(Arc::new(TrackerLedger {
        tracker: probe.clone(),
    }))
    .try_reserve(ConnectorResourceClass::ReaderOutput, bytes as u64)
    .unwrap()
    .into_output(bytes as u64)
    .unwrap()
}
struct TrackerLedger {
    tracker: Arc<LayoutProbe>,
}

pub(crate) fn connector_chunk_with_original_token(
    batch: RecordBatch,
    tracker: &Arc<LayoutProbe>,
) -> (crate::exec::chunk::Chunk, usize) {
    let bytes = batch
        .columns()
        .iter()
        .map(|array| array.get_array_memory_size())
        .sum::<usize>();
    let resources = ConnectorExecutionResources::from_admitted_ledger(Arc::new(TrackerLedger {
        tracker: Arc::clone(tracker),
    }));
    let token = resources
        .try_reserve(ConnectorResourceClass::ReaderOutput, bytes as u64)
        .unwrap()
        .into_output(bytes as u64)
        .unwrap();
    let slots = (0..batch.num_columns())
        .map(|ordinal| novarocks_local_program::SlotId(ordinal as u32 + 1))
        .collect::<Vec<_>>();
    let schema = crate::exec::chunk::ChunkSchema::try_ref_from_schema_and_slot_ids(
        batch.schema().as_ref(),
        &slots,
    )
    .unwrap();
    let mut chunk = crate::exec::chunk::Chunk::try_new_with_chunk_schema(batch, schema).unwrap();
    chunk.attach_connector_output_memory(token).unwrap();
    (chunk, bytes)
}

impl ConnectorResourceLedger for TrackerLedger {
    fn checkpoint(&self) -> Result<ConnectorResourceCheckpoint, ConnectorError> {
        Ok(ConnectorResourceCheckpoint::new(0))
    }

    fn try_reserve(
        &self,
        class: ConnectorResourceClass,
        bytes: u64,
    ) -> Result<Box<dyn ConnectorReservationBackend>, ConnectorError> {
        assert_eq!(class, ConnectorResourceClass::ReaderOutput);
        let bytes = i64::try_from(bytes).map_err(|_| {
            ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "test connector reservation exceeds i64",
            )
        })?;
        if let Err(error) = self.tracker.request(bytes) {
            self.tracker.release(bytes);
            return Err(ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                error.to_string(),
            ));
        }
        Ok(Box::new(TrackerReservation {
            tracker: Arc::clone(&self.tracker),
            bytes,
        }))
    }
}

struct TrackerReservation {
    tracker: Arc<LayoutProbe>,
    bytes: i64,
}

impl ConnectorReservationBackend for TrackerReservation {
    fn bytes(&self) -> u64 {
        u64::try_from(self.bytes).expect("non-negative test reservation")
    }

    fn try_grow(&mut self, additional: u64) -> Result<(), ConnectorError> {
        let additional = i64::try_from(additional).map_err(|_| {
            ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "test connector growth exceeds i64",
            )
        })?;
        if let Err(error) = self.tracker.request(additional) {
            self.tracker.release(additional);
            return Err(ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                error.to_string(),
            ));
        }
        self.bytes += additional;
        Ok(())
    }

    fn shrink_to(&mut self, bytes: u64) -> Result<(), ConnectorError> {
        let bytes = i64::try_from(bytes).map_err(|_| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "test connector shrink target exceeds i64",
            )
        })?;
        if bytes > self.bytes {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "test connector lease cannot grow through shrink",
            ));
        }
        self.tracker.release(self.bytes - bytes);
        self.bytes = bytes;
        Ok(())
    }
}

impl Drop for TrackerReservation {
    fn drop(&mut self) {
        self.tracker.release(self.bytes);
    }
}

fn connector_accounted_chunk(
    batch: RecordBatch,
    tracker: &Arc<LayoutProbe>,
) -> (crate::exec::chunk::Chunk, usize) {
    let reserved_bytes = batch
        .columns()
        .iter()
        .map(|column| column.get_array_memory_size())
        .sum::<usize>();
    let resources = ConnectorExecutionResources::from_admitted_ledger(Arc::new(TrackerLedger {
        tracker: Arc::clone(tracker),
    }));
    let output_memory = resources
        .try_reserve(
            ConnectorResourceClass::ReaderOutput,
            u64::try_from(reserved_bytes).expect("test reservation fits u64"),
        )
        .expect("reserve connector output")
        .into_output(u64::try_from(reserved_bytes).expect("test reservation fits u64"))
        .expect("freeze connector output reservation");
    let chunk_schema = crate::exec::chunk::ChunkSchema::try_ref_from_schema_and_slot_ids(
        batch.schema().as_ref(),
        &[novarocks_local_program::SlotId(1)],
    )
    .expect("connector chunk schema");
    let mut chunk = crate::exec::chunk::Chunk::try_new_with_chunk_schema(batch, chunk_schema)
        .expect("connector chunk");
    chunk
        .attach_connector_output_memory(output_memory)
        .expect("attach connector output owner");
    (chunk, reserved_bytes)
}

#[async_trait::async_trait]
impl ConnectorWriteExecution for ControlledExecution {
    fn catalog_handle(&self) -> &CatalogHandle {
        &self.catalog_handle
    }

    async fn open_writer(
        &self,
        _request: ConnectorOpenWriterRequest,
    ) -> Result<Box<dyn ConnectorBatchWriter>, ConnectorError> {
        self.calls.opened.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(ControlledWriter {
            calls: Arc::clone(&self.calls),
            append_gate: self.append_gate.clone(),
            fail_append: self.fail_append,
            fail_abort: self.fail_abort,
        }))
    }
}

struct ControlledWriter {
    calls: Arc<Calls>,
    append_gate: Option<Arc<Notify>>,
    fail_append: bool,
    fail_abort: bool,
}

#[async_trait::async_trait]
impl ConnectorBatchWriter for ControlledWriter {
    async fn append(&mut self, batch: RecordBatch) -> Result<(), ConnectorError> {
        self.calls.append_started.fetch_add(1, Ordering::Relaxed);
        if let Some(gate) = &self.append_gate {
            gate.notified().await;
        }
        if self.fail_append {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Internal,
                "injected append failure",
            ));
        }
        self.calls
            .appended
            .fetch_add(batch.num_rows(), Ordering::Relaxed);
        Ok(())
    }

    async fn finish(&mut self) -> Result<Vec<ConnectorCommitFragment>, ConnectorError> {
        self.calls.finished.fetch_add(1, Ordering::Relaxed);
        Ok(Vec::new())
    }

    async fn abort(&mut self) -> Result<(), ConnectorError> {
        self.calls.aborted.fetch_add(1, Ordering::Relaxed);
        if self.fail_abort {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Internal,
                "injected abort failure",
            ));
        }
        Ok(())
    }
}

fn runtime() -> Arc<ExecutionRuntime> {
    Arc::new(
        ExecutionRuntime::new(
            ExecutionRuntimeConfig {
                driver_threads: 1,
                driver_time_slice: crate::runtime::execution_runtime::DEFAULT_DRIVER_TIME_SLICE,
                exchange_send_buffer_bytes: 1024,
                partitioning_buffer_bytes:
                    crate::runtime::execution_runtime::DEFAULT_PARTITIONING_BUFFER_BYTES,
                local_exchange_buffer_bytes: 1024,
                runtime_filter_scan_wait_time_ms_override: None,
                runtime_filter_wait_timeout_ms_override: None,
                sink_io_worker_threads: 1,
                sink_io_max_blocking_threads: 1,
            },
            crate::runtime::execution_runtime::test_execution_function_set(),
            crate::runtime::execution_runtime::test_memory_manager(),
        )
        .expect("test execution runtime"),
    )
}

fn request() -> ConnectorOpenWriterRequest {
    ConnectorOpenWriterRequest {
        physical_written_bytes: None,
        resources: None,
        prepared: novarocks_connector_api::connector::write_stack::ConnectorPreparedWriter::new(
            writer_handle(),
            (),
        ),
        target: target(0),
        expected_schema: Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)])),
        physical:
            novarocks_connector_api::connector::write_stack::ConnectorWriterPhysicalContext::new(
                [1; 16], 2, [3; 16], 0, 0,
            ),
        context: request_context(),
    }
}

fn batch(rows: usize) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
    RecordBatch::try_new(
        schema,
        vec![Arc::new(Int32Array::from_iter_values(0..rows as i32)) as ArrayRef],
    )
    .expect("record batch")
}

pub(super) fn fixture_append_batch(batch: RecordBatch) -> WriterAppendBatch {
    let slots = (0..batch.num_columns())
        .map(|i| novarocks_local_program::SlotId::new(u32::try_from(i + 1).unwrap()))
        .collect::<Vec<_>>();
    let schema = crate::exec::chunk::ChunkSchema::try_ref_from_schema_and_slot_ids(
        batch.schema().as_ref(),
        &slots,
    )
    .expect("original accounting fixture schema");
    let projection = crate::exec::chunk::Chunk::try_new_with_chunk_schema(batch, schema)
        .expect("original accounting fixture batch")
        .into_batch_projection();
    WriterAppendBatch::from_fixture_projection(projection)
}

fn wait_until(predicate: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if predicate() {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(predicate(), "condition did not become true before timeout");
}

/// Wait for the actor's return and take the one failure its exit delivers.
fn joined_failure<O: Send + 'static>(owner: &mut AsyncWriterOwner<O>) -> Option<ExecutionFailure> {
    wait_until(|| owner.actor_exited());
    let first = owner.observe_actor_exit();
    assert!(matches!(first.progress, ExitProgress::Exited));
    let next = owner.observe_actor_exit();
    assert!(matches!(next.progress, ExitProgress::Exited));
    assert!(next.failure.is_none(), "an exit failure is delivered once");
    first.failure.map(|failure| match failure {
        ExitFailure::Cleanup(failure) => failure,
        ExitFailure::Required(_) => panic!("an exit failure is always cleanup"),
    })
}

fn abort_error_kind(failure: &ExecutionFailure) -> ConnectorErrorKind {
    let crate::runtime::task::ExecutionFailureCause::Connector(source) = failure.cause() else {
        panic!("an abort error keeps its connector cause");
    };
    assert_eq!(source.operation(), ConnectorOperation::AbortWriter);
    source.cause().kind()
}

fn owner(
    calls: Arc<Calls>,
    append_gate: Option<Arc<Notify>>,
    fail_append: bool,
    fail_abort: bool,
    config: AsyncWriterQueueConfig,
) -> (
    AsyncWriterOwner<u64>,
    Arc<RuntimeErrorState>,
    Arc<LayoutProbe>,
    Arc<ExecutionRuntime>,
) {
    let execution = Arc::new(ControlledExecution {
        catalog_handle: catalog_handle(),
        calls,
        append_gate,
        fail_append,
        fail_abort,
    });
    let error = Arc::new(RuntimeErrorState::default());
    let tracker = LayoutProbe::new("async-writer-test");
    let mut owner =
        AsyncWriterOwner::new(execution, request(), config, Box::new(|rows, _| Ok(rows)));
    let runtime = runtime();
    owner
        .bind(
            runtime.services().sink_io().clone(),
            Arc::clone(&error),
            None,
        )
        .expect("bind async writer");
    (owner, error, tracker, runtime)
}

#[test]
fn reserved_rows_at_counter_extent_backpressure_without_mutation_or_materialization() {
    let execution = Arc::new(ControlledExecution {
        catalog_handle: catalog_handle(),
        calls: Arc::new(Calls::default()),
        append_gate: None,
        fail_append: false,
        fail_abort: false,
    });
    let config = AsyncWriterQueueConfig {
        max_batches: 2,
        max_rows: usize::MAX,
        max_bytes: 2,
        abort_timeout: Duration::from_secs(1),
    };
    let owner = AsyncWriterOwner::new(execution, request(), config, Box::new(|rows, _| Ok(rows)));
    // A reservation precedes materialization; no huge payload or I/O task is needed.
    let reserved = owner.try_reserve_input(usize::MAX, 0, None, 0, 0).unwrap();
    assert!(!owner.can_accept());
    let error = match owner.try_reserve_input(1, 0, None, 0, 0) {
        Ok(_) => panic!("overflowing queue rows were accepted"),
        Err(error) => error,
    };
    assert!(
        matches!(error.cause(), crate::runtime::task::ExecutionFailureCause::Writer(cause)
        if matches!(cause.cause(), WriterFailure::QueueCapacity {
            dimension: ResourceDimension::Positions, incoming: 1, live: usize::MAX, limit: usize::MAX,
        }))
    );
    assert_eq!(owner.queued_usage(), (usize::MAX, 0));
    drop(reserved);
    assert_eq!(owner.queued_usage(), (0, 0));
}

#[test]
fn observed_actor_cause_survives_later_admission_and_finish_without_new_occurrence() {
    let execution = Arc::new(ControlledExecution {
        catalog_handle: catalog_handle(),
        calls: Arc::new(Calls::default()),
        append_gate: None,
        fail_append: false,
        fail_abort: false,
    });
    let mut owner = AsyncWriterOwner::new(
        execution,
        request(),
        AsyncWriterQueueConfig::default(),
        Box::new(|rows, _| Ok(rows)),
    );
    let original: ExecutionFailure = ConnectorCallFailure::new(
        ConnectorOperation::AppendWriter,
        ConnectorError::new(
            ConnectorErrorKind::ResourceExhausted,
            "original connector bound",
        ),
    )
    .into();
    owner
        .shared
        .set_error(original.clone(), &RuntimeErrorState::default());
    let admission = match owner.try_reserve_input(1, 1, None, 0, 1) {
        Ok(_) => panic!("failed writer accepted a reservation"),
        Err(error) => error,
    };
    let finish = owner.request_finish().unwrap_err();
    assert!(admission.same_occurrence(&original));
    assert!(finish.same_occurrence(&original));
    assert_eq!(owner.queued_usage(), (0, 0));
}

#[test]
fn stopped_append_resumes_on_another_thread_with_its_original_task_memory_until_exit() {
    use crate::runtime::query_memory::test_task_memory_context;
    use novarocks_failure_types::FailureProjection;
    use novarocks_memory::MemoryConsumer;
    use novarocks_memory::attribution::{ATTRIBUTION_TOKEN_BYTES, AttributingAllocator};
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::future::{Future, poll_fn};
    use std::ptr::NonNull;
    use std::task::{Context, Poll};

    const LIMIT: u64 = 512 * 1024;
    const PHYSICAL: u64 = (1024 + ATTRIBUTION_TOKEN_BYTES) as u64;
    struct Allocation {
        pointer: NonNull<u8>,
        layout: Layout,
        allocator: Arc<AttributingAllocator<System>>,
    }
    // SAFETY: both poll workers transfer sole access to the retained bytes.
    unsafe impl Send for Allocation {}
    impl Drop for Allocation {
        fn drop(&mut self) {
            // SAFETY: the actual backing is released exactly once here.
            unsafe { self.allocator.dealloc(self.pointer.as_ptr(), self.layout) };
        }
    }
    fn allocate(allocator: &Arc<AttributingAllocator<System>>) -> Allocation {
        let layout = Layout::from_size_align(1024, 8).unwrap();
        // SAFETY: the holder has the original successful layout and address.
        let pointer = NonNull::new(unsafe { allocator.alloc(layout) }).unwrap();
        Allocation {
            pointer,
            layout,
            allocator: allocator.clone(),
        }
    }
    struct PendingAppend {
        allocator: Arc<AttributingAllocator<System>>,
        polls: usize,
    }
    #[async_trait::async_trait]
    impl ConnectorBatchWriter for PendingAppend {
        async fn append(&mut self, _: RecordBatch) -> Result<(), ConnectorError> {
            let mut backing = None;
            poll_fn(|_| {
                self.polls += 1;
                match self.polls {
                    1 => Poll::Pending,
                    2 => {
                        backing = Some(allocate(&self.allocator));
                        Poll::Pending
                    }
                    3 => {
                        drop(backing.take());
                        Poll::Ready(Ok(()))
                    }
                    _ => panic!("an already-exited append was polled again"),
                }
            })
            .await
        }
        async fn finish(&mut self) -> Result<Vec<ConnectorCommitFragment>, ConnectorError> {
            panic!("a stopped append cannot start another command")
        }
        async fn abort(&mut self) -> Result<(), ConnectorError> {
            Ok(())
        }
    }

    let memory = test_task_memory_context(LIMIT);
    let sibling_scope = memory.open_peer(MemoryConsumer::Stage(2)).unwrap();
    // Open at the exact limit. The sibling reports its real allocation.
    let mut growth = memory.growth();
    growth.set_bytes(LIMIT).unwrap();
    let allocator = Arc::new(AttributingAllocator::new(System));
    let mut writer = PendingAppend {
        allocator: allocator.clone(),
        polls: 0,
    };
    let memory = &memory;
    let query = memory.query();
    let shared = &WriterShared::<()>::new();
    let signal = &RuntimeErrorState::default();
    let mut delivery = ActorProducerDelivery::for_owner(Some(memory));
    let input = RecordBatch::new_empty(Arc::new(Schema::empty()));
    let writer_ref = &mut writer;
    let mut call = Box::pin(await_supervised(
        move || writer_ref.append(input),
        shared,
        signal,
        WriterPhase::Append,
        false,
        &mut delivery,
        ReadyDelivery::Settle,
    ));
    let waker = futures::task::noop_waker_ref();
    assert!(
        call.as_mut()
            .poll(&mut Context::from_waker(waker))
            .is_pending()
    );
    let sibling = sibling_scope.run(|| allocate(&allocator)).unwrap();
    let cause = memory.check_limit().unwrap_err();
    assert_eq!(
        (cause.allocated_bytes, cause.delta_bytes),
        (LIMIT as i64, PHYSICAL)
    );
    let frozen_peak = query.peak_bytes();
    assert_eq!(frozen_peak, LIMIT + PHYSICAL);

    std::thread::scope(|thread| {
        thread
            .spawn(move || {
                let mut context = Context::from_waker(futures::task::noop_waker_ref());
                assert!(call.as_mut().poll(&mut context).is_pending());
                assert_eq!(query.accounted_bytes(), (frozen_peak + PHYSICAL) as i64);
                assert_eq!(query.peak_bytes(), frozen_peak + PHYSICAL);
                assert_eq!(memory.check_limit(), Err(cause));
                assert!(signal.error().is_some_and(|error| {
                    error.failure_fact().class() == novarocks_failure_types::FailureClass::Resource
                }));
                assert!(matches!(
                    call.as_mut().poll(&mut context),
                    Poll::Ready(AwaitResult::Completed(Ok(())))
                ));
                assert_eq!(query.accounted_bytes(), frozen_peak as i64);
                assert_eq!(memory.check_limit(), Err(cause));
            })
            .join()
            .unwrap();
    });
    assert_eq!(writer.polls, 3);
    assert!(shared.result.lock().unwrap().is_none());
    drop(sibling);
    assert_eq!(query.accounted_bytes(), LIMIT as i64);
    drop(growth);
    assert_eq!(query.pool().accounted_bytes(), 0);
    assert_eq!(allocator.snapshot().live_bytes, 0);
}

#[test]
fn typed_append_custody_survives_pending_connector_future_until_success_or_abort_exit() {
    use crate::exec::chunk::{Chunk, typed_fixture};
    use crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory;
    use novarocks_scalar_types::{FunctionValueType, ValueTypeStorageLifetime};
    for abort in [false, true] {
        let calls = Arc::new(Calls::default());
        let gate = Arc::new(Notify::new());
        let (mut writer, error, tracker, _runtime) = owner(
            calls.clone(),
            Some(gate.clone()),
            false,
            false,
            AsyncWriterQueueConfig::default(),
        );
        let factory = try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            tracker.clone(),
            error.clone(),
        )
        .unwrap();
        let source = batch(3);
        let declared = typed_fixture::layout(
            source.schema(),
            &[novarocks_local_program::SlotId::new(1)],
            &[FunctionValueType::new(DataType::Int32, false)],
        );
        let schema = factory.create_compiled_chunk_schema(&declared).unwrap();
        let input_owner = factory.begin_typed_construction(&schema).unwrap();
        let input = Chunk::try_new_typed_record_batch_owned_observed::<ConstructionFailure, _, _>(
            source,
            schema.clone(),
            ValueTypeStorageLifetime::pure(),
            input_owner.storage_lifetime(),
            |layout| input_owner.request(layout),
            |step| input_owner.observe(0, &[], step),
        )
        .unwrap();
        let projection = input.into_batch_projection();
        let bytes = crate::exec::chunk::record_batch_bytes(projection.record_batch());
        let reservation = writer.try_reserve_input(3, bytes, None, 0, bytes).unwrap();
        let copy_owner = factory
            .begin_typed_construction(projection.chunk_schema())
            .unwrap();
        let append = WriterAppendBatch::try_new(projection, copy_owner.as_ref()).unwrap();
        let weak_factory = Arc::downgrade(&factory);
        drop((copy_owner, input_owner, schema, declared, factory));
        assert!(
            weak_factory.upgrade().is_none(),
            "queued custody must not retain the factory"
        );
        // Scope/factory control and model objects are transient. Measure
        // the actual durable queue obligation only after those exit.
        let pending_current = tracker.current();
        assert!(
            pending_current > i64::try_from(bytes).unwrap(),
            "real schema/wrapper/copy responsibility is distinct from payload queue accounting"
        );
        reservation.send(append).unwrap();
        wait_until(|| calls.append_started.load(Ordering::Relaxed) == 1);
        assert_eq!(
            tracker.current(),
            pending_current,
            "the actual pending append still owns the finite projection and connector-copy responsibility"
        );
        assert_eq!(writer.queued_usage(), (3, bytes));
        if abort {
            writer.request_abort();
            assert!(!writer.actor_exited());
            assert_eq!(tracker.current(), pending_current);
            assert_eq!(writer.queued_usage(), (3, bytes));
            gate.notify_one();
            wait_until(|| writer.actor_exited());
            assert_eq!(calls.aborted.load(Ordering::Relaxed), 1);
            assert_eq!(calls.appended.load(Ordering::Relaxed), 3);
            assert_eq!(calls.finished.load(Ordering::Relaxed), 0);
        } else {
            gate.notify_one();
            wait_until(|| writer.queued_usage() == (0, 0));
            assert_eq!(tracker.current(), 0);
            writer.request_finish().unwrap();
            wait_until(|| writer.actor_exited());
            assert_eq!(writer.take_output(), Some(3));
            assert_eq!(calls.appended.load(Ordering::Relaxed), 3);
            assert_eq!(calls.finished.load(Ordering::Relaxed), 1);
        }
        assert_eq!(
            tracker.current(),
            0,
            "actual final exit releases every finite input holder"
        );
        assert!(error.error().is_none());
    }
}

#[test]
fn slow_append_holds_exact_rows_bytes_and_backpressures_until_release() {
    let calls = Arc::new(Calls::default());
    let gate = Arc::new(Notify::new());
    let config = AsyncWriterQueueConfig {
        max_batches: 1,
        max_rows: 4,
        max_bytes: 1024,
        abort_timeout: Duration::from_secs(1),
    };
    let (mut owner, error, tracker, _runtime) = owner(
        Arc::clone(&calls),
        Some(Arc::clone(&gate)),
        false,
        false,
        config,
    );
    let input = batch(3);
    let bytes = crate::exec::chunk::record_batch_bytes(&input);
    owner.enqueue(input, bytes).expect("first append");
    assert_eq!(owner.queued_usage(), (3, bytes));
    assert!(!owner.can_accept());
    assert_eq!(tracker.allocated(), 0);
    assert!(owner.enqueue(batch(1), 4).is_err());

    gate.notify_one();
    wait_until(|| owner.can_accept());
    assert_eq!(owner.queued_usage(), (0, 0));
    assert_eq!(tracker.current(), 0);
    owner.request_finish().expect("finish request");
    wait_until(|| owner.has_output());
    assert_eq!(owner.take_output(), Some(3));
    assert_eq!(calls.finished.load(Ordering::Relaxed), 1);
    assert!(error.error().is_none());
}

#[test]
fn oversized_page_crosses_queue_threshold_and_drains_normally() {
    let calls = Arc::new(Calls::default());
    let gate = Arc::new(Notify::new());
    let config = AsyncWriterQueueConfig {
        max_bytes: 8 * 1024 * 1024,
        ..AsyncWriterQueueConfig::default()
    };
    let (mut writer, error, tracker, _runtime) = owner(
        Arc::clone(&calls),
        Some(Arc::clone(&gate)),
        false,
        false,
        config,
    );
    let small = batch(1);
    let small_bytes = crate::exec::chunk::record_batch_bytes(&small);
    writer.enqueue(small, small_bytes).unwrap();
    assert!(writer.can_accept());

    let rows = 4 * 1024 * 1024 + 1;
    let oversized = batch(rows);
    let bytes = crate::exec::chunk::record_batch_bytes(&oversized);
    assert!(bytes > 16 * 1024 * 1024);
    writer.enqueue(oversized, bytes).unwrap();
    assert_eq!(writer.queued_usage(), (rows + 1, bytes + small_bytes));
    assert!(!writer.can_accept());

    gate.notify_one();
    wait_until(|| writer.queued_usage() == (rows, bytes));
    assert!(!writer.can_accept());
    gate.notify_one();
    wait_until(|| writer.can_accept());
    assert_eq!(writer.queued_usage(), (0, 0));
    assert_eq!(tracker.current(), 0);
    writer.request_finish().unwrap();
    wait_until(|| writer.has_output());
    assert_eq!(writer.take_output(), Some(u64::try_from(rows + 1).unwrap()));
    assert!(error.error().is_none());
}

#[test]
fn query_memory_limit_rejects_queue_admission_without_leaking_reservation() {
    let calls = Arc::new(Calls::default());
    let gate = Arc::new(Notify::new());
    let config = AsyncWriterQueueConfig {
        max_batches: 1,
        max_rows: 4,
        max_bytes: 1024,
        abort_timeout: Duration::from_secs(1),
    };
    let (mut owner, _error, _, _runtime) = owner(calls, Some(gate), false, false, config);
    use novarocks_memory::{
        AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer,
        attribution::AttributingAllocator,
    };
    use std::alloc::{GlobalAlloc, Layout, System};
    let manager = LocalMemoryManager::for_worker(1 << 26, 0, 1024).unwrap();
    let query = manager.open_query(ExternalRef::new(1, 2), None).unwrap();
    let task = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    owner.memory = Some(task.clone());
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(32 * 1024, 8).unwrap();
    // SAFETY: return the original nonzero block with the same layout below.
    let block = task.run(|| unsafe { allocator.alloc(layout) }).unwrap();
    assert!(!block.is_null());
    use novarocks_failure_types::FailureProjection;
    let first = task.check_limit().unwrap_err();
    let input = batch(3);
    let bytes = crate::exec::chunk::record_batch_bytes(&input);
    let failure = owner.enqueue(input, bytes).unwrap_err();
    unsafe { allocator.dealloc(block, layout) };
    assert_eq!(task.accounted_bytes(), 0);
    assert_eq!(owner.queued_usage(), (0, 0));
    assert_eq!(
        failure.failure_fact(),
        ExecutionFailure::task_memory_limit(&task, first).failure_fact()
    );
}

#[test]
fn zero_copy_projection_transfers_existing_charge_without_false_oom() {
    let calls = Arc::new(Calls::default());
    let gate = Arc::new(Notify::new());
    let config = AsyncWriterQueueConfig {
        max_batches: 1,
        max_rows: 4,
        max_bytes: 1024,
        abort_timeout: Duration::from_secs(1),
    };
    let (mut owner, error, tracker, _runtime) =
        owner(calls, Some(Arc::clone(&gate)), false, false, config);
    let input = batch(3);
    let bytes = crate::exec::chunk::record_batch_bytes(&input);
    tracker.reject_above(i64::try_from(bytes).unwrap());
    let chunk_schema = crate::exec::chunk::ChunkSchema::try_ref_from_schema_and_slot_ids(
        input.schema().as_ref(),
        &[novarocks_local_program::SlotId(1)],
    )
    .unwrap();
    let mut chunk =
        crate::exec::chunk::Chunk::try_new_with_chunk_schema(input.clone(), chunk_schema).unwrap();
    chunk.attach_test_source(&tracker);
    let accounting = chunk.take_memory_lease();

    owner
        .enqueue_with_accounting(input, bytes, accounting, bytes, 0)
        .expect("the existing Arrow charge transfers into the writer queue");
    drop(chunk);
    assert_eq!(tracker.current(), i64::try_from(bytes).unwrap());
    assert_eq!(tracker.peak(), i64::try_from(bytes).unwrap());

    gate.notify_one();
    wait_until(|| owner.queued_usage() == (0, 0));
    assert_eq!(tracker.current(), 0);
    owner.request_finish().unwrap();
    wait_until(|| owner.has_output());
    assert!(error.error().is_none());
}

fn compiled_writer_source_loan(connector: bool) {
    use crate::exec::chunk::{record_batch_additional_bytes, record_batch_shared_owner_bytes};
    use crate::exec::expr::fixtures::{RandArgument, input_chunk, program};
    use crate::exec::operators::compiled_expression::{
        InputAdapterObserver, assert_original_chunk_input,
    };
    use crate::exec::operators::compiled_writer::source_loan_test_projector;
    use arrow::{
        array::Int64Array,
        buffer::{Buffer, ScalarBuffer},
    };
    use novarocks_scalar_types::{
        ValueTypeStorageHold, owned_resources::layout::LayoutResourceError,
    };

    struct SourceValues {
        values: Box<[i64]>,
        drops: Arc<AtomicUsize>,
    }
    impl Drop for SourceValues {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }
    struct Creator {
        _bytes: Vec<u8>,
        drops: Arc<AtomicUsize>,
    }
    impl ValueTypeStorageHold for Creator {}
    impl Drop for Creator {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }
    struct CountedLedger {
        inner: TrackerLedger,
        drops: Arc<AtomicUsize>,
    }
    struct CountedReservation {
        inner: Box<dyn ConnectorReservationBackend>,
        drops: Arc<AtomicUsize>,
    }
    impl ConnectorResourceLedger for CountedLedger {
        fn checkpoint(&self) -> Result<ConnectorResourceCheckpoint, ConnectorError> {
            self.inner.checkpoint()
        }
        fn try_reserve(
            &self,
            class: ConnectorResourceClass,
            bytes: u64,
        ) -> Result<Box<dyn ConnectorReservationBackend>, ConnectorError> {
            Ok(Box::new(CountedReservation {
                inner: self.inner.try_reserve(class, bytes)?,
                drops: self.drops.clone(),
            }))
        }
    }
    impl ConnectorReservationBackend for CountedReservation {
        fn bytes(&self) -> u64 {
            self.inner.bytes()
        }
        fn try_grow(&mut self, bytes: u64) -> Result<(), ConnectorError> {
            self.inner.try_grow(bytes)
        }
        fn shrink_to(&mut self, bytes: u64) -> Result<(), ConnectorError> {
            self.inner.shrink_to(bytes)
        }
    }
    impl Drop for CountedReservation {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[derive(Default)]
    struct Appended {
        values: Option<Vec<Option<i64>>>,
        nullable: Option<bool>,
        schema_matches: Option<bool>,
        last_alias: Option<Buffer>,
    }
    struct LoanExecution {
        catalog: CatalogHandle,
        calls: Arc<Calls>,
        gate: Arc<Notify>,
        appended: Arc<Mutex<Appended>>,
    }
    struct LoanWriter {
        schema: Arc<Schema>,
        calls: Arc<Calls>,
        gate: Arc<Notify>,
        appended: Arc<Mutex<Appended>>,
    }
    #[async_trait::async_trait]
    impl ConnectorWriteExecution for LoanExecution {
        fn catalog_handle(&self) -> &CatalogHandle {
            &self.catalog
        }
        async fn open_writer(
            &self,
            request: ConnectorOpenWriterRequest,
        ) -> Result<Box<dyn ConnectorBatchWriter>, ConnectorError> {
            self.calls.opened.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(LoanWriter {
                schema: request.expected_schema,
                calls: self.calls.clone(),
                gate: self.gate.clone(),
                appended: self.appended.clone(),
            }))
        }
    }
    #[async_trait::async_trait]
    impl ConnectorBatchWriter for LoanWriter {
        async fn append(&mut self, batch: RecordBatch) -> Result<(), ConnectorError> {
            self.calls.append_started.fetch_add(1, Ordering::SeqCst);
            self.gate.notified().await;
            let array = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            // Create this alias only after the append gate. It cannot mask
            // loss of queue/future custody while the connector is pending.
            let mut appended = self.appended.lock().unwrap();
            appended.values = Some(array.iter().collect());
            appended.nullable = Some(batch.schema().field(0).is_nullable());
            appended.schema_matches = Some(batch.schema().as_ref() == self.schema.as_ref());
            appended.last_alias = Some(array.values().inner().clone());
            self.calls
                .appended
                .fetch_add(batch.num_rows(), Ordering::SeqCst);
            Ok(())
        }
        async fn finish(&mut self) -> Result<Vec<ConnectorCommitFragment>, ConnectorError> {
            self.calls.finished.fetch_add(1, Ordering::SeqCst);
            Ok(Vec::new())
        }
        async fn abort(&mut self) -> Result<(), ConnectorError> {
            self.calls.aborted.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    struct ReleaseGate(Arc<Notify>);
    impl Drop for ReleaseGate {
        fn drop(&mut self) {
            self.0.notify_one();
        }
    }

    let program = program(RandArgument::Input, false);
    let mut input = input_chunk(&program, vec![Some(42), None, Some(7)]);
    let mut open_request = request();
    open_request.expected_schema = Arc::new(Schema::new(vec![
        input.record_batch().schema().field(1).clone(),
    ]));
    let calls = Arc::new(Calls::default());
    let gate = Arc::new(Notify::new());
    let appended = Arc::new(Mutex::new(Appended::default()));
    let error = Arc::new(RuntimeErrorState::default());
    let tracker = LayoutProbe::new("compiled writer finite source custody");
    // This functional fixture admits finite construction metadata and the
    // existing fallback. It does not assert the retired exact S/peak model.
    tracker.reject_above(64 * 1024 * 1024);
    let execution = Arc::new(LoanExecution {
        catalog: catalog_handle(),
        calls: calls.clone(),
        gate: gate.clone(),
        appended: appended.clone(),
    });
    let runtime = runtime();
    let mut owner = AsyncWriterOwner::new(
        execution,
        open_request,
        AsyncWriterQueueConfig {
            max_batches: 1,
            max_rows: 4,
            max_bytes: 4096,
            abort_timeout: Duration::from_secs(1),
        },
        Box::new(|rows, _| Ok(rows)),
    );
    owner
        .bind(runtime.services().sink_io().clone(), error.clone(), None)
        .unwrap();
    let _release = ReleaseGate(gate.clone());
    let values_drops = Arc::new(AtomicUsize::new(0));
    let creator_drops = Arc::new(AtomicUsize::new(0));
    let connector_drops = Arc::new(AtomicUsize::new(0));
    let values = Arc::new(SourceValues {
        values: vec![42_i64, 0, 7].into_boxed_slice(),
        drops: values_drops.clone(),
    });
    let values_weak = Arc::downgrade(&values);
    let pointer = std::ptr::NonNull::new(values.values.as_ptr().cast_mut().cast::<u8>()).unwrap();
    let bytes = values.values.len() * std::mem::size_of::<i64>();
    // SAFETY: SourceValues retains this initialized, aligned i64 region
    // until the last real Arrow buffer alias drops its custom owner.
    let buffer = unsafe { Buffer::from_custom_allocation(pointer, bytes, values) };
    let source_array: ArrayRef = Arc::new(Int64Array::new(
        ScalarBuffer::new(buffer, 0, 3),
        input.record_batch().column(1).nulls().cloned(),
    ));
    let replacement = RecordBatch::try_new(
        input.record_batch().schema(),
        vec![
            input.record_batch().column(0).clone(),
            source_array,
            input.record_batch().column(2).clone(),
        ],
    )
    .unwrap();
    input.replace_record_batch_for_test(replacement);
    let creator = Arc::new(Creator {
        _bytes: vec![0x5a; 32 * 1024],
        drops: creator_drops.clone(),
    });
    let creator_weak = Arc::downgrade(&creator);
    let storage = ValueTypeStorageLifetime::held(creator);
    input = input
        .retaining_array_type_storage_observed::<LayoutResourceError>(&storage, |_| Ok(()))
        .unwrap();
    drop(storage);
    if connector {
        let resources =
            ConnectorExecutionResources::from_admitted_ledger(Arc::new(CountedLedger {
                inner: TrackerLedger {
                    tracker: tracker.clone(),
                },
                drops: connector_drops.clone(),
            }));
        let bytes = input
            .record_batch()
            .columns()
            .iter()
            .map(|a| a.get_array_memory_size())
            .sum::<usize>();
        let token = resources
            .try_reserve(ConnectorResourceClass::ReaderOutput, bytes as u64)
            .unwrap()
            .into_output(bytes as u64)
            .unwrap();
        input.attach_connector_output_memory(token).unwrap();
    } else {
        input.attach_test_source(&tracker);
    }
    let expected_owner = input.source_authority().owner_identity();
    let expected_counts = input.source_authority().strong_counts();
    let expected_array = Arc::as_ptr(input.record_batch().column(1)) as *const () as usize;
    let seen = Arc::new(Mutex::new(None));
    let observed = seen.clone();
    let observer: Arc<InputAdapterObserver> = Arc::new(move |chunk, input| {
        assert_original_chunk_input(chunk, input);
        let array = input.batch().column(1);
        let source = chunk.source_authority();
        assert!(source.is_attached());
        let mut seen = observed.lock().unwrap();
        assert!(
            seen.is_none(),
            "this fixture adapts exactly one checked root"
        );
        *seen = Some((
            Arc::as_ptr(array) as *const () as usize,
            source.owner_identity(),
            source.strong_counts(),
        ));
    });
    let mut projector = source_loan_test_projector(program, Some(observer));
    let output = projector.project(&input).unwrap();
    assert_eq!(
        *seen.lock().unwrap(),
        Some((expected_array, expected_owner, expected_counts))
    );
    assert!(output.chunk_schema().is_typed());
    assert_eq!(
        output.chunk_schema().slots()[0]
            .typed_binding()
            .value_type(),
        input.chunk_schema().slots()[1].typed_binding().value_type()
    );
    assert_eq!(
        output.chunk_schema().slots()[0].data_type(),
        &DataType::Int64
    );
    assert!(output.chunk_schema().slots()[0].nullable());
    assert_eq!(
        output
            .record_batch()
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some(42), None, Some(7)]
    );
    let retained = crate::exec::chunk::record_batch_bytes(output.record_batch());
    let shared = record_batch_shared_owner_bytes(output.record_batch(), input.record_batch());
    let additional = record_batch_additional_bytes(output.record_batch(), input.record_batch());
    let lease = input.take_memory_lease();
    let reservation = owner
        .try_reserve_input(output.len(), retained, lease, shared, additional)
        .expect("finite functional capacity admits the existing shared-source path");
    let construction_tracker = LayoutProbe::new("source-loan append construction");
    construction_tracker.reject_above(64 * 1024 * 1024);
    let factory = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        construction_tracker, error.clone(),
    ).unwrap();
    let copy_owner = factory
        .begin_typed_construction(output.chunk_schema())
        .unwrap();
    let append =
        WriterAppendBatch::try_new(output.into_batch_projection(), copy_owner.as_ref()).unwrap();
    drop((copy_owner, factory, projector, input));
    reservation.send(append).unwrap();
    wait_until(|| calls.append_started.load(Ordering::SeqCst) == 1);
    assert_eq!(owner.queued_usage(), (3, retained));
    assert!(appended.lock().unwrap().last_alias.is_none());
    assert_eq!(values_drops.load(Ordering::SeqCst), 0);
    assert_eq!(creator_drops.load(Ordering::SeqCst), 0);
    assert_eq!(connector_drops.load(Ordering::SeqCst), 0);
    assert!(values_weak.upgrade().is_some());
    assert!(creator_weak.upgrade().is_some());
    gate.notify_one();
    wait_until(|| owner.queued_usage() == (0, 0));
    let last_alias = {
        let mut actual = appended.lock().unwrap();
        assert_eq!(actual.values.take().unwrap(), vec![Some(42), None, Some(7)]);
        assert_eq!(actual.nullable, Some(true));
        assert_eq!(actual.schema_matches, Some(true));
        actual.last_alias.take().unwrap()
    };
    owner.request_finish().unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let observation = owner.observe_actor_exit();
        assert!(observation.failure.is_none());
        match observation.progress {
            ExitProgress::Exited => break,
            ExitProgress::Unresolved(_) => unreachable!("a writer always exits"),
            ExitProgress::Pending(_) => {
                assert!(
                    Instant::now() < deadline,
                    "actual writer join did not complete"
                );
                std::thread::sleep(Duration::from_millis(5));
            }
        }
    }
    assert!(owner.join.is_none());
    assert_eq!(owner.take_output(), Some(3));
    assert_eq!(calls.opened.load(Ordering::SeqCst), 1);
    assert_eq!(calls.appended.load(Ordering::SeqCst), 3);
    assert_eq!(calls.finished.load(Ordering::SeqCst), 1);
    assert_eq!(calls.aborted.load(Ordering::SeqCst), 0);
    assert!(error.error().is_none());
    drop(owner);
    assert_eq!(values_drops.load(Ordering::SeqCst), 0);
    assert_eq!(creator_drops.load(Ordering::SeqCst), 0);
    assert_eq!(connector_drops.load(Ordering::SeqCst), 0);
    // The actor and all original Chunk/projector owners have really exited.
    // This last buffer alias alone retains its data and finite source.
    std::thread::spawn(move || drop(last_alias)).join().unwrap();
    assert_eq!(values_drops.load(Ordering::SeqCst), 1);
    assert_eq!(creator_drops.load(Ordering::SeqCst), 1);
    assert_eq!(
        connector_drops.load(Ordering::SeqCst),
        usize::from(connector)
    );
    assert!(values_weak.upgrade().is_none());
    assert!(creator_weak.upgrade().is_none());
}

#[test]
fn compiled_writer_source_loan_preserves_storage_until_actual_last_alias_exit() {
    compiled_writer_source_loan(false);
}

#[test]
fn compiled_writer_source_loan_preserves_connector_storage_until_actual_last_alias_exit() {
    compiled_writer_source_loan(true);
}

#[test]
fn connector_output_owner_moves_into_writer_queue_without_false_oom() {
    let calls = Arc::new(Calls::default());
    let gate = Arc::new(Notify::new());
    let config = AsyncWriterQueueConfig {
        max_batches: 1,
        max_rows: 4,
        max_bytes: 1024,
        abort_timeout: Duration::from_secs(1),
    };
    let (mut owner, error, tracker, _runtime) =
        owner(calls, Some(Arc::clone(&gate)), false, false, config);
    let input = batch(3);
    let retained_bytes = crate::exec::chunk::record_batch_bytes(&input);
    let reserved_bytes = input
        .columns()
        .iter()
        .map(|column| column.get_array_memory_size())
        .sum::<usize>();
    tracker.reject_above(i64::try_from(reserved_bytes).unwrap());
    let (mut chunk, actual_reserved_bytes) = connector_accounted_chunk(input.clone(), &tracker);
    assert_eq!(actual_reserved_bytes, reserved_bytes);
    assert_eq!(tracker.current(), i64::try_from(reserved_bytes).unwrap());
    let accounting = chunk.take_memory_lease();

    owner
        .enqueue_with_accounting(input, retained_bytes, accounting, retained_bytes, 0)
        .expect("the connector output owner moves without a second charge");
    drop(chunk);
    assert_eq!(tracker.current(), i64::try_from(retained_bytes).unwrap());
    assert_eq!(tracker.peak(), i64::try_from(reserved_bytes).unwrap());

    gate.notify_one();
    wait_until(|| owner.queued_usage() == (0, 0));
    assert_eq!(tracker.current(), 0);
    owner.request_finish().unwrap();
    wait_until(|| owner.has_output());
    assert!(error.error().is_none());
}

#[test]
fn connector_projection_releases_dead_source_charge_before_later_reservations() {
    let calls = Arc::new(Calls::default());
    let gate = Arc::new(Notify::new());
    let config = AsyncWriterQueueConfig {
        max_batches: 1,
        max_rows: 4,
        max_bytes: 1024,
        abort_timeout: Duration::from_secs(1),
    };
    let (mut owner, error, tracker, _runtime) =
        owner(calls, Some(Arc::clone(&gate)), false, false, config);
    let source = batch(3);
    let projection = batch(3);
    let retained_bytes = crate::exec::chunk::record_batch_bytes(&projection);
    let additional_bytes = crate::exec::chunk::record_batch_additional_bytes(&projection, &source);
    assert_eq!(additional_bytes, retained_bytes);
    let source_reserved_bytes = source
        .columns()
        .iter()
        .map(|column| column.get_array_memory_size())
        .sum::<usize>();
    tracker.reject_above(i64::try_from(source_reserved_bytes).unwrap());
    let (mut source_chunk, actual_reserved_bytes) = connector_accounted_chunk(source, &tracker);
    assert_eq!(actual_reserved_bytes, source_reserved_bytes);

    let accounting = source_chunk.take_memory_lease();
    let reservation = owner
        .try_reserve_input(
            projection.num_rows(),
            retained_bytes,
            accounting,
            0,
            additional_bytes,
        )
        .expect("admit the real source plus projection peak");
    assert_eq!(
        tracker.current(),
        i64::try_from(source_reserved_bytes).unwrap()
    );
    drop(source_chunk);
    reservation
        .send(fixture_append_batch(projection))
        .expect("retire dead source bytes before enqueue");
    assert_eq!(tracker.current(), 0);
    assert_eq!(owner.queued_usage(), (3, retained_bytes));

    let later_resources =
        ConnectorExecutionResources::from_admitted_ledger(Arc::new(TrackerLedger {
            tracker: Arc::clone(&tracker),
        }));
    let later = later_resources
        .try_reserve(
            ConnectorResourceClass::ReaderOutput,
            u64::try_from(source_reserved_bytes).unwrap(),
        )
        .expect("dead source charge must not cause a later false OOM");
    assert_eq!(
        tracker.current(),
        i64::try_from(source_reserved_bytes).unwrap()
    );
    drop(later);

    gate.notify_one();
    wait_until(|| owner.queued_usage() == (0, 0));
    assert_eq!(tracker.current(), 0);
    owner.request_finish().unwrap();
    wait_until(|| owner.has_output());
    assert!(error.error().is_none());
}

#[test]
fn connector_cast_retains_only_shared_null_bitmap_and_new_values() {
    let calls = Arc::new(Calls::default());
    let gate = Arc::new(Notify::new());
    let config = AsyncWriterQueueConfig {
        max_batches: 1,
        max_rows: 4,
        max_bytes: 1024,
        abort_timeout: Duration::from_secs(1),
    };
    let (mut owner, error, tracker, _runtime) =
        owner(calls, Some(Arc::clone(&gate)), false, false, config);
    let source_values = Arc::new(arrow::array::Int32Array::from(vec![Some(1), None, Some(3)]));
    let source = RecordBatch::try_from_iter(vec![(
        "value",
        source_values.clone() as Arc<dyn arrow::array::Array>,
    )])
    .unwrap();
    let projection_values = Arc::new(arrow::array::Int64Array::new(
        vec![1_i64, 0, 3].into(),
        source_values.nulls().cloned(),
    )) as Arc<dyn arrow::array::Array>;
    let projection = RecordBatch::try_from_iter(vec![("value", projection_values)]).unwrap();
    let retained_bytes = crate::exec::chunk::record_batch_bytes(&projection);
    let additional_bytes = crate::exec::chunk::record_batch_additional_bytes(&projection, &source);
    let shared_source_bytes =
        crate::exec::chunk::record_batch_shared_owner_bytes(&projection, &source);
    assert!(shared_source_bytes > 0);
    assert_eq!(shared_source_bytes + additional_bytes, retained_bytes);
    let source_reserved_bytes = source
        .columns()
        .iter()
        .map(|column| column.get_array_memory_size())
        .sum::<usize>();
    tracker.reject_above(i64::try_from(source_reserved_bytes).unwrap());
    let (mut source_chunk, _) = connector_accounted_chunk(source, &tracker);

    let accounting = source_chunk.take_memory_lease();
    let reservation = owner
        .try_reserve_input(
            projection.num_rows(),
            retained_bytes,
            accounting,
            shared_source_bytes,
            additional_bytes,
        )
        .expect("admit shared null bitmap plus new values");
    assert_eq!(
        tracker.current(),
        i64::try_from(source_reserved_bytes).unwrap()
    );
    drop(source_chunk);
    reservation
        .send(fixture_append_batch(projection))
        .expect("enqueue mixed projection");
    assert_eq!(
        tracker.current(),
        i64::try_from(shared_source_bytes).unwrap()
    );
    assert_eq!(owner.queued_usage(), (3, retained_bytes));

    let released_source_bytes = source_reserved_bytes - shared_source_bytes;
    let later_resources =
        ConnectorExecutionResources::from_admitted_ledger(Arc::new(TrackerLedger {
            tracker: Arc::clone(&tracker),
        }));
    let later = later_resources
        .try_reserve(
            ConnectorResourceClass::ReaderOutput,
            u64::try_from(released_source_bytes).unwrap(),
        )
        .expect("dead source values must not cause a later false OOM");
    assert_eq!(
        tracker.current(),
        i64::try_from(source_reserved_bytes).unwrap()
    );
    drop(later);

    gate.notify_one();
    wait_until(|| owner.queued_usage() == (0, 0));
    assert_eq!(tracker.current(), 0);
    owner.request_finish().unwrap();
    wait_until(|| owner.has_output());
    assert!(error.error().is_none());
}

#[test]
fn rejected_writer_enqueue_releases_moved_connector_output_owner() {
    let calls = Arc::new(Calls::default());
    let config = AsyncWriterQueueConfig {
        max_batches: 1,
        max_rows: 4,
        max_bytes: 1024,
        abort_timeout: Duration::from_secs(1),
    };
    let (mut owner, _error, tracker, _runtime) = owner(calls, None, false, false, config);
    let input = batch(3);
    let retained_bytes = crate::exec::chunk::record_batch_bytes(&input);
    let (mut chunk, reserved_bytes) = connector_accounted_chunk(input.clone(), &tracker);
    assert_eq!(tracker.current(), i64::try_from(reserved_bytes).unwrap());
    let accounting = chunk.take_memory_lease();
    owner.request_finish().unwrap();

    let error = owner
        .enqueue_with_accounting(input, retained_bytes, accounting, reserved_bytes, 0)
        .expect_err("terminal writer must reject connector-owned input");
    assert!(
        matches!(error.cause(), crate::runtime::task::ExecutionFailureCause::Writer(cause)
        if matches!(cause.cause(), WriterFailure::AfterTerminal { operation: WriterCommandOperation::Append })),
        "{error:?}"
    );
    drop(chunk);
    assert_eq!(tracker.current(), 0);
    assert_eq!(tracker.allocated(), tracker.deallocated());
}

#[test]
fn projected_queue_owns_only_projected_bytes_from_wide_source() {
    let calls = Arc::new(Calls::default());
    let gate = Arc::new(Notify::new());
    let config = AsyncWriterQueueConfig {
        max_batches: 1,
        max_rows: 4,
        max_bytes: 4096,
        abort_timeout: Duration::from_secs(1),
    };
    let (mut owner, error, tracker, _runtime) =
        owner(calls, Some(Arc::clone(&gate)), false, false, config);
    let left = Arc::new(Int32Array::from_iter_values(0..3)) as ArrayRef;
    let right = Arc::new(Int32Array::from_iter_values(10..13)) as ArrayRef;
    let source = RecordBatch::try_from_iter(vec![
        ("left", Arc::clone(&left)),
        ("right", Arc::clone(&right)),
    ])
    .unwrap();
    let projection = RecordBatch::try_from_iter(vec![("v", left)]).unwrap();
    let source_bytes = crate::exec::chunk::record_batch_bytes(&source);
    let projected_bytes = crate::exec::chunk::record_batch_bytes(&projection);
    assert!(source_bytes > projected_bytes);
    let chunk_schema = crate::exec::chunk::ChunkSchema::try_ref_from_schema_and_slot_ids(
        source.schema().as_ref(),
        &[
            novarocks_local_program::SlotId(1),
            novarocks_local_program::SlotId(2),
        ],
    )
    .unwrap();
    let mut chunk =
        crate::exec::chunk::Chunk::try_new_with_chunk_schema(source, chunk_schema).unwrap();
    chunk
        .attach_connector_output_memory(test_output(&tracker, source_bytes))
        .unwrap();
    let accounting = chunk.take_memory_lease();
    owner
        .enqueue_with_accounting(projection, projected_bytes, accounting, projected_bytes, 0)
        .expect("split projected accounting into writer queue");
    drop(chunk);

    assert_eq!(tracker.current(), i64::try_from(projected_bytes).unwrap());
    assert_eq!(owner.queued_usage(), (3, projected_bytes));
    gate.notify_one();
    wait_until(|| owner.queued_usage() == (0, 0));

    assert_eq!(tracker.current(), 0);
    owner.request_finish().unwrap();
    wait_until(|| owner.has_output());
    assert!(error.error().is_none());
}

#[test]
fn rejected_enqueue_rolls_accounting_transfer_back_to_input_owner() {
    let calls = Arc::new(Calls::default());
    let config = AsyncWriterQueueConfig {
        max_batches: 1,
        max_rows: 4,
        max_bytes: 1024,
        abort_timeout: Duration::from_secs(1),
    };
    let (mut owner, _error, tracker, _runtime) = owner(calls, None, false, false, config);
    let input_tracker = tracker.clone();
    let input = batch(3);
    let bytes = crate::exec::chunk::record_batch_bytes(&input);
    let chunk_schema = crate::exec::chunk::ChunkSchema::try_ref_from_schema_and_slot_ids(
        input.schema().as_ref(),
        &[novarocks_local_program::SlotId(1)],
    )
    .unwrap();
    let mut chunk =
        crate::exec::chunk::Chunk::try_new_with_chunk_schema(input.clone(), chunk_schema).unwrap();
    chunk.attach_test_source(&input_tracker);
    let lease = chunk.take_memory_lease().unwrap();
    owner.request_finish().unwrap();

    let error = owner
        .enqueue_with_accounting(input, bytes, Some(lease.clone()), bytes, 0)
        .expect_err("terminal writer must reject append");
    assert!(
        matches!(error.cause(), crate::runtime::task::ExecutionFailureCause::Writer(cause)
        if matches!(cause.cause(), WriterFailure::AfterTerminal { operation: WriterCommandOperation::Append })),
        "{error:?}"
    );
    assert_eq!(input_tracker.current(), i64::try_from(bytes).unwrap());

    drop(chunk);
    drop(lease);
    assert_eq!(tracker.current(), 0);
}

#[test]
fn full_mailbox_releases_exclusive_split_and_usage_exactly_once() {
    let calls = Arc::new(Calls::default());
    let config = AsyncWriterQueueConfig {
        max_batches: 1,
        max_rows: 4,
        max_bytes: 1024,
        abort_timeout: Duration::from_secs(1),
    };
    let execution = Arc::new(ControlledExecution {
        catalog_handle: catalog_handle(),
        calls,
        append_gate: None,
        fail_append: false,
        fail_abort: false,
    });
    let mut owner =
        AsyncWriterOwner::new(execution, request(), config, Box::new(|rows, _| Ok(rows)));
    let tracker = LayoutProbe::new("full-writer-mailbox");
    let (full_sender, _full_receiver) = mpsc::channel(1);
    full_sender.prepare(None).unwrap();
    full_sender
        .try_send(WriterCommand::Finish)
        .expect("prefill test mailbox");
    owner.sender = Some(full_sender);

    let input = batch(3);
    let bytes = crate::exec::chunk::record_batch_bytes(&input);
    let chunk_schema = crate::exec::chunk::ChunkSchema::try_ref_from_schema_and_slot_ids(
        input.schema().as_ref(),
        &[novarocks_local_program::SlotId(1)],
    )
    .unwrap();
    let mut chunk =
        crate::exec::chunk::Chunk::try_new_with_chunk_schema(input.clone(), chunk_schema).unwrap();
    chunk
        .attach_connector_output_memory(test_output(&tracker, bytes))
        .unwrap();
    let accounting = chunk.take_memory_lease();

    let error = owner
        .enqueue_with_accounting(input, bytes, accounting, bytes, 0)
        .expect_err("full writer mailbox must reject append");
    assert!(
        matches!(error.cause(), crate::runtime::task::ExecutionFailureCause::Writer(cause)
        if matches!(cause.cause(), WriterFailure::MailboxFull { operation: WriterCommandOperation::Append })),
        "{error:?}"
    );
    assert_eq!(owner.queued_usage(), (0, 0));
    assert_eq!(tracker.current(), 0);
}

#[test]
fn failure_notifications_do_not_hold_the_private_writer_lock() {
    let shared = Arc::new(WriterShared::<()>::new());
    let signal = RuntimeErrorState::default();
    let observed = Arc::new(AtomicUsize::new(0));
    for observable in [shared.observable.clone(), signal.stop_observable()] {
        let weak = Arc::downgrade(&shared);
        let observed = Arc::clone(&observed);
        observable.add_observer(Arc::new(move || {
            let shared = weak
                .upgrade()
                .expect("writer remains alive during publication");
            assert!(
                shared.error.try_lock().is_ok(),
                "notifications must allow reading the writer failure"
            );
            observed.fetch_add(1, Ordering::Relaxed);
        }));
    }
    shared.set_error(WriterFailure::MissingTerminalOutcome.into(), &signal);
    assert_eq!(observed.load(Ordering::Relaxed), 2);
}

#[test]
fn accepted_row_count_overflow_is_rejected_instead_of_saturated() {
    assert_eq!(checked_accepted_rows(41, 1).expect("normal count"), 42);
    assert_eq!(
        checked_accepted_rows(u64::MAX, 1)
            .expect_err("overflow")
            .cause(),
        &crate::runtime::task::ExecutionFailureCause::Writer(
            WriterFailure::AcceptedRowsOverflow {
                current: u64::MAX,
                incoming: 1
            }
            .into()
        )
    );
}

#[test]
fn actor_producer_settles_pending_backing_and_drains_its_started_poll_after_refusal() {
    use novarocks_failure_types::FailureProjection;
    use novarocks_memory::attribution::{ATTRIBUTION_TOKEN_BYTES, AttributingAllocator};
    use std::alloc::{GlobalAlloc, Layout, System};

    use crate::runtime::query_memory::test_task_memory_context;
    let layout = Layout::from_size_align(1024, 8).unwrap();
    let charge = (layout.size() + ATTRIBUTION_TOKEN_BYTES) as u64;
    let memory = test_task_memory_context(charge);
    let allocator = AttributingAllocator::new(System);
    let mut active = ActorProducerDelivery::for_owner(Some(&memory));
    let mut retained = Vec::new();
    let mut scope_refusal = None;
    for index in 1..=2 {
        assert!(
            active
                .poll(
                    || {
                        // SAFETY: the test retains the successful exact block.
                        let block = unsafe { allocator.alloc(layout) };
                        assert!(!block.is_null());
                        retained.push(block);
                        Poll::<()>::Pending
                    },
                    |error| scope_refusal = Some(error),
                )
                .is_pending()
        );
        assert_eq!(memory.accounted_bytes(), (index * charge) as i64);
    }
    let refusal = scope_refusal.expect("second suspension was refused");
    let limit = memory.check_limit().unwrap_err();
    assert_eq!(
        (limit.limit_bytes, limit.allocated_bytes, limit.delta_bytes),
        (charge, charge as i64, charge)
    );
    assert!(matches!(
        active.poll(
            || Poll::Ready(17),
            |_| panic!("first cause was already reported")
        ),
        Poll::Ready(Ok(17))
    ));
    let mut never_started = ActorProducerDelivery::for_owner(Some(&memory));
    assert!(matches!(
        never_started.poll(
            || -> Poll<()> { panic!("failed Task memory cannot start another poll") },
            |_| panic!("the caller observes the refused new poll"),
        ),
        Poll::Ready(Err(error)) if error.failure_fact() == refusal.failure_fact()
    ));
    for block in retained {
        // SAFETY: free each exact block with its original allocator and layout.
        unsafe { allocator.dealloc(block, layout) };
    }
    assert_eq!(memory.query().accounted_bytes(), 0);
}
