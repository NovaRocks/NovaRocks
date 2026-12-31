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

//! Bounded, single-owner execution for connector writers.
//!
//! The driver owns only this mailbox handle. The connector writer is opened and
//! then exclusively owned by one `sink_io` task for its complete lifecycle, so
//! no connector future is polled on a driver thread and no writer mutex exists.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use super::owned_queue as mpsc;
use arrow::record_batch::RecordBatch;
use novarocks_connector_api::connector::write_stack::{
    ConnectorBatchWriter, ConnectorCommitFragment, ConnectorOpenWriterRequest,
    ConnectorWriteExecution,
};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::exec::chunk::{ChunkBatchProjection, ChunkMemoryCharge, TransferredChunkBytes};
use crate::exec::pipeline::operator::{ConstructionFailure, InputConstructionOwner};
use crate::exec::pipeline::schedule::observer::Observable;
use crate::exec::pipeline::writer_failure::{WriterCommandOperation, WriterFailure};
use crate::runtime::execution_services::IoExecutor;
use crate::runtime::runtime_state::RuntimeErrorState;
use crate::runtime::task::connector_failure::{ConnectorCallFailure, ConnectorOperation};
use crate::runtime::task::{ExecutionFailure, ExecutionResult};
use crate::runtime::task_measurements::{OperatorCall, OperatorInstanceMeasurement, measure_call};
use novarocks_failure_types::BoundedDetail;
use novarocks_failure_types::ResourceDimension;
use novarocks_scalar_types::ValueTypeStorageLifetime;

/// Backpressure thresholds for one writer's retained input. The page that
/// reaches or crosses a threshold is admitted and charged to the query.
#[derive(Clone, Copy, Debug)]
pub(crate) struct AsyncWriterQueueConfig {
    pub(crate) max_batches: usize,
    pub(crate) max_rows: usize,
    pub(crate) max_bytes: usize,
    pub(crate) abort_timeout: Duration,
}

impl Default for AsyncWriterQueueConfig {
    fn default() -> Self {
        Self {
            max_batches: 4,
            max_rows: 4 * 1_048_576,
            max_bytes: 64 * 1024 * 1024,
            abort_timeout: Duration::from_secs(5),
        }
    }
}

/// The queued connector copy always travels with its original typed projection.
/// It retains only immutable batch/type loans and this copy's finite storage.
pub(crate) struct WriterAppendBatch {
    position_shard_source:
        Option<novarocks_connector_api::connector::write_stack::ConnectorPositionShardSource>,
    batch: RecordBatch,
    projection: ChunkBatchProjection,
    construction: ValueTypeStorageLifetime,
}
impl WriterAppendBatch {
    pub(crate) fn try_new(
        projection: ChunkBatchProjection,
        owner: &dyn InputConstructionOwner,
    ) -> Result<Self, ConstructionFailure> {
        owner.observe(
            0,
            &[],
            crate::exec::chunk::ArrayNormalizationStep::InspectConstructionWork {
                units: projection.columns().len(),
            },
        )?;
        // RecordBatch::clone shares Schema/Array Arcs but clones its actual
        // Vec<ArrayRef> backing. Quote that same operation before the clone.
        owner.request(
            std::alloc::Layout::array::<arrow::array::ArrayRef>(projection.columns().len())
                .map_err(|_| {
                    novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic
                })?,
        )?;
        let batch = projection.record_batch().clone();
        Ok(Self {
            position_shard_source: None,
            batch,
            projection,
            construction: owner.storage_lifetime(),
        })
    }

    pub(crate) fn with_position_shard_source(
        mut self,
        source: Option<
            novarocks_connector_api::connector::write_stack::ConnectorPositionShardSource,
        >,
    ) -> Self {
        self.position_shard_source = source;
        self
    }

    // Original accounting tests explicitly author expansion fixtures. This is
    // never a production alternative to the actual constructor above.
    #[cfg(test)]
    pub(crate) fn from_fixture_projection(projection: ChunkBatchProjection) -> Self {
        Self {
            position_shard_source: None,
            batch: projection.record_batch().clone(),
            projection,
            construction: ValueTypeStorageLifetime::pure(),
        }
    }
}

struct AppendCommand {
    batch: WriterAppendBatch,
    rows: usize,
    bytes: usize,
    _transferred_accounting: Option<TransferredChunkBytes>,
}

enum WriterCommand {
    Append(Box<AppendCommand>),
    Finish,
}

type FinishMapper<O> =
    Box<dyn FnMut(u64, &[ConnectorCommitFragment]) -> ExecutionResult<O> + Send + 'static>;

struct WriterStart<O> {
    execution: Arc<dyn ConnectorWriteExecution>,
    request: ConnectorOpenWriterRequest,
    receiver: mpsc::Receiver<WriterCommand>,
    finish_mapper: FinishMapper<O>,
}

struct WriterShared<O> {
    observable: Arc<Observable>,
    abort_notify: Notify,
    queue_usage: Mutex<QueueUsage>,
    finish_requested: AtomicBool,
    abort_requested: AtomicBool,
    done: AtomicBool,
    terminal_result_produced: AtomicBool,
    result: Mutex<Option<O>>,
    error: Mutex<Option<ExecutionFailure>>,
    // First failure of abort or of releasing an owned value. Whoever joins the
    // actor takes it, so it is reported only after the actor really returned.
    abort_failure: Mutex<Option<ExecutionFailure>>,
    queue_peak_batches: AtomicUsize,
    queue_peak_rows: AtomicUsize,
    queue_peak_bytes: AtomicUsize,
    queue_blocked_checks: AtomicUsize,
    abort_requests: AtomicUsize,
    phase: AtomicUsize,
    #[cfg(test)]
    empty_result_observed: std::sync::OnceLock<Arc<dyn Fn() + Send + Sync>>,
}

#[derive(Clone, Copy, Debug, Default)]
struct QueueUsage {
    batches: usize,
    rows: usize,
    bytes: usize,
}

impl QueueUsage {
    fn full_dimension(&self, config: &AsyncWriterQueueConfig) -> Option<ResourceDimension> {
        if self.batches == 0 {
            None
        } else if self.batches >= config.max_batches {
            Some(ResourceDimension::Items)
        } else if self.rows >= config.max_rows {
            Some(ResourceDimension::Positions)
        } else if self.bytes >= config.max_bytes {
            Some(ResourceDimension::Bytes)
        } else {
            None
        }
    }
}

impl<O> WriterShared<O> {
    fn new() -> Self {
        Self {
            observable: Arc::new(Observable::new()),
            abort_notify: Notify::new(),
            queue_usage: Mutex::new(QueueUsage::default()),
            finish_requested: AtomicBool::new(false),
            abort_requested: AtomicBool::new(false),
            done: AtomicBool::new(false),
            terminal_result_produced: AtomicBool::new(false),
            result: Mutex::new(None),
            error: Mutex::new(None),
            abort_failure: Mutex::new(None),
            queue_peak_batches: AtomicUsize::new(0),
            queue_peak_rows: AtomicUsize::new(0),
            queue_peak_bytes: AtomicUsize::new(0),
            queue_blocked_checks: AtomicUsize::new(0),
            abort_requests: AtomicUsize::new(0),
            phase: AtomicUsize::new(WriterPhase::Open as usize),
            #[cfg(test)]
            empty_result_observed: std::sync::OnceLock::new(),
        }
    }

    fn wake(&self) {
        self.notify(|| self.observable.defer_notify().arm());
    }

    fn release_append(&self, rows: usize, bytes: usize) {
        let mut usage = self
            .queue_usage
            .lock()
            .expect("async writer queue usage lock");
        usage.batches = usage.batches.saturating_sub(1);
        usage.rows = usage.rows.saturating_sub(rows);
        usage.bytes = usage.bytes.saturating_sub(bytes);
        drop(usage);
        self.wake();
    }

    fn observe_queue_usage(&self, usage: QueueUsage) {
        self.queue_peak_batches
            .fetch_max(usage.batches, Ordering::Relaxed);
        self.queue_peak_rows
            .fetch_max(usage.rows, Ordering::Relaxed);
        self.queue_peak_bytes
            .fetch_max(usage.bytes, Ordering::Relaxed);
    }

    fn clear_queue_usage(&self) {
        *self
            .queue_usage
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = QueueUsage::default();
    }

    fn set_error(&self, error: ExecutionFailure, runtime_error: &RuntimeErrorState) {
        let first = {
            let mut guard = self.error.lock().expect("async writer error lock");
            if guard.is_none() {
                *guard = Some(error.clone());
                true
            } else {
                false
            }
        };
        // Both notifications can run synchronous observers. Never retain the
        // private writer lock across a runtime call or an observable callback.
        if first {
            self.notify(|| runtime_error.set_error(error));
        } else if self
            .error
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|original| !original.same_occurrence(&error))
        {
            tracing::warn!(
                error = error.safe_detail().as_str(),
                "connector writer failed again after its first failure"
            );
        }
        self.wake();
    }

    /// Logged here because an owner dropped before the actor returns never
    /// takes it.
    fn record_cleanup(&self, failure: ExecutionFailure) {
        tracing::warn!(
            error = failure.safe_detail().as_str(),
            "connector writer cleanup failed"
        );
        self.abort_failure
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_or_insert(failure);
    }

    fn take_abort_failure(&self) -> Option<ExecutionFailure> {
        self.abort_failure
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    /// The actor was dropped before it ended. A running operator must observe
    /// that as its writer's failure. One that already asked the actor to stop
    /// learns it from the join instead.
    fn interrupt(&self) {
        if self.abort_requested.load(Ordering::Acquire) {
            return;
        }
        let mut error = self
            .error
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        error.get_or_insert_with(|| WriterFailure::ActorInterrupted.into());
    }

    fn set_done(&self) {
        self.done.store(true, Ordering::Release);
        self.wake();
    }

    fn publish_terminal_success(
        &self,
        output: O,
        memory: Option<&novarocks_memory::MemoryTrackingContext>,
    ) -> ExecutionResult<()> {
        let mut result = self.result.lock().expect("async writer result lock");
        debug_assert!(
            result.is_none(),
            "async writer publishes one terminal result"
        );
        ActorProducerDelivery::for_owner(memory).publish()?;
        *result = Some(output);
        // Result and semantic completion form one monotonic terminal
        // publication. The result slot is consumer-owned afterwards and can
        // legitimately be empty again while `done` remains true.
        self.terminal_result_produced.store(true, Ordering::Release);
        self.done.store(true, Ordering::Release);
        drop(result);
        self.wake();
        Ok(())
    }

    fn ensure_terminal_outcome(&self, runtime_error: &RuntimeErrorState) {
        let has_error = self
            .error
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_some();
        if !self.abort_requested.load(Ordering::Acquire)
            && !self.terminal_result_produced.load(Ordering::Acquire)
            && !has_error
        {
            // A stopped cleanup step can be the only cause that exists.
            let failure = self
                .take_abort_failure()
                .unwrap_or_else(|| WriterFailure::MissingTerminalOutcome.into());
            self.set_error(failure, runtime_error);
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct AsyncWriterMetrics {
    pub(crate) queue_peak_batches: usize,
    pub(crate) queue_peak_rows: usize,
    pub(crate) queue_peak_bytes: usize,
    pub(crate) queue_blocked_checks: usize,
    pub(crate) abort_requests: usize,
}

/// Capacity, channel admission, and retained-memory ownership reserved before
/// a composite operator mutates any other child state.
pub(crate) struct AsyncWriterReservation<O: Send + 'static> {
    permit: Option<mpsc::OwnedPermit<WriterCommand>>,
    shared: Arc<WriterShared<O>>,
    memory: Option<novarocks_memory::MemoryTrackingContext>,
    rows: usize,
    bytes: usize,
    transferred_accounting: Option<TransferredChunkBytes>,
    committed: bool,
}

impl<O: Send + 'static> AsyncWriterReservation<O> {
    pub(crate) fn send(mut self, batch: WriterAppendBatch) -> ExecutionResult<()> {
        if let Some(accounting) = self.transferred_accounting.as_mut() {
            accounting.release_unshared_connector_bytes()?;
        }
        let mut delivery = ActorProducerDelivery::for_owner(self.memory.as_ref());
        let command = delivery.run(|| {
            WriterCommand::Append(Box::new(AppendCommand {
                batch,
                rows: self.rows,
                bytes: self.bytes,
                _transferred_accounting: self.transferred_accounting.take(),
            }))
        })?;
        let published = self
            .permit
            .take()
            .expect("async writer reservation permit")
            .publish(command, || delivery.publish())?;
        if !published {
            return Err(WriterFailure::MailboxClosed {
                operation: WriterCommandOperation::Append,
            }
            .into());
        }
        self.committed = true;
        Ok(())
    }
}

impl<O: Send + 'static> Drop for AsyncWriterReservation<O> {
    fn drop(&mut self) {
        if !self.committed {
            self.shared.release_append(self.rows, self.bytes);
        }
    }
}

/// Driver-side handle for one asynchronously owned connector writer.
pub(crate) struct AsyncWriterOwner<O: Send + 'static> {
    config: AsyncWriterQueueConfig,
    sender: Option<mpsc::Sender<WriterCommand>>,
    memory: Option<novarocks_memory::MemoryTrackingContext>,
    start: Option<WriterStart<O>>,
    shared: Arc<WriterShared<O>>,
    join: Option<JoinHandle<()>>,
    runtime_error: Option<Arc<RuntimeErrorState>>,
    measurement: Option<Arc<OperatorInstanceMeasurement>>,
}

impl<O: Send + 'static> AsyncWriterOwner<O> {
    #[cfg(test)]
    pub(crate) fn new(
        execution: Arc<dyn ConnectorWriteExecution>,
        request: ConnectorOpenWriterRequest,
        config: AsyncWriterQueueConfig,
        finish_mapper: FinishMapper<O>,
    ) -> Self {
        let owner = Self::new_dormant(execution, request, config, finish_mapper);
        owner.sender.as_ref().unwrap().prepare(None).unwrap();
        owner
    }

    pub(crate) fn new_dormant(
        execution: Arc<dyn ConnectorWriteExecution>,
        request: ConnectorOpenWriterRequest,
        config: AsyncWriterQueueConfig,
        finish_mapper: FinishMapper<O>,
    ) -> Self {
        let (sender, receiver) = mpsc::channel(config.max_batches.max(1).saturating_add(1));
        Self {
            config,
            sender: Some(sender),
            memory: None,
            start: Some(WriterStart {
                execution,
                request,
                receiver,
                finish_mapper,
            }),
            shared: Arc::new(WriterShared::new()),
            join: None,
            runtime_error: None,
            measurement: None,
        }
    }

    /// The operator that hands its input to this writer also owns the time
    /// the writer spends on it. Bind it before the writer starts.
    pub(crate) fn measure_as(&mut self, operator: Option<Arc<OperatorInstanceMeasurement>>) {
        self.measurement = operator;
    }

    #[cfg(test)]
    pub(crate) fn bind(
        &mut self,
        executor: IoExecutor,
        runtime_error: Arc<RuntimeErrorState>,
        observation: Option<&novarocks_memory::lane::LaneShards>,
    ) -> ExecutionResult<()> {
        self.bind_with_delivery(executor, runtime_error, observation, None)
    }

    pub(crate) fn check_output_memory(&self) -> ExecutionResult<()> {
        if let Some(scope) = &self.memory {
            scope
                .check_limit()
                .map_err(|cause| ExecutionFailure::task_memory_limit(scope, cause))?;
        }
        Ok(())
    }

    pub(crate) fn bind_with_delivery(
        &mut self,
        executor: IoExecutor,
        runtime_error: Arc<RuntimeErrorState>,
        observation: Option<&novarocks_memory::lane::LaneShards>,
        memory: Option<&novarocks_memory::MemoryTrackingContext>,
    ) -> ExecutionResult<()> {
        if self.join.is_some() {
            return Ok(());
        }
        if let Some(sender) = &self.sender {
            sender.prepare(memory)?;
        }
        self.memory = memory.cloned();
        let start = self.start.take().ok_or(WriterFailure::AlreadyBound)?;
        let shared = Arc::clone(&self.shared);
        let config = self.config;
        self.runtime_error = Some(runtime_error.clone());
        let measurement = self.measurement.take();
        // The frame owns the receiver and every accepted command from here on,
        // so cancelling an unpolled task still releases them.
        self.join = Some(
            executor.spawn_task_actor(&runtime_error, memory, observation, || {
                let mut frame = WriterActorFrame::new(
                    start,
                    shared,
                    config,
                    runtime_error.clone(),
                    memory.cloned(),
                );
                frame.measurement = measurement;
                supervise_actor(frame)
            })?,
        );
        Ok(())
    }

    pub(crate) fn can_accept(&self) -> bool {
        if self.shared.finish_requested.load(Ordering::Acquire)
            || self.shared.abort_requested.load(Ordering::Acquire)
            || self.shared.done.load(Ordering::Acquire)
        {
            return false;
        }
        let usage = self
            .shared
            .queue_usage
            .lock()
            .expect("async writer queue usage lock");
        let can_accept = usage.full_dimension(&self.config).is_none();
        if !can_accept {
            self.shared
                .queue_blocked_checks
                .fetch_add(1, Ordering::Relaxed);
        }
        can_accept
    }

    #[cfg(test)]
    pub(crate) fn enqueue(&self, batch: RecordBatch, retained_bytes: usize) -> ExecutionResult<()> {
        self.enqueue_with_accounting(batch, retained_bytes, None, 0, retained_bytes)
    }

    #[cfg(test)]
    pub(crate) fn enqueue_with_accounting(
        &self,
        batch: RecordBatch,
        retained_bytes: usize,
        inherited_accounting: Option<ChunkMemoryCharge>,
        connector_retained_bytes: usize,
        additional_bytes: usize,
    ) -> ExecutionResult<()> {
        let reservation = self.try_reserve_input(
            batch.num_rows(),
            retained_bytes,
            inherited_accounting,
            connector_retained_bytes,
            additional_bytes,
        )?;
        reservation.send(tests::fixture_append_batch(batch))
    }

    pub(crate) fn try_reserve_input(
        &self,
        rows: usize,
        retained_bytes: usize,
        inherited_accounting: Option<ChunkMemoryCharge>,
        connector_retained_bytes: usize,
        additional_bytes: usize,
    ) -> ExecutionResult<AsyncWriterReservation<O>> {
        if let Some(error) = self.error() {
            return Err(error);
        }
        {
            let mut usage = self
                .shared
                .queue_usage
                .lock()
                .expect("async writer queue usage lock");
            let next_rows = usage.rows.checked_add(rows);
            let next_bytes = usage.bytes.checked_add(retained_bytes);
            let blocked_dimension = usage
                .full_dimension(&self.config)
                .or_else(|| next_rows.is_none().then_some(ResourceDimension::Positions))
                .or_else(|| next_bytes.is_none().then_some(ResourceDimension::Bytes));
            if let Some(dimension) = blocked_dimension {
                let (incoming, live, limit) = match dimension {
                    ResourceDimension::Items => (1, usage.batches, self.config.max_batches),
                    ResourceDimension::Positions => (rows, usage.rows, self.config.max_rows),
                    ResourceDimension::Bytes => {
                        (retained_bytes, usage.bytes, self.config.max_bytes)
                    }
                };
                return Err(WriterFailure::QueueCapacity {
                    dimension,
                    incoming,
                    live,
                    limit,
                }
                .into());
            }
            usage.batches += 1;
            usage.rows = next_rows.expect("writer queue rows checked");
            usage.bytes = next_bytes.expect("writer queue bytes checked");
            self.shared.observe_queue_usage(*usage);
        }
        if additional_bytes > retained_bytes {
            self.shared.release_append(rows, retained_bytes);
            return Err(WriterFailure::AdditionalBytes {
                additional: additional_bytes,
                retained: retained_bytes,
            }
            .into());
        }
        let transferred_accounting = match inherited_accounting.as_ref() {
            Some(accounting) => match accounting.for_projection(connector_retained_bytes) {
                Ok(accounting) => accounting,
                Err(error) => {
                    self.shared.release_append(rows, retained_bytes);
                    return Err(error);
                }
            },
            None => None,
        };
        let Some(sender) = self.sender.as_ref().cloned() else {
            self.shared.release_append(rows, retained_bytes);
            return Err(self.error().unwrap_or_else(|| {
                WriterFailure::AfterTerminal {
                    operation: WriterCommandOperation::Append,
                }
                .into()
            }));
        };
        let permit = match sender.try_reserve_owned() {
            Ok(permit) => permit,
            Err(error) => {
                self.shared.release_append(rows, retained_bytes);
                return Err(self.command_error(WriterCommandOperation::Append, error));
            }
        };
        Ok(AsyncWriterReservation {
            permit: Some(permit),
            shared: Arc::clone(&self.shared),
            memory: self.memory.clone(),
            rows,
            bytes: retained_bytes,
            transferred_accounting,
            committed: false,
        })
    }

    fn command_error<T>(
        &self,
        operation: WriterCommandOperation,
        error: mpsc::error::TrySendError<T>,
    ) -> ExecutionFailure {
        let observed = match error {
            mpsc::error::TrySendError::Full(_) => WriterFailure::MailboxFull { operation },
            mpsc::error::TrySendError::Closed(_) => WriterFailure::MailboxClosed { operation },
        };
        self.error().unwrap_or_else(|| observed.into())
    }
    pub(crate) fn request_finish(&mut self) -> ExecutionResult<()> {
        if let Some(error) = self.error() {
            return Err(error);
        }
        if self.shared.finish_requested.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let Some(sender) = self.sender.take() else {
            return Err(WriterFailure::AfterTerminal {
                operation: WriterCommandOperation::Finish,
            }
            .into());
        };
        let permit = sender
            .try_reserve_owned()
            .map_err(|error| self.command_error(WriterCommandOperation::Finish, error))?;
        let delivery = ActorProducerDelivery::for_owner(self.memory.as_ref());
        let published = permit.publish(WriterCommand::Finish, || delivery.publish())?;
        if !published {
            return Err(self.error().unwrap_or_else(|| {
                WriterFailure::MailboxClosed {
                    operation: WriterCommandOperation::Finish,
                }
                .into()
            }));
        }
        Ok(())
    }

    pub(crate) fn request_abort(&mut self) {
        if self.shared.done.load(Ordering::Acquire)
            || self.shared.abort_requested.swap(true, Ordering::AcqRel)
        {
            return;
        }
        self.shared.abort_requests.fetch_add(1, Ordering::Relaxed);
        self.sender = None;
        if self.start.take().is_some() {
            // No actor was admitted. Dropping the unopened connector request is
            // already a complete abort and must not leave the exit pending.
            self.shared.set_done();
            return;
        }
        self.shared.abort_notify.notify_one();
        self.shared.wake();
    }

    pub(crate) fn observable(&self) -> Arc<Observable> {
        Arc::clone(&self.shared.observable)
    }

    pub(crate) fn is_done(&self) -> bool {
        self.shared.done.load(Ordering::Acquire)
    }

    /// A terminal result can be published before the sink-I/O task returns.
    #[cfg(test)]
    pub(crate) fn actor_exited(&self) -> bool {
        self.join.as_ref().is_none_or(JoinHandle::is_finished)
    }

    /// Wait for the actor's real return, which is the only evidence of its exit,
    /// then deliver its abort failure once. A writer without a running actor has
    /// already exited. Lost memory coverage also ends the actor normally: its
    /// executor entry has reported that cause, so nothing is added here.
    pub(crate) fn poll_exit(&mut self, cx: &mut Context<'_>) -> Poll<ExecutionResult<()>> {
        let Some(join) = self.join.as_mut() else {
            return Poll::Ready(Ok(()));
        };
        let joined = std::task::ready!(Pin::new(join).poll(cx));
        self.join = None;
        self.runtime_error = None;
        Poll::Ready(match joined {
            Ok(()) => self.shared.take_abort_failure().map_or(Ok(()), Err),
            Err(error) if error.is_panic() => Err(panic_failure(
                self.shared.current_phase().operation(),
                error.into_panic(),
            )),
            Err(_) => Err(WriterFailure::ActorInterrupted.into()),
        })
    }

    #[cfg(test)]
    pub(crate) fn install_terminal_actor_for_test(&mut self, handle: JoinHandle<()>) {
        assert!(
            self.join.is_none(),
            "test actor must be installed only once"
        );
        self.join = Some(handle);
        self.runtime_error = Some(Arc::new(RuntimeErrorState::default()));
        self.shared.set_done();
    }

    pub(crate) fn has_output(&self) -> bool {
        self.shared
            .result
            .lock()
            .expect("async writer result lock")
            .is_some()
    }

    /// Observe and consume one terminal output at the publisher's result cut.
    /// An empty slot observed before publication is Pending, even when the
    /// actor publishes immediately after this method releases the result lock.
    pub(crate) fn poll_output(&self) -> ExecutionResult<Poll<O>> {
        let (output, done) = {
            let mut result = self.shared.result.lock().expect("async writer result lock");
            let output = result.take();
            #[cfg(test)]
            if output.is_none()
                && let Some(observed) = self.shared.empty_result_observed.get()
            {
                observed();
            }
            (output, self.shared.done.load(Ordering::Acquire))
        };
        // The result lock never covers error projection, a callback, or the
        // caller's output destruction. Preserve a cause published after the
        // driver's earlier error check rather than manufacturing a new one.
        match output {
            Some(output) => Ok(Poll::Ready(output)),
            None if done => Err(self
                .error()
                .unwrap_or_else(|| WriterFailure::MissingTerminalOutcome.into())),
            None => Ok(Poll::Pending),
        }
    }

    #[cfg(test)]
    pub(crate) fn take_output(&self) -> Option<O> {
        self.shared
            .result
            .lock()
            .expect("async writer result lock")
            .take()
    }

    pub(crate) fn error(&self) -> Option<ExecutionFailure> {
        self.shared
            .error
            .lock()
            .expect("async writer error lock")
            .clone()
    }

    pub(crate) fn metrics(&self) -> AsyncWriterMetrics {
        AsyncWriterMetrics {
            queue_peak_batches: self.shared.queue_peak_batches.load(Ordering::Relaxed),
            queue_peak_rows: self.shared.queue_peak_rows.load(Ordering::Relaxed),
            queue_peak_bytes: self.shared.queue_peak_bytes.load(Ordering::Relaxed),
            queue_blocked_checks: self.shared.queue_blocked_checks.load(Ordering::Relaxed),
            abort_requests: self.shared.abort_requests.load(Ordering::Relaxed),
        }
    }

    #[cfg(test)]
    pub(crate) fn queued_usage(&self) -> (usize, usize) {
        let usage = self
            .shared
            .queue_usage
            .lock()
            .expect("async writer queue usage lock");
        (usage.rows, usage.bytes)
    }
}

impl<O: Send + 'static> Drop for AsyncWriterOwner<O> {
    fn drop(&mut self) {
        self.request_abort();
        let signal = self.runtime_error.clone();
        let mut context = Context::from_waker(futures::task::noop_waker_ref());
        if let (Some(signal), Poll::Ready(Err(failure))) = (signal, self.poll_exit(&mut context)) {
            signal.report_cleanup(&failure);
        }
    }
}

/// One actor-owned producer step. Its synchronous allocation scope ends
/// before each suspension. After refusal the already-started original future
/// can still be polled to actual exit without starting another Work step.
struct ActorProducerDelivery<'a> {
    memory: Option<&'a novarocks_memory::MemoryTrackingContext>,
    started: bool,
    stopped: bool,
}

impl<'a> ActorProducerDelivery<'a> {
    fn for_owner(memory: Option<&'a novarocks_memory::MemoryTrackingContext>) -> Self {
        Self {
            memory,
            started: false,
            stopped: false,
        }
    }

    fn begin_call(&mut self) {
        self.started = false;
        self.stopped = false;
    }

    fn run<T>(&mut self, produce: impl FnOnce() -> T) -> ExecutionResult<T> {
        if let Some(scope) = self.memory {
            scope
                .check_limit()
                .map_err(|cause| ExecutionFailure::task_memory_limit(scope, cause))?;
            return scope.run(produce).map_err(|cause| {
                ExecutionFailure::from_domain(novarocks_memory_failure::CoverageFailure(cause))
            });
        }
        Ok(produce())
    }

    fn cleanup<T>(&self, run: impl FnOnce() -> T) -> ExecutionResult<T> {
        if let Some(scope) = self.memory {
            return scope.run(run).map_err(|cause| {
                ExecutionFailure::from_domain(novarocks_memory_failure::CoverageFailure(cause))
            });
        }
        Ok(run())
    }

    fn publish(&self) -> ExecutionResult<()> {
        if self.stopped {
            return Ok(());
        }
        match self.memory {
            Some(scope) => scope
                .check_limit()
                .map_err(|cause| ExecutionFailure::task_memory_limit(scope, cause)),
            None => Ok(()),
        }
    }

    fn poll<T>(
        &mut self,
        mut poll: impl FnMut() -> Poll<T>,
        report: impl FnOnce(ExecutionFailure),
    ) -> Poll<ExecutionResult<T>> {
        if self.stopped {
            return match self.cleanup(&mut poll) {
                Ok(outcome) => outcome.map(Ok),
                Err(error) => Poll::Ready(Err(error)),
            };
        }
        match self.run(&mut poll) {
            Ok(Poll::Pending) => {
                self.started = true;
                if let Err(error) = self.publish() {
                    self.stopped = true;
                    report(error);
                }
                Poll::Pending
            }
            Ok(Poll::Ready(ready)) => Poll::Ready(Ok(ready)),
            Err(error) if self.started => {
                self.stopped = true;
                report(error);
                match self.cleanup(&mut poll) {
                    Ok(outcome) => outcome.map(Ok),
                    Err(error) => Poll::Ready(Err(error)),
                }
            }
            Err(error) => Poll::Ready(Err(error)),
        }
    }
}

enum AwaitResult<T> {
    Completed(T),
    Aborted,
    Panicked(ExecutionFailure),
    /// The call could not start or its future did not retire cleanly. The
    /// writer's state is unknown, so nothing may be called on it again. In
    /// particular it is not aborted, because abort deletes files.
    Stopped,
}

type WriterPanicPayload = Box<dyn std::any::Any + Send + 'static>;
type WriterActorFuture<O> = Pin<Box<dyn Future<Output = Option<O>> + Send>>;
#[derive(Clone, Copy)]
#[repr(usize)]
enum WriterPhase {
    Open,
    Append,
    Finish,
    Map,
    Abort,
    /// Releasing owned values. A failure here is never an execution origin.
    Retire,
}
impl WriterPhase {
    /// Writing accepted rows is still input work of the operator. A poll that
    /// moves on to a later phase counts as the phase it began in.
    fn operator_call(self) -> OperatorCall {
        match self {
            Self::Open | Self::Append => OperatorCall::AddInput,
            Self::Finish | Self::Map | Self::Abort | Self::Retire => OperatorCall::Finish,
        }
    }
    fn required(self) -> bool {
        matches!(self, Self::Open | Self::Append | Self::Finish | Self::Map)
    }
    fn operation(self) -> Option<ConnectorOperation> {
        match self {
            Self::Open => Some(ConnectorOperation::OpenWriter),
            Self::Append => Some(ConnectorOperation::AppendWriter),
            Self::Finish => Some(ConnectorOperation::FinishWriter),
            Self::Abort => Some(ConnectorOperation::AbortWriter),
            Self::Map | Self::Retire => None,
        }
    }
}

fn panic_failure(
    operation: Option<ConnectorOperation>,
    payload: WriterPanicPayload,
) -> ExecutionFailure {
    let detail = BoundedDetail::truncating(
        payload
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
            .unwrap_or("opaque panic payload"),
    );
    if let Err(secondary) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(payload)))
    {
        tracing::warn!("connector writer panic payload panicked while it was dropped");
        if let Err(last) =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(secondary)))
        {
            // Every payload may panic again. Leaking this one keeps the actor's
            // exit independent of foreign destructors.
            std::mem::forget(last);
        }
    }
    WriterFailure::Panicked { operation, detail }.into()
}

impl<O> WriterShared<O> {
    fn phase(&self, phase: WriterPhase) {
        self.phase.store(phase as usize, Ordering::Release);
    }
    fn current_phase(&self) -> WriterPhase {
        match self.phase.load(Ordering::Acquire) {
            0 => WriterPhase::Open,
            1 => WriterPhase::Append,
            2 => WriterPhase::Finish,
            3 => WriterPhase::Map,
            4 => WriterPhase::Abort,
            _ => WriterPhase::Retire,
        }
    }

    fn report_panic(
        &self,
        phase: WriterPhase,
        payload: WriterPanicPayload,
        signal: &RuntimeErrorState,
    ) -> ExecutionFailure {
        let failure = panic_failure(phase.operation(), payload);
        if phase.required() {
            self.set_error(failure.clone(), signal);
        } else {
            self.record_cleanup(failure.clone());
        }
        failure
    }

    /// Run foreign observers without letting them unwind into the writer.
    fn notify(&self, action: impl FnOnce()) {
        if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(action)) {
            self.record_cleanup(panic_failure(None, payload));
        }
    }

    /// Drop one owned value. Returns false when its destructor panicked.
    fn dispose<T>(&self, value: T, operation: Option<ConnectorOperation>) -> bool {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(value))) {
            Ok(()) => true,
            Err(payload) => {
                self.record_cleanup(panic_failure(operation, payload));
                false
            }
        }
    }
}

/// Owns the actor's body until it exits. An unsettled frame is dropped when the
/// executor cancels the actor, possibly before its first poll, or when the
/// Task's memory coverage fails.
struct WriterActorFrame<O> {
    future: Option<WriterActorFuture<O>>,
    shared: Arc<WriterShared<O>>,
    signal: Arc<RuntimeErrorState>,
    memory: Option<novarocks_memory::MemoryTrackingContext>,
    measurement: Option<Arc<OperatorInstanceMeasurement>>,
    settled: bool,
}
impl<O> WriterActorFrame<O> {
    fn retire(&mut self) {
        if let Some(future) = self.future.take() {
            self.shared.phase(WriterPhase::Retire);
            self.shared.dispose(future, None);
        }
        self.shared.clear_queue_usage();
    }
}
impl<O> Drop for WriterActorFrame<O> {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        self.retire();
        self.shared.interrupt();
        self.shared.set_done();
    }
}
impl<O: Send + 'static> WriterActorFrame<O> {
    fn new(
        start: WriterStart<O>,
        shared: Arc<WriterShared<O>>,
        config: AsyncWriterQueueConfig,
        signal: Arc<RuntimeErrorState>,
        memory: Option<novarocks_memory::MemoryTrackingContext>,
    ) -> Self {
        Self {
            future: Some(Box::pin(run_writer_actor(
                start,
                shared.clone(),
                config,
                signal.clone(),
                memory.clone(),
            ))),
            shared,
            signal,
            memory,
            measurement: None,
            settled: false,
        }
    }
}

/// Drive the writer to its end and always return. The terminal outcome is
/// published for the running operator. A cleanup failure is left for whoever
/// joins the actor.
async fn supervise_actor<O: Send + 'static>(mut frame: WriterActorFrame<O>) {
    let shared = frame.shared.clone();
    let signal = frame.signal.clone();
    let memory = frame.memory.clone();
    let mut timing_failed = false;
    let output = futures::future::poll_fn(|cx| {
        let future = frame.future.as_mut().expect("one original writer body");
        let call = shared.current_phase().operator_call();
        let (outcome, timing, time) = measure_call(signal.execution_measurements(), || {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| future.as_mut().poll(cx)))
        });
        if let Some(measurement) = &frame.measurement {
            measurement.record_call(call, time);
        }
        let panicked = outcome.is_err();
        let progress = outcome.unwrap_or_else(|payload| {
            shared.report_panic(shared.current_phase(), payload, &signal);
            Poll::Ready(None)
        });
        if let Err(error) = timing {
            timing_failed = true;
            if panicked
                || shared.abort_requested.load(Ordering::Acquire)
                || signal.is_stopped()
                || shared.error.lock().unwrap().is_some()
            {
                shared.record_cleanup(error.into());
            } else {
                shared.set_error(error.into(), &signal);
                // Wake an idle receiver or a cancel-safe open. Leave an
                // in-flight append, finish or abort with its original owner.
                shared.abort_notify.notify_one();
            }
        }
        progress
    })
    .await;
    frame.retire();
    if timing_failed {
        shared.dispose(output, None);
    } else if let Some(output) = output
        && let Err(error) = shared.publish_terminal_success(output, memory.as_ref())
    {
        shared.set_error(error, &signal);
    }
    shared.ensure_terminal_outcome(&signal);
    if !shared.done.load(Ordering::Acquire) {
        shared.set_done();
    }
    frame.settled = true;
}

#[derive(Clone, Copy)]
enum ReadyDelivery {
    Settle,
    KeepPrepared,
}

async fn await_supervised<
    T,
    F: Future<Output = Result<T, novarocks_connector_types::ConnectorError>>,
>(
    construct: impl FnOnce() -> F,
    shared: &WriterShared<impl Send>,
    signal: &RuntimeErrorState,
    phase: WriterPhase,
    cancel_open: bool,
    delivery: &mut ActorProducerDelivery<'_>,
    ready_delivery: ReadyDelivery,
) -> AwaitResult<ExecutionResult<T>> {
    shared.phase(phase);
    if cancel_open && shared.abort_requested.load(Ordering::Acquire) {
        return AwaitResult::Aborted;
    }
    delivery.begin_call();
    let mut future = match delivery
        .run(|| std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| Box::pin(construct()))))
    {
        Ok(Ok(future)) => future,
        Err(error) => return AwaitResult::Completed(Err(error)),
        Ok(Err(payload)) => {
            shared.report_panic(phase, payload, signal);
            return AwaitResult::Stopped;
        }
    };
    let poll = futures::future::poll_fn(|cx| {
        delivery.poll(
            || match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                future.as_mut().poll(cx)
            })) {
                Ok(Poll::Pending) => Poll::Pending,
                Ok(Poll::Ready(result)) => Poll::Ready(Ok(result)),
                Err(payload) => Poll::Ready(Err(payload)),
            },
            |error| shared.set_error(error, signal),
        )
    });
    let observed = if cancel_open {
        tokio::select! { biased; _=shared.abort_notify.notified()=>None, outcome=poll=>Some(outcome) }
    } else {
        Some(poll.await)
    };
    let outcome = match observed {
        None => None,
        Some(Ok(Ok(result))) => Some(Ok(result.map_err(|source| {
            ExecutionFailure::from(ConnectorCallFailure::new(
                phase.operation().expect("connector call phase"),
                source,
            ))
        }))),
        Some(Ok(Err(payload))) => Some(Err(shared.report_panic(phase, payload, signal))),
        Some(Err(error)) => Some(Ok(Err(error))),
    };
    if let Some(Ok(Err(original))) = &outcome {
        if phase.required() {
            shared.set_error(original.clone(), signal);
        } else {
            shared.record_cleanup(original.clone());
        }
    }
    // The call borrows the writer. Its destructor must finish before the
    // writer can be used again.
    let mut call = Some(future);
    let retired = delivery.cleanup(|| {
        shared.dispose(
            call.take().expect("one original connector future"),
            phase.operation(),
        )
    });
    let retired = match retired {
        Ok(retired) => retired,
        Err(failure) => {
            shared.record_cleanup(failure);
            // Refused coverage does not run the closure. The call still ends.
            if let Some(call) = call.take() {
                shared.dispose(call, phase.operation());
            }
            false
        }
    };
    if !retired {
        shared.dispose(outcome, None);
        return AwaitResult::Stopped;
    }
    if matches!(ready_delivery, ReadyDelivery::Settle)
        && matches!(&outcome, Some(Ok(Ok(_))))
        && let Err(error) = delivery.publish()
    {
        // A returned Open writer stays in original custody. The actor's first
        // stop check will abort it through the original lifecycle.
        shared.set_error(error, signal);
    }
    match outcome {
        Some(Err(primary)) => AwaitResult::Panicked(primary),
        Some(Ok(value)) => AwaitResult::Completed(value),
        None => AwaitResult::Aborted,
    }
}

async fn await_lifecycle<
    T,
    F: Future<Output = Result<T, novarocks_connector_types::ConnectorError>>,
>(
    construct: impl FnOnce() -> F,
    shared: &WriterShared<impl Send>,
    signal: &RuntimeErrorState,
    phase: WriterPhase,
    memory: Option<&novarocks_memory::MemoryTrackingContext>,
) -> AwaitResult<ExecutionResult<T>> {
    let mut delivery = ActorProducerDelivery::for_owner(memory);
    await_supervised(
        construct,
        shared,
        signal,
        phase,
        false,
        &mut delivery,
        ReadyDelivery::Settle,
    )
    .await
}

struct ConnectorWriter<O> {
    writer: Option<Box<dyn ConnectorBatchWriter>>,
    shared: Arc<WriterShared<O>>,
}
impl<O> ConnectorWriter<O> {
    fn as_mut(&mut self) -> &mut dyn ConnectorBatchWriter {
        self.writer
            .as_mut()
            .expect("one original connector writer")
            .as_mut()
    }
}
impl<O> Drop for ConnectorWriter<O> {
    fn drop(&mut self) {
        self.shared.phase(WriterPhase::Retire);
        self.shared.dispose(self.writer.take(), None);
    }
}

/// Run the writer's one abort to its real end. Its failure is recorded as this
/// actor's cleanup result; the deadline is only a diagnostic.
async fn abort_writer<O: Send>(
    writer: &mut dyn ConnectorBatchWriter,
    timeout: Duration,
    shared: &WriterShared<O>,
    runtime_error: &RuntimeErrorState,
) {
    let abort = await_lifecycle(
        move || writer.abort(),
        shared,
        runtime_error,
        WriterPhase::Abort,
        None,
    );
    tokio::pin!(abort);
    if tokio::time::timeout(timeout, abort.as_mut()).await.is_err() {
        tracing::warn!(
            error = %WriterFailure::AbortTimeout { timeout },
            "connector writer abort is still running"
        );
        abort.await;
    }
}

async fn fail_with_abort<O: Send>(
    writer: &mut dyn ConnectorBatchWriter,
    primary: ExecutionFailure,
    shared: &WriterShared<O>,
    config: AsyncWriterQueueConfig,
    runtime_error: &RuntimeErrorState,
) {
    // Publish the originating failure before awaiting cleanup. The writer
    // still owns its real exit, but sibling drivers can stop immediately.
    shared.set_error(primary, runtime_error);
    abort_writer(writer, config.abort_timeout, shared, runtime_error).await;
}

enum GovernedWriterFinish<O> {
    Sealed {
        output: O,
        fragments: Vec<ConnectorCommitFragment>,
    },
    /// The writer still owns its files and must abort.
    Unsealed(Option<O>),
    /// Nothing proves who owns the files, so the writer must not abort.
    Stopped,
}

fn may_seal_writer<O>(shared: &WriterShared<O>) -> bool {
    !shared.abort_requested.load(Ordering::Acquire) && shared.error.lock().unwrap().is_none()
}

async fn prepare_governed_writer_finish<O: Send>(
    writer: &mut dyn ConnectorBatchWriter,
    shared: &WriterShared<O>,
    signal: &RuntimeErrorState,
    mut delivery: ActorProducerDelivery<'_>,
    accepted_rows: u64,
    mapper: &mut Option<FinishMapper<O>>,
) -> GovernedWriterFinish<O> {
    let prepared = match await_supervised(
        move || writer.prepare_finish(),
        shared,
        signal,
        WriterPhase::Finish,
        false,
        &mut delivery,
        ReadyDelivery::KeepPrepared,
    )
    .await
    {
        AwaitResult::Completed(Ok(prepared)) => prepared,
        AwaitResult::Completed(Err(error)) | AwaitResult::Panicked(error) => {
            shared.set_error(error, signal);
            return GovernedWriterFinish::Unsealed(None);
        }
        AwaitResult::Stopped => return GovernedWriterFinish::Stopped,
        AwaitResult::Aborted => unreachable!("only an open future is cancel-safe"),
    };
    let mut output = None;
    if may_seal_writer(shared) {
        shared.phase(WriterPhase::Map);
        let mapped = delivery.run(|| {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                mapper.as_mut().expect("one original finish mapper")(
                    accepted_rows,
                    prepared.fragments(),
                )
            }))
        });
        match mapped {
            Ok(Ok(Ok(mapped))) => output = Some(mapped),
            Ok(Ok(Err(error))) | Err(error) => shared.set_error(error, signal),
            Ok(Err(payload)) => {
                shared.report_panic(WriterPhase::Map, payload, signal);
            }
        }
        shared.phase(WriterPhase::Retire);
        let mapper_released = shared.dispose(mapper.take(), None);
        if mapper_released && may_seal_writer(shared) {
            // The prepared inventory and encoded output are both still
            // owned when the Task decides whether the Connector may seal.
            match delivery.publish() {
                Ok(()) => {
                    let output = output.take().expect("authorized mapper output");
                    shared.phase(WriterPhase::Finish);
                    let sealed =
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| prepared.seal()));
                    return match sealed {
                        Ok(fragments) => GovernedWriterFinish::Sealed { output, fragments },
                        Err(payload) => {
                            // An unwind cannot prove which side of the actual
                            // seal still owns deletion authority.
                            shared.report_panic(WriterPhase::Finish, payload, signal);
                            shared.phase(WriterPhase::Retire);
                            shared.dispose(output, None);
                            GovernedWriterFinish::Stopped
                        }
                    };
                }
                Err(error) => shared.set_error(error, signal),
            }
        }
    }
    // End the original inventory borrow. Its writer still owns deletion and
    // returns to the original Abort path, including after a Work refusal.
    shared.phase(WriterPhase::Retire);
    if !shared.dispose(prepared, None) {
        shared.dispose(output, None);
        return GovernedWriterFinish::Stopped;
    }
    GovernedWriterFinish::Unsealed(output)
}

fn checked_accepted_rows(current: u64, rows: usize) -> ExecutionResult<u64> {
    let incoming = u64::try_from(rows).map_err(|_| WriterFailure::AcceptedRowsOverflow {
        current,
        incoming: rows,
    })?;
    current.checked_add(incoming).ok_or_else(|| {
        WriterFailure::AcceptedRowsOverflow {
            current,
            incoming: rows,
        }
        .into()
    })
}

async fn run_writer_actor<O: Send + 'static>(
    start: WriterStart<O>,
    shared: Arc<WriterShared<O>>,
    config: AsyncWriterQueueConfig,
    runtime_error: Arc<RuntimeErrorState>,
    memory: Option<novarocks_memory::MemoryTrackingContext>,
) -> Option<O> {
    let WriterStart {
        execution,
        request,
        mut receiver,
        finish_mapper,
    } = start;
    let execution_ref = execution.as_ref();
    let mut delivery = ActorProducerDelivery::for_owner(memory.as_ref());
    let writer = match await_supervised(
        move || execution_ref.open_writer(request),
        shared.as_ref(),
        &runtime_error,
        WriterPhase::Open,
        true,
        &mut delivery,
        ReadyDelivery::Settle,
    )
    .await
    {
        AwaitResult::Completed(Ok(writer)) => writer,
        AwaitResult::Completed(Err(error)) => {
            shared.set_error(error, &runtime_error);
            return None;
        }
        AwaitResult::Aborted | AwaitResult::Panicked(_) | AwaitResult::Stopped => return None,
    };
    let mut writer = ConnectorWriter {
        writer: Some(writer),
        shared: shared.clone(),
    };
    let mut finish_mapper = Some(finish_mapper);
    let mut accepted_rows = 0u64;

    loop {
        let failed = shared.error.lock().unwrap().is_some();
        if shared.abort_requested.load(Ordering::Acquire) || failed {
            abort_writer(
                writer.as_mut(),
                config.abort_timeout,
                shared.as_ref(),
                &runtime_error,
            )
            .await;
            return None;
        }
        let command = tokio::select! {
            biased;
            _ = shared.abort_notify.notified() => continue,
            command = receiver.recv() => command,
        };
        let Some(command) = command else {
            abort_writer(
                writer.as_mut(),
                config.abort_timeout,
                shared.as_ref(),
                &runtime_error,
            )
            .await;
            return None;
        };
        match command {
            WriterCommand::Append(command) => {
                let rows = command.rows;
                let bytes = command.bytes;
                let WriterAppendBatch {
                    position_shard_source,
                    batch,
                    projection,
                    construction,
                } = command.batch;
                let writer_call = writer.as_mut();
                let outcome = await_lifecycle(
                    move || async move {
                        match position_shard_source {
                            Some(source) => writer_call.append_position_shards(source, batch).await,
                            None => writer_call.append(batch).await,
                        }
                    },
                    shared.as_ref(),
                    &runtime_error,
                    WriterPhase::Append,
                    memory.as_ref(),
                )
                .await;
                // The actual append future has returned. Only now can its
                // shared type, copy loans, and retained accounting exit.
                drop(projection);
                drop(construction);
                drop(command._transferred_accounting);
                shared.release_append(rows, bytes);
                let accepted = match outcome {
                    AwaitResult::Completed(Ok(())) => checked_accepted_rows(accepted_rows, rows),
                    AwaitResult::Completed(Err(error)) | AwaitResult::Panicked(error) => Err(error),
                    AwaitResult::Stopped => return None,
                    AwaitResult::Aborted => unreachable!("only an open future is cancel-safe"),
                };
                match accepted {
                    Ok(total) => accepted_rows = total,
                    Err(error) => {
                        fail_with_abort(
                            writer.as_mut(),
                            error,
                            shared.as_ref(),
                            config,
                            &runtime_error,
                        )
                        .await;
                        return None;
                    }
                }
            }
            WriterCommand::Finish => {
                if memory.is_some() {
                    match prepare_governed_writer_finish(
                        writer.as_mut(),
                        shared.as_ref(),
                        &runtime_error,
                        ActorProducerDelivery::for_owner(memory.as_ref()),
                        accepted_rows,
                        &mut finish_mapper,
                    )
                    .await
                    {
                        GovernedWriterFinish::Sealed { output, fragments } => {
                            let count = fragments.len();
                            shared.phase(WriterPhase::Retire);
                            shared.notify(|| writer.as_mut().observe_sealed_finish(count));
                            shared.dispose(fragments, None);
                            return Some(output);
                        }
                        GovernedWriterFinish::Unsealed(output) => {
                            abort_writer(
                                writer.as_mut(),
                                config.abort_timeout,
                                shared.as_ref(),
                                &runtime_error,
                            )
                            .await;
                            shared.phase(WriterPhase::Retire);
                            shared.dispose(finish_mapper.take(), None);
                            shared.dispose(output, None);
                            return None;
                        }
                        GovernedWriterFinish::Stopped => return None,
                    }
                }
                let writer_call = writer.as_mut();
                let fragments = match await_lifecycle(
                    move || writer_call.finish(),
                    shared.as_ref(),
                    &runtime_error,
                    WriterPhase::Finish,
                    None,
                )
                .await
                {
                    AwaitResult::Completed(Ok(fragments)) => fragments,
                    AwaitResult::Completed(Err(error)) | AwaitResult::Panicked(error) => {
                        fail_with_abort(
                            writer.as_mut(),
                            error,
                            shared.as_ref(),
                            config,
                            &runtime_error,
                        )
                        .await;
                        return None;
                    }
                    AwaitResult::Stopped => return None,
                    AwaitResult::Aborted => unreachable!("only an open future is cancel-safe"),
                };
                if shared.abort_requested.load(Ordering::Acquire) {
                    abort_writer(
                        writer.as_mut(),
                        config.abort_timeout,
                        shared.as_ref(),
                        &runtime_error,
                    )
                    .await;
                    return None;
                }
                let mut mapper = finish_mapper
                    .take()
                    .expect("connector writer finish mapper is consumed exactly once");
                shared.phase(WriterPhase::Map);
                let mapped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    mapper(accepted_rows, fragments.as_slice())
                }))
                .unwrap_or_else(|payload| {
                    Err(shared.report_panic(WriterPhase::Map, payload, &runtime_error))
                });
                if let Err(cause) = &mapped {
                    shared.set_error(cause.clone(), &runtime_error);
                }
                shared.phase(WriterPhase::Retire);
                let mapper_released = shared.dispose(mapper, None);
                let input_released = shared.dispose(fragments, None);
                match mapped {
                    Ok(output) if mapper_released && input_released => return Some(output),
                    Ok(output) => {
                        abort_writer(
                            writer.as_mut(),
                            config.abort_timeout,
                            shared.as_ref(),
                            &runtime_error,
                        )
                        .await;
                        shared.phase(WriterPhase::Retire);
                        shared.dispose(output, None);
                    }
                    Err(error) => {
                        fail_with_abort(
                            writer.as_mut(),
                            error,
                            shared.as_ref(),
                            config,
                            &runtime_error,
                        )
                        .await;
                    }
                }
                return None;
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
