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

//! These tests drive private dormant registrations, deferred settlement,
//! and the original Root and receiver exit records through the Task owner.

use super::PreparedTaskExecution;
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::{Duration, Instant};

use arrow::array::Int32Array;
use arrow::datatypes::{DataType, Field, Schema};

use crate::exec::chunk::Chunk;
use crate::exec::fragment::program::FragmentContractVersion;
use crate::runtime::query_options::QueryOptions;
use crate::runtime::task::instance::{
    ExchangeInputAssignments, TaskInstanceSpec, TaskKey, TaskRuntimeOptions, TaskSinkAssignment,
};
use crate::runtime::task::io::{
    ExchangeReceiverKey, ExchangeReceiverPort, ExchangeReceiverRegistration,
    ExecutionRuntimeExchangeReceiverPort, ResultAbort, TaskIoError,
};
use novarocks_cluster_types::UniqueId;
use novarocks_execution_types::QueryId;
use novarocks_local_program::SlotId;

use super::{
    CompiledTaskSubmission, LocalTaskOutcome, LocalTaskPrepareContext, RunningTaskExecution,
    TaskCancelDetail, prepare_compiled_task,
};

/// Loan the actual registration to the two preparation rollback fixtures;
/// all registration, decoding and cleanup stay on the original port.
pub(in crate::runtime::task::handle) struct ReceiverConstructionPort {
    delegate: ExecutionRuntimeExchangeReceiverPort,
    cancelled: AtomicUsize,
    removed: AtomicUsize,
    pub(in crate::runtime::task::handle) registrations: Mutex<Vec<ExchangeReceiverRegistration>>,
}

impl ReceiverConstructionPort {
    pub(in crate::runtime::task::handle) fn new(
        runtime: Arc<crate::runtime::execution_runtime::ExecutionRuntime>,
    ) -> Arc<Self> {
        Arc::new(Self {
            delegate: ExecutionRuntimeExchangeReceiverPort::new(runtime),
            cancelled: AtomicUsize::new(0),
            removed: AtomicUsize::new(0),
            registrations: Mutex::new(Vec::new()),
        })
    }
}

impl ExchangeReceiverPort for ReceiverConstructionPort {
    fn bind_unit_receiver(
        &self,
        key: ExchangeReceiverKey,
        streams: Vec<novarocks_execution_types::ExchangeStreamIdentity>,
        control: Arc<crate::runtime::runtime_state::RuntimeErrorState>,
        grantable_unit_bytes: u64,
        observation: Option<novarocks_memory::lane::LaneShards>,
    ) -> Result<(), crate::runtime::exchange::ExchangeFailure> {
        self.delegate
            .bind_unit_receiver(key, streams, control, grantable_unit_bytes, observation)
    }
    fn register_unit_demand(
        &self,
        key: ExchangeReceiverKey,
        entry: crate::runtime::task::io::exchange_unit::ExchangeDemandEntry,
    ) -> Result<
        crate::runtime::task::io::exchange_unit::ExchangeStreamObservation,
        novarocks_failure_types::FailureFact,
    > {
        self.delegate.register_unit_demand(key, entry)
    }
    fn receive_unit(
        &self,
        key: ExchangeReceiverKey,
        frame: crate::runtime::task::io::exchange_unit::ExchangeUnitReceiverFrame,
    ) -> Result<
        crate::runtime::task::io::exchange_unit::ExchangeUnitReceipt,
        novarocks_failure_types::FailureFact,
    > {
        self.delegate.receive_unit(key, frame)
    }
    fn unit_sender_states(
        &self,
        sender: novarocks_cluster_types::WorkerProcessId,
        after: Option<novarocks_execution_types::ExchangeStreamIdentity>,
        limit: usize,
    ) -> Result<
        Vec<crate::runtime::task::io::exchange_unit::ExchangeStreamObservation>,
        novarocks_failure_types::FailureFact,
    > {
        self.delegate.unit_sender_states(sender, after, limit)
    }
    fn set_unit_state_listener(
        &self,
        listener: Arc<dyn crate::runtime::task::io::exchange_unit::ExchangeUnitStateListener>,
    ) -> Result<(), novarocks_failure_types::FailureFact> {
        self.delegate.set_unit_state_listener(listener)
    }

    fn register(
        &self,
        registration: ExchangeReceiverRegistration,
    ) -> Result<(), crate::runtime::exchange::ExchangeFailure> {
        self.delegate.register(registration.clone())?;
        self.registrations.lock().unwrap().push(registration);
        Ok(())
    }
    fn register_with_close_observer(
        &self,
        registration: ExchangeReceiverRegistration,
    ) -> Result<
        crate::runtime::exchange::ExchangeReceiverCloseObserver,
        crate::runtime::exchange::ExchangeFailure,
    > {
        let observer = self
            .delegate
            .register_with_close_observer(registration.clone())?;
        self.registrations.lock().unwrap().push(registration);
        Ok(observer)
    }
    fn cancel(&self, key: ExchangeReceiverKey) {
        self.cancelled.fetch_add(1, Ordering::SeqCst);
        self.delegate.cancel(key);
    }
    fn cancel_failed(&self, key: ExchangeReceiverKey) {
        self.cancelled.fetch_add(1, Ordering::SeqCst);
        self.delegate.cancel_failed(key);
    }
    fn remove(&self, key: ExchangeReceiverKey) {
        self.removed.fetch_add(1, Ordering::SeqCst);
        self.delegate.remove(key);
    }
    fn cancel_task(&self, task_key: novarocks_execution_types::TaskIdentity) {
        self.delegate.cancel_task(task_key);
    }
    fn receiver_pin(
        &self,
        key: ExchangeReceiverKey,
        expected_senders: usize,
    ) -> Result<
        crate::runtime::exchange::ExchangeReceiverPin,
        crate::runtime::exchange::ExchangeFailure,
    > {
        self.delegate.receiver_pin(key, expected_senders)
    }
    fn stream_close_facts(
        &self,
        key: ExchangeReceiverKey,
        expected: &[novarocks_execution_types::ExchangeStreamIdentity],
    ) -> Result<
        Vec<novarocks_execution_types::ExchangeStreamClose>,
        crate::runtime::exchange::ExchangeFailure,
    > {
        self.delegate.stream_close_facts(key, expected)
    }

    fn snapshot(
        &self,
        key: ExchangeReceiverKey,
    ) -> Option<crate::runtime::exchange::ExchangeReceiverSnapshot> {
        self.delegate.snapshot(key)
    }
}

pub(super) fn empty_submission(task_key: UniqueId) -> CompiledTaskSubmission {
    program_submission(
        task_key,
        crate::exec::operators::family_fixture::empty_local_program(),
    )
}

fn submission(
    task_key: UniqueId,
    chunk: Chunk,
    sink: novarocks_physical_plan::FragmentSink,
) -> CompiledTaskSubmission {
    let program = crate::exec::pipeline::builder::values_chunk_program(&chunk, sink);
    program_submission(task_key, program)
}
fn program_submission(
    task_key: UniqueId,
    program: Arc<novarocks_local_program::LocalProgram>,
) -> CompiledTaskSubmission {
    let instance = TaskInstanceSpec::new(
        FragmentContractVersion::CURRENT,
        QueryId::new(task_key.high() - 2, task_key.low() - 2),
        TaskKey::new(task_key),
        ExchangeInputAssignments::default(),
        TaskSinkAssignment::None,
        TaskRuntimeOptions::new(QueryOptions::default()),
        NonZeroUsize::MIN,
    );
    CompiledTaskSubmission::try_new(
        program,
        super::super::scan::CompiledScanSources::new(),
        instance,
    )
    .unwrap()
}

#[test]
fn compiled_prepare_refuses_a_final_result_without_a_frozen_contract() {
    let input = submission(
        UniqueId::new(390, 391),
        one_row_chunk(),
        novarocks_physical_plan::FragmentSink::Result,
    );
    let error = match prepare_compiled_task(input, LocalTaskPrepareContext::default()) {
        Err(error) => error,
        Ok(_) => panic!("unbound final result was accepted"),
    };
    assert_eq!(error.stage(), super::LocalTaskLaunchStage::Register);
    assert!(
        error
            .detail()
            .contains("requires a frozen Root output contract")
    );
}

fn static_submission(
    task_key: UniqueId,
    chunk: Chunk,
    sink: novarocks_local_program::StaticSinkProgram,
) -> CompiledTaskSubmission {
    let sink = match sink {
        novarocks_local_program::StaticSinkProgram::RootResult(contract) => {
            novarocks_physical_plan::FragmentSink::RootResult(Box::new(contract.as_ref().clone()))
        }
        _ => panic!("lifecycle fixture requires an admitted result sink"),
    };
    submission(task_key, chunk, sink)
}

fn one_row_chunk() -> Chunk {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int32,
        false,
    )]));
    let batch = arrow::record_batch::RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![7]))],
    )
    .expect("one row batch");
    crate::exec::chunk::typed_fixture::chunk(
        batch,
        &[SlotId::new(1)],
        &[novarocks_scalar_types::FunctionValueType::new(
            DataType::Int32,
            false,
        )],
    )
}

pub(super) fn count_sink() -> novarocks_physical_plan::FragmentSink {
    novarocks_physical_plan::FragmentSink::RootResult(Box::new(
        novarocks_result_types::RootOutputContract::new(
            novarocks_result_types::RootProfileId::V1,
            novarocks_result_types::FrozenRootOutput::CountOnly,
        ),
    ))
}
pub(super) struct BoundedRootSession {
    pub(super) chunks: Mutex<Vec<Chunk>>,
    immediate: bool,
    blocking: Option<Arc<BlockingResultSession>>,
    _holder: Option<UnknownResultHolder>,
    spec: crate::runtime::task::io::RootResultWriteSpec,
    authority: crate::runtime::task::io::RootInputAuthority,
    input: Mutex<Option<crate::runtime::task::io::RootResultInput>>,
    finishing: AtomicBool,
    exited: AtomicBool,
    exit_observable: Arc<crate::runtime::observable::Observable>,
    exit_waker: Mutex<Option<std::task::Waker>>,
    pub(super) aborts: Mutex<Vec<ResultAbort>>,
}
impl BoundedRootSession {
    pub(super) fn new() -> Arc<Self> {
        use novarocks_execution_types::{AttemptId, QueryExecutionId, StageId, TaskId};
        let task = novarocks_execution_types::TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(390, 391), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        Self::for_task(task, false, None)
    }
    pub(super) fn collecting() -> Arc<Self> {
        let mut root = Self::new();
        Arc::get_mut(&mut root).unwrap().immediate = true;
        root
    }
    fn blocked(session: Arc<BlockingResultSession>) -> Arc<Self> {
        let mut root = Self::collecting();
        Arc::get_mut(&mut root).unwrap().blocking = Some(session);
        root
    }
    pub(super) fn for_task(
        task: novarocks_execution_types::TaskIdentity,
        immediate: bool,
        blocking: Option<Arc<BlockingResultSession>>,
    ) -> Arc<Self> {
        let spec = crate::runtime::task::io::RootResultWriteSpec {
            task,
            contract: Arc::new(novarocks_result_types::RootOutputContract::new(
                novarocks_result_types::RootProfileId::V1,
                novarocks_result_types::FrozenRootOutput::CountOnly,
            )),
        };
        Arc::new(Self {
            authority: crate::runtime::task::io::RootInputAuthority::new(
                &spec,
                Arc::new(crate::runtime::execution_health::ExecutionHealth::new()),
            ),
            spec,
            immediate,
            blocking,
            _holder: None,
            chunks: Mutex::new(Vec::new()),
            input: Mutex::new(None),
            finishing: AtomicBool::new(false),
            exited: AtomicBool::new(false),
            exit_observable: Arc::new(crate::runtime::observable::Observable::new()),
            exit_waker: Mutex::new(None),
            aborts: Mutex::new(Vec::new()),
        })
    }
    fn actual_exit(&self) {
        let input = self.input.lock().unwrap().take();
        if let Some(input) = input {
            let (chunk, mut permit) = input.into_cleanup_parts();
            drop(chunk);
            assert_eq!(
                permit.retire(),
                crate::runtime::task::io::RootWorkExitProgress::Exited
            );
        }
        self.exited.store(true, Ordering::Release);
        let exit_waker = self.exit_waker.lock().unwrap().clone();
        self.exit_observable.notify_observers();
        if let Some(waker) = exit_waker {
            waker.wake();
        }
        self.authority.observable().notify_observers();
    }
    pub(super) fn context(self: &Arc<Self>) -> LocalTaskPrepareContext {
        let owner = crate::runtime::task_control::test_support::owner_for(self.spec.task);
        self.context_with_control(Arc::new(
            owner.view(novarocks_execution_types::TaskFailurePhase::Execution),
        ))
        .with_completion_work(owner.issue_fixture_completion_work())
    }
    fn context_with_control(
        self: &Arc<Self>,
        control: Arc<crate::runtime::task_control::TaskExecutionControl>,
    ) -> LocalTaskPrepareContext {
        LocalTaskPrepareContext::default()
            .with_task_control(control)
            .with_result_identity(self.spec.task)
            .with_root_result_session(
                Arc::clone(self) as Arc<dyn crate::runtime::task::io::RootResultSession>
            )
    }
    fn submission(&self) -> CompiledTaskSubmission {
        static_submission(
            UniqueId::new(399, 400),
            one_row_chunk(),
            novarocks_local_program::StaticSinkProgram::RootResult(Arc::clone(&self.spec.contract)),
        )
    }
}
impl crate::runtime::task::io::RootResultSession for BoundedRootSession {
    fn spec(&self) -> &crate::runtime::task::io::RootResultWriteSpec {
        &self.spec
    }
    fn try_acquire_input(
        &self,
    ) -> Result<crate::runtime::task::io::RootInputAdmission, TaskIoError> {
        self.authority.try_acquire()
    }
    fn writable_observable(&self) -> Arc<crate::runtime::observable::Observable> {
        self.authority.observable()
    }
    fn submit_input(
        &self,
        offered: &mut Option<crate::runtime::task::io::RootResultInput>,
    ) -> Result<(), TaskIoError> {
        let input = offered
            .as_ref()
            .expect("root submission owns its offered slot");
        assert!(self.authority.owns_original(input.permit()));
        if self.finishing.load(Ordering::Acquire)
            || self.exited.load(Ordering::Acquire)
            || !self.aborts.lock().unwrap().is_empty()
        {
            return Err(TaskIoError::new(
                crate::runtime::task::io::TaskIoOperation::ResultWrite,
                crate::runtime::task::io::TaskIoErrorKind::Cancelled,
                "fixture root input is closed",
            ));
        }
        if let Some(blocking) = &self.blocking {
            blocking.write()?;
        }
        if self.immediate {
            let (chunk, mut permit) = offered.take().unwrap().into_cleanup_parts();
            self.chunks.lock().unwrap().push(chunk);
            assert_eq!(
                permit.retire(),
                crate::runtime::task::io::RootWorkExitProgress::Exited
            );
            return Ok(());
        }
        let mut accepted = self.input.lock().unwrap();
        assert!(accepted.is_none());
        // All validation and locking precede this pure ownership transfer.
        *accepted = offered.take();
        Ok(())
    }
    fn finish_input(&self) -> Result<(), TaskIoError> {
        self.finishing.store(true, Ordering::Release);
        if self.immediate {
            self.actual_exit();
        }
        Ok(())
    }
    fn producer_state(&self) -> crate::runtime::task::io::RootProducerState {
        use crate::runtime::task::io::RootProducerState;
        if self.exited.load(Ordering::Acquire) {
            RootProducerState::NodeExecutionHeld
        } else if self.finishing.load(Ordering::Acquire) {
            RootProducerState::Finishing
        } else {
            RootProducerState::Accepting
        }
    }
    fn producer_exit_observable(&self) -> Arc<crate::runtime::observable::Observable> {
        self.exit_observable.clone()
    }
    fn poll_producer_exit(
        &self,
        waker: &std::task::Waker,
    ) -> crate::runtime::task::io::RootWorkExitProgress {
        use crate::runtime::task::io::RootWorkExitProgress;
        let mut registered = self.exit_waker.lock().unwrap();
        if let Some(previous) = registered.as_ref() {
            if !previous.will_wake(waker) {
                return RootWorkExitProgress::Unresolved;
            }
        } else {
            *registered = Some(waker.clone());
        }
        let issuer = self.authority.input_exit_progress();
        if issuer == RootWorkExitProgress::Unresolved {
            RootWorkExitProgress::Unresolved
        } else if self.exited.load(Ordering::Acquire) && issuer == RootWorkExitProgress::Exited {
            RootWorkExitProgress::Exited
        } else {
            RootWorkExitProgress::Pending
        }
    }
    fn abort(&self, reason: ResultAbort) {
        let mut aborts = self.aborts.lock().unwrap();
        if aborts.is_empty() {
            aborts.push(reason);
        }
        drop(aborts);
        self.authority.close();
        if let Some(blocking) = &self.blocking {
            blocking.abort();
        }
        if self.immediate {
            self.actual_exit();
        }
    }
}
#[test]
fn bounded_root_requires_exact_session() {
    let root = BoundedRootSession::new();
    let mut missing = root.context();
    missing.root_result_session = None;
    assert!(prepare_compiled_task(root.submission(), missing).is_err());
    assert!(root.aborts.lock().unwrap().is_empty());
    let wrong = BoundedRootSession::new();
    let owner = crate::runtime::task_control::test_support::owner_for(root.spec.task);
    assert!(
        prepare_compiled_task(
            root.submission(),
            wrong
                .context_with_control(Arc::new(
                    owner.view(novarocks_execution_types::TaskFailurePhase::Execution)
                ))
                .with_result_identity(root.spec.task)
                .with_completion_work(owner.issue_fixture_completion_work())
        )
        .is_err()
    );
    assert_eq!(
        wrong.aborts.lock().unwrap().as_slice(),
        &[ResultAbort::PrepareRollback]
    );
}
#[test]
fn bounded_root_prepare_rollback_aborts_the_exact_provisional_owner() {
    let root = BoundedRootSession::new();
    assert!(
        prepare_compiled_task(
            root.submission(),
            root.context()
                .with_prepare_failure(super::PrepareFailurePoint::AfterResult)
        )
        .is_err()
    );
    assert_eq!(
        root.aborts.lock().unwrap().as_slice(),
        &[ResultAbort::PrepareRollback]
    );
    let root = BoundedRootSession::new();
    let dormant = prepare_compiled_task(root.submission(), root.context()).unwrap();
    drop(dormant);
    assert_eq!(
        root.aborts.lock().unwrap().as_slice(),
        &[ResultAbort::NeverStarted]
    );
}
#[test]
fn bounded_root_success_waits_actual_producer_exit_then_preserves_node_execution_ownership() {
    let root = BoundedRootSession::new();
    let running = prepare_compiled_task(root.submission(), root.context())
        .unwrap()
        .start();
    let deadline = Instant::now() + Duration::from_secs(2);
    while !root.finishing.load(Ordering::Acquire) && Instant::now() < deadline {
        std::thread::yield_now();
    }
    assert!(root.finishing.load(Ordering::Acquire));
    assert!(running.stopped_fact().is_none());
    assert!(root.input.lock().unwrap().is_some());
    root.actual_exit();
    let fact = running.join();
    assert!(matches!(fact.outcome(), LocalTaskOutcome::Succeeded));
    drop(running);
    assert!(
        root.aborts.lock().unwrap().is_empty(),
        "success and task-handle drop must not close the context-held root"
    );
}

#[test]
fn bounded_root_cancellation_retains_host_input_until_actual_exit() {
    let root = BoundedRootSession::new();
    let task = crate::runtime::task_control::test_support::owner_for(root.spec.task);
    let control = Arc::new(task.view(novarocks_execution_types::TaskFailurePhase::Execution));
    let running = prepare_compiled_task(
        root.submission(),
        root.context_with_control(control)
            .with_completion_work(task.issue_fixture_completion_work()),
    )
    .unwrap()
    .start();
    let deadline = Instant::now() + Duration::from_secs(2);
    while !root.finishing.load(Ordering::Acquire) && Instant::now() < deadline {
        std::thread::yield_now();
    }
    assert!(root.finishing.load(Ordering::Acquire));
    novarocks_execution_types::TaskConclusionPort::submit(
        task.as_ref(),
        novarocks_execution_types::TaskConclusionProposal::Canceled(
            novarocks_execution_types::CancelReason::UpstreamNoLongerNeeded,
        ),
    );
    running.cancel(TaskCancelDetail::new("root cancellation probe"));
    assert!(running.stopped_fact().is_none());
    assert!(
        root.input.lock().unwrap().is_some(),
        "the admitted host input remains physically held during cancellation"
    );
    root.actual_exit();
    assert!(matches!(
        running.join().outcome(),
        LocalTaskOutcome::Cancelled { .. }
    ));
    assert_eq!(
        root.aborts.lock().unwrap().len(),
        1,
        "abort is a single logical decision"
    );
}

#[derive(Default)]
struct ResultAbortGate {
    entered: AtomicBool,
    released: Mutex<bool>,
    cv: Condvar,
}
impl ResultAbortGate {
    fn wait(&self) {
        self.entered.store(true, Ordering::Release);
        let guard = self.released.lock().unwrap();
        drop(self.cv.wait_while(guard, |released| !*released).unwrap());
    }
    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.cv.notify_all();
    }
}
struct ResultAbortInterrupt {
    gate: Arc<ResultAbortGate>,
    thread: Option<std::thread::JoinHandle<()>>,
}
impl ResultAbortInterrupt {
    fn join(&mut self) {
        self.gate.release();
        self.thread.take().unwrap().join().unwrap();
    }
}
impl Drop for ResultAbortInterrupt {
    fn drop(&mut self) {
        self.gate.release();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

pub(super) struct BlockingResultSession {
    write_failure: Option<super::super::ExecutionFailure>,
    write_panic: bool,
    abort_gate: Mutex<Option<Arc<ResultAbortGate>>>,
    entered: AtomicBool,
    released: Mutex<bool>,
    released_cv: Condvar,
    aborted: AtomicBool,
}

impl BlockingResultSession {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            write_failure: None,
            write_panic: false,
            abort_gate: Mutex::new(None),
            entered: AtomicBool::new(false),
            released: Mutex::new(false),
            released_cv: Condvar::new(),
            aborted: AtomicBool::new(false),
        })
    }

    fn release(&self) {
        *self.released.lock().expect("result release lock") = true;
        self.released_cv.notify_all();
    }
}

impl BlockingResultSession {
    fn write(&self) -> Result<(), TaskIoError> {
        self.entered.store(true, Ordering::Release);
        let mut released = self.released.lock().expect("result release lock");
        while !*released && !self.aborted.load(Ordering::Acquire) {
            released = self
                .released_cv
                .wait(released)
                .expect("result release wait");
        }
        drop(released);
        assert!(!self.write_panic, "deferred fragment result write panic");
        if let Some(failure) = &self.write_failure {
            return Err(TaskIoError::from_domain(
                crate::runtime::task::io::TaskIoOperation::ResultWrite,
                crate::runtime::task::io::TaskIoErrorKind::Internal,
                failure.clone(),
            ));
        }
        Ok(())
    }

    fn abort(&self) {
        let gate = self.abort_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.wait();
        }
        self.aborted.store(true, Ordering::Release);
        self.released_cv.notify_all();
    }
}

fn deferred_task_owner(
    id: UniqueId,
) -> Arc<crate::runtime::task_control::test_support::DeferredOwner> {
    use novarocks_execution_types::TaskIdentity;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, StageId, TaskId};
    crate::runtime::task_control::test_support::deferred_owner_for(TaskIdentity::new(
        QueryExecutionId::new(
            QueryId::new(id.high() - 2, id.low() - 2),
            AttemptId::new(1).unwrap(),
        )
        .unwrap(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    ))
}
fn deferred_task_with_receiver(
    id: UniqueId,
    owner: &Arc<crate::runtime::task_control::test_support::DeferredOwner>,
    session: Option<Arc<BlockingResultSession>>,
) -> (
    super::PreparedTaskExecution,
    Arc<ReceiverConstructionPort>,
    ExchangeReceiverKey,
) {
    use novarocks_execution_types::{TaskConclusionPort, TaskFailurePhase};
    let runtime = crate::runtime::execution_runtime::test_execution_runtime();
    let port = ReceiverConstructionPort::new(runtime.clone());
    let control = Arc::new(owner.view(TaskFailurePhase::Execution));
    let mut context = LocalTaskPrepareContext::default()
        .with_task_control(control.clone())
        .with_result_identity(owner.identity())
        .with_completion_work(owner.issue_fixture_completion_work())
        .with_execution_runtime(runtime)
        .with_exchange_receiver_port(port.clone());
    let input = if let Some(session) = session {
        context = context.with_root_result_session(BoundedRootSession::for_task(
            owner.identity(),
            true,
            Some(session),
        ));
        submission(id, one_row_chunk(), count_sink())
    } else {
        empty_submission(id)
    };
    let mut dormant = prepare_compiled_task(input, context).unwrap();
    let tracker = crate::runtime::layout_probe::LayoutProbe::new("deferred retirement fixture");
    let factory = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        tracker, Arc::new(crate::runtime::runtime_state::RuntimeErrorState::for_task(control)),
    ).unwrap();
    let declaration =
        crate::exec::chunk::typed_fixture::layout(Arc::new(Schema::empty()), &[], &[]);
    let schema = factory.create_compiled_chunk_schema(&declaration).unwrap();
    let key = ExchangeReceiverKey {
        task: owner.identity(),
        node_id: 73,
    };
    dormant
        .resources
        .acquire_compiled_exchange(
            vec![ExchangeReceiverRegistration {
                key,
                expected_senders: 1,
                wire_chunk_schema: schema.clone(),
                expected_chunk_schema: schema,
                column_binding: crate::runtime::exchange::ExchangeColumnBinding::Positional,
                creation_factory: factory,
            }],
            None,
        )
        .unwrap();
    (dormant, port, key)
}
fn wait_for_task_probe(mut ready: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(2);
    while !ready() && Instant::now() < deadline {
        std::thread::yield_now();
    }
    assert!(ready(), "the actual driver reaches the controlled point");
}
#[test]
fn actual_strict_input_failure_waits_for_deferred_task_settlement() {
    use novarocks_execution_types::TaskConclusionPort;
    for consumed in [false, true] {
        let id = UniqueId::new(84100 + i64::from(consumed), 1);
        let owner = deferred_task_owner(id);
        let (dormant, port, key) = deferred_task_with_receiver(id, &owner, None);
        let task = owner.identity();
        let source_task = novarocks_execution_types::TaskIdentity::new(
            task.query_execution_id(),
            novarocks_execution_types::StageId::new(99).unwrap(),
            novarocks_execution_types::TaskId::new(1).unwrap(),
            task.worker_process_id(),
        );
        let stream = novarocks_execution_types::ExchangeStreamIdentity::try_new(
            novarocks_execution_types::ExchangeSource::new(source_task, 0),
            task,
            novarocks_execution_types::FragmentNodeId::new(key.node_id),
        )
        .unwrap();
        port.bind_unit_receiver(
            key,
            vec![stream],
            Arc::new(crate::runtime::runtime_state::RuntimeErrorState::for_task(
                Arc::new(owner.view(novarocks_execution_types::TaskFailurePhase::Execution)),
            )),
            64 * 1024 * 1024,
            None,
        )
        .unwrap();
        port.register_unit_demand(
            key,
            crate::runtime::task::io::exchange_unit::ExchangeDemandEntry::test_end(stream, 1, 0),
        )
        .unwrap();
        if consumed {
            let pin = port.receiver_pin(key, 1).unwrap();
            assert!(matches!(
                pin.consume_unit_for_fixture(1).unwrap(),
                Some(crate::runtime::exchange::ExchangePopResult::Finished(_))
            ));
            pin.complete_input_consumption(1).unwrap();
        }
        let original: super::super::ExecutionFailure =
            novarocks_functions::KernelFailure::InvalidProgram(
                novarocks_functions::KernelDiagnostic::new("required input remains unread"),
            )
            .into();
        let failure = original.clone();
        let receiver = port.clone();
        let dormant = dormant.with_success_validator(move || {
            let closes = receiver
                .stream_close_facts(key, &[stream])
                .map_err(|cause| cause.into_execution())?;
            if closes.iter().all(|close| {
                matches!(
                    close.disposition,
                    novarocks_execution_types::ExchangeCloseDisposition::Consumed { .. }
                )
            }) {
                Ok(())
            } else {
                Err(failure)
            }
        });
        let running = dormant.start();
        wait_for_task_probe(|| owner.pending_settlements() > 0);
        assert!(
            owner.accepted().is_none(),
            "handoff does not imply an accepted conclusion"
        );
        assert!(running.stopped_fact().is_none());
        assert!(port.snapshot(key).is_some());
        assert_eq!(port.removed.load(Ordering::SeqCst), 0);
        owner.advance_all();
        let terminal = running.stopped_fact().unwrap();
        if consumed {
            assert!(matches!(terminal.outcome(), LocalTaskOutcome::Succeeded));
            assert_eq!(port.removed.load(Ordering::SeqCst), 1);
        } else {
            let LocalTaskOutcome::Failed(error) = terminal.outcome() else {
                panic!("strict input failure wins after settlement");
            };
            assert!(error.cause().same_occurrence(&original));
            assert_eq!(port.cancelled.load(Ordering::SeqCst), 1);
        }
    }
}

#[test]
fn preaccepted_cancel_does_not_run_success_validator() {
    use novarocks_execution_types::{CancelReason, TaskConclusionPort, TaskConclusionProposal};
    let id = UniqueId::new(84102, 1);
    let owner = deferred_task_owner(id);
    let (dormant, port, _) = deferred_task_with_receiver(id, &owner, None);
    let invoked = Arc::new(AtomicUsize::new(0));
    let seen = invoked.clone();
    let dormant = dormant.with_success_validator(move || {
        seen.fetch_add(1, Ordering::SeqCst);
        Err(novarocks_functions::KernelFailure::ResourceExhausted.into())
    });
    owner.submit(TaskConclusionProposal::Canceled(
        CancelReason::UpstreamNoLongerNeeded,
    ));
    owner.advance_all();
    let running = dormant.start();
    wait_for_task_probe(|| owner.pending_settlements() > 0);
    owner.advance_all();
    assert!(matches!(
        running.stopped_fact().unwrap().outcome(),
        LocalTaskOutcome::Cancelled { .. }
    ));
    assert_eq!(invoked.load(Ordering::SeqCst), 0);
    assert_eq!(port.cancelled.load(Ordering::SeqCst), 1);
}

fn contains_original(
    failure: &super::super::ExecutionFailure,
    original: &super::super::ExecutionFailure,
) -> bool {
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(failure);
    while let Some(error) = source {
        if let Some(execution) = error.downcast_ref::<super::super::ExecutionFailure>()
            && execution.same_occurrence(original)
        {
            return true;
        }
        source = error.source();
    }
    false
}

// The actual result callback fails on the driver thread. The same owned
// source is handed off before physical exit; retirement must wait for it.
#[test]
fn deferred_settlement_retires_as_failed_after_a_pre_exit_proposal() {
    use novarocks_execution_types::TaskConclusionPort;
    let id = UniqueId::new(84031, 1);
    let owner = deferred_task_owner(id);
    let original: super::super::ExecutionFailure =
        novarocks_functions::KernelFailure::ResourceExhausted.into();
    let mut session = BlockingResultSession::new();
    Arc::get_mut(&mut session).unwrap().write_failure = Some(original.clone());
    let (dormant, port, key) = deferred_task_with_receiver(id, &owner, Some(session.clone()));
    let validator_calls = Arc::new(AtomicUsize::new(0));
    let observed_calls = validator_calls.clone();
    let dormant = dormant.with_success_validator(move || {
        observed_calls.fetch_add(1, Ordering::SeqCst);
        Err(novarocks_functions::KernelFailure::InstanceFailed.into())
    });
    let running = dormant.start();
    wait_for_task_probe(|| session.entered.load(Ordering::Acquire));
    session.release();
    wait_for_task_probe(|| {
        running.inner.pipeline.stopped_fact().is_some() && owner.pending_settlements() > 0
    });
    assert!(owner.accepted().is_none());
    assert!(
        running.stopped_fact().is_none(),
        "physical exit does not bypass settlement"
    );
    assert!(port.snapshot(key).is_some());
    assert_eq!(port.cancelled.load(Ordering::SeqCst), 0);
    assert_eq!(port.removed.load(Ordering::SeqCst), 0);
    owner.advance_all();
    let fact = running.stopped_fact().unwrap();
    let LocalTaskOutcome::Failed(failure) = fact.outcome() else {
        panic!("the handed-off driver failure wins")
    };
    assert!(contains_original(failure.cause(), &original));
    assert_eq!(
        validator_calls.load(Ordering::SeqCst),
        1,
        "an unsettled original proposal is not an accepted stop; validation cannot replace its cause"
    );
    assert!(port.snapshot(key).is_none());
    assert_eq!(port.cancelled.load(Ordering::SeqCst), 1);
    assert_eq!(port.removed.load(Ordering::SeqCst), 0);
}
#[test]
fn deferred_settlement_observes_the_refined_placeholder() {
    use novarocks_execution_types::{AbortCause, TaskConclusionPort, TaskConclusionProposal};
    let id = UniqueId::new(84032, 1);
    let owner = deferred_task_owner(id);
    let original: super::super::ExecutionFailure =
        novarocks_functions::KernelFailure::ResourceExhausted.into();
    let mut session = BlockingResultSession::new();
    Arc::get_mut(&mut session).unwrap().write_failure = Some(original.clone());
    let (dormant, port, _) = deferred_task_with_receiver(id, &owner, Some(session.clone()));
    let running = dormant.start();
    wait_for_task_probe(|| session.entered.load(Ordering::Acquire));
    owner.submit(TaskConclusionProposal::Aborted(AbortCause::PeerTaskFailed));
    owner.advance_all();
    assert_eq!(owner.accepted().unwrap().neutral().generation().get(), 1);
    session.release();
    wait_for_task_probe(|| {
        running.inner.pipeline.stopped_fact().is_some() && owner.pending_settlements() > 0
    });
    assert!(running.stopped_fact().is_none());
    let settled = Arc::new(Mutex::new(None));
    let seen = settled.clone();
    owner
        .admit_barrier()
        .register(Box::new(move |snapshot| *seen.lock().unwrap() = snapshot));
    owner.advance_all();
    let snapshot = settled.lock().unwrap().take().unwrap();
    assert_eq!(snapshot.neutral().generation().get(), 2);
    assert!(contains_original(
        snapshot.originating_failure().unwrap(),
        &original
    ));
    let fact = running.stopped_fact().unwrap();
    let LocalTaskOutcome::Failed(failure) = fact.outcome() else {
        panic!("refined failure decides retirement")
    };
    assert!(contains_original(failure.cause(), &original));
    assert_eq!(port.cancelled.load(Ordering::SeqCst), 1);
    assert_eq!(port.removed.load(Ordering::SeqCst), 0);
}
#[test]
fn deferred_settlement_without_proposal_retires_as_success() {
    use novarocks_execution_types::TaskConclusionPort;
    let id = UniqueId::new(84033, 1);
    let owner = deferred_task_owner(id);
    let (dormant, port, key) = deferred_task_with_receiver(id, &owner, None);
    let running = dormant.start();
    wait_for_task_probe(|| {
        running.inner.pipeline.stopped_fact().is_some() && owner.pending_settlements() > 0
    });
    assert!(running.stopped_fact().is_none());
    assert!(port.snapshot(key).is_some());
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    owner.admit_barrier().register(Box::new(move |snapshot| {
        assert!(snapshot.is_none());
        seen.fetch_add(1, Ordering::SeqCst);
    }));
    owner.advance_all();
    assert!(matches!(
        running.stopped_fact().unwrap().outcome(),
        LocalTaskOutcome::Succeeded
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(owner.accepted().is_none());
    assert!(port.snapshot(key).is_none());
    assert_eq!(port.removed.load(Ordering::SeqCst), 1);
    assert_eq!(port.cancelled.load(Ordering::SeqCst), 0);
}
#[test]
fn joining_existing_handles_never_registers_another_settlement() {
    let id = UniqueId::new(84036, 1);
    let owner = deferred_task_owner(id);
    let (dormant, _, _) = deferred_task_with_receiver(id, &owner, None);
    let running = dormant.start();
    wait_for_task_probe(|| owner.pending_settlements() == 1);
    assert!(
        !running.inner.lifecycle.settle_after_stop(Ok(())),
        "a repeated progress observation waits for the original admitted continuation"
    );
    assert_eq!(owner.pending_settlements(), 1);
    owner.advance_all();
    assert!(running.stopped_fact().is_some());
    assert_eq!(owner.pending_settlements(), 0);
    let original = running.join();
    let repeated = running.clone().join();
    assert!(matches!(original.outcome(), LocalTaskOutcome::Succeeded));
    assert!(matches!(repeated.outcome(), LocalTaskOutcome::Succeeded));
    assert_eq!(owner.pending_settlements(), 0);
}

#[test]
fn supplied_roles_keep_the_original_finisher_through_settlement_and_late_publisher_binding() {
    use novarocks_execution_types::{
        AdmittedFinisher, AdmittedWorkParts, CompletionWorkCapability, SettledContinuation,
        SettlementCapability, SettlementPermit,
    };
    type Child = SettledContinuation<super::super::ExecutionFailure>;
    struct Registration(Arc<Mutex<Option<Child>>>);
    impl SettlementCapability<super::super::ExecutionFailure> for Registration {
        fn register(self: Box<Self>, callback: Child) {
            let mut slot = self.0.lock().unwrap();
            assert!(slot.is_none());
            *slot = Some(callback);
        }
        fn revoke_unused(self: Box<Self>) {}
    }
    struct Work {
        role: &'static str,
        events: Arc<Mutex<Vec<(&'static str, &'static str)>>>,
    }
    impl CompletionWorkCapability for Work {
        fn started(&mut self) {
            self.events.lock().unwrap().push((self.role, "started"));
        }
        fn completed(self: Box<Self>) {
            self.events.lock().unwrap().push((self.role, "completed"));
        }
        fn unused_exited(self: Box<Self>) {
            self.events.lock().unwrap().push((self.role, "unused"));
        }
        fn unresolved(self: Box<Self>) {
            self.events.lock().unwrap().push((self.role, "unresolved"));
        }
    }
    let events = Arc::new(Mutex::new(Vec::new()));
    let work = |role| {
        Box::new(Work {
            role,
            events: events.clone(),
        }) as Box<dyn CompletionWorkCapability>
    };
    let child = Arc::new(Mutex::new(None));
    let permit =
        SettlementPermit::from_admitted_local_reservation(Box::new(Registration(child.clone())));
    let roles = AdmittedWorkParts::from_admitted_parts(
        AdmittedFinisher::from_admitted_parts(permit, work("finisher")),
        work("wall_time"),
        work("publisher"),
    );
    let context = LocalTaskPrepareContext::default().with_completion_work(roles);
    let running = prepare_compiled_task(empty_submission(UniqueId::new(84037, 1)), context)
        .unwrap()
        .start();
    wait_for_task_probe(|| child.lock().unwrap().is_some());
    assert!(running.stopped_fact().is_none());
    {
        let events = events.lock().unwrap();
        assert!(events.contains(&("finisher", "started")));
        assert!(!events.contains(&("finisher", "completed")));
        assert!(!events.iter().any(|(role, _)| *role == "publisher"));
    }
    let callback = child.lock().unwrap().take().unwrap();
    callback(None);
    let first = running.join();
    let repeated = running.clone().join();
    assert!(matches!(first.outcome(), LocalTaskOutcome::Succeeded));
    assert!(matches!(repeated.outcome(), LocalTaskOutcome::Succeeded));
    assert!(child.lock().unwrap().is_none());
    wait_for_task_probe(|| events.lock().unwrap().contains(&("finisher", "completed")));
    let published = Arc::new(AtomicUsize::new(0));
    let seen = published.clone();
    running.bind_test_publisher(move |_| {
        seen.fetch_add(1, Ordering::SeqCst);
    });
    assert_eq!(published.load(Ordering::SeqCst), 1);
    let events = events.lock().unwrap();
    for role in ["finisher", "wall_time", "publisher"] {
        assert_eq!(
            events
                .iter()
                .filter(|event| **event == (role, "started"))
                .count(),
            1
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| **event == (role, "completed"))
                .count(),
            1
        );
    }
}
#[test]
fn cancellation_accepted_after_settlement_still_retires_as_cancelled() {
    use novarocks_execution_types::{CancelReason, TaskConclusionPort, TaskConclusionProposal};
    let id = UniqueId::new(84034, 1);
    let owner = deferred_task_owner(id);
    let session = BlockingResultSession::new();
    session.release();
    let gate = Arc::new(ResultAbortGate::default());
    let (dormant, port, key) = deferred_task_with_receiver(id, &owner, Some(session.clone()));
    let dormant = dormant.with_success_validator(|| Ok(()));
    let running = dormant.start();
    wait_for_task_probe(|| {
        running.inner.pipeline.stopped_fact().is_some() && owner.pending_settlements() > 0
    });
    // Install the blocking abort only after preparation and physical exit.
    // This guard drops before running, releases the gate and joins the owner
    // even when an assertion fails inside the controlled interleaving.
    let mut interrupt = ResultAbortInterrupt {
        gate: gate.clone(),
        thread: None,
    };
    *session.abort_gate.lock().unwrap() = Some(gate.clone());
    let lifecycle = running.inner.lifecycle.clone();
    interrupt.thread = Some(std::thread::spawn(move || {
        lifecycle.interrupt("controlled cancellation retirement")
    }));
    wait_for_task_probe(|| gate.entered.load(Ordering::Acquire));
    assert!(running.inner.lifecycle.state.lock().unwrap().advancing);
    owner.advance_all();
    assert!(
        running
            .inner
            .lifecycle
            .state
            .lock()
            .unwrap()
            .pipeline_result
            .is_some(),
        "the barrier ran while resources remain loaned"
    );
    assert!(running.stopped_fact().is_none());
    owner.submit(TaskConclusionProposal::Canceled(
        CancelReason::UpstreamNoLongerNeeded,
    ));
    owner.advance_all();
    interrupt.join();
    let fact = running.stopped_fact().unwrap();
    assert!(matches!(fact.outcome(), LocalTaskOutcome::Cancelled { .. }));
    assert_eq!(
        port.cancelled.load(Ordering::SeqCst),
        1,
        "retirement reads the later accepted cancellation"
    );
    assert_eq!(port.removed.load(Ordering::SeqCst), 0);
    assert!(port.snapshot(key).is_none());
}
// A real result callback panic must await settlement before fragment retirement.
#[test]
fn deferred_driver_write_panic_is_failed_only_after_fragment_settlement() {
    use novarocks_execution_types::TaskConclusionPort;
    let id = UniqueId::new(84035, 1);
    let owner = deferred_task_owner(id);
    let mut session = BlockingResultSession::new();
    Arc::get_mut(&mut session).unwrap().write_panic = true;
    let (dormant, port, key) = deferred_task_with_receiver(id, &owner, Some(session.clone()));
    let running = dormant.start();
    wait_for_task_probe(|| session.entered.load(Ordering::Acquire));
    session.release();
    wait_for_task_probe(|| {
        running.inner.pipeline.stopped_fact().is_some() && owner.pending_settlements() > 0
    });
    assert!(owner.accepted().is_none());
    assert!(running.stopped_fact().is_none());
    assert!(port.snapshot(key).is_some());
    assert_eq!(port.cancelled.load(Ordering::SeqCst), 0);
    assert_eq!(port.removed.load(Ordering::SeqCst), 0);
    assert!(owner.advance_one());
    let accepted = owner.accepted().unwrap();
    let original = accepted.originating_failure().unwrap().clone();
    assert!(
        original
            .detail()
            .contains("panic in driver execution: deferred fragment result write panic")
    );
    assert!(
        running.stopped_fact().is_none(),
        "acceptance alone does not run the later settlement barrier"
    );
    owner.advance_all();
    let fact = running
        .stopped_fact()
        .expect("settled fragment retires after actual driver exit");
    let LocalTaskOutcome::Failed(error) = fact.outcome() else {
        panic!("a real driver panic cannot retire as success")
    };
    assert!(error.cause().same_occurrence(&original));
    assert!(Arc::ptr_eq(&accepted, &owner.accepted().unwrap()));
    assert_eq!(owner.accepted().unwrap().neutral().generation().get(), 1);
    assert!(port.snapshot(key).is_none());
    assert_eq!(port.cancelled.load(Ordering::SeqCst), 1);
    assert_eq!(port.removed.load(Ordering::SeqCst), 0);
    assert!(
        session.aborted.load(Ordering::Acquire),
        "the result owner was actually aborted"
    );
}
fn start_blocked_result_fragment(
    task_key: UniqueId,
    session: &Arc<BlockingResultSession>,
) -> (
    RunningTaskExecution,
    Arc<crate::runtime::task_control::test_support::Owner>,
) {
    let root = BoundedRootSession::blocked(session.clone());
    let owner = crate::runtime::task_control::test_support::owner_for(root.spec.task);
    let control = Arc::new(owner.view(novarocks_execution_types::TaskFailurePhase::Execution));
    let context = root
        .context_with_control(control)
        .with_completion_work(owner.issue_fixture_completion_work());
    let running =
        prepare_compiled_task(submission(task_key, one_row_chunk(), count_sink()), context)
            .expect("result fragment prepares")
            .start();
    (running, owner)
}

/// Reuse the original registration and real receiver port while keeping
/// the pipeline itself minimal: these tests isolate its cleanup owner.
fn empty_task_with_receiver(
    id: UniqueId,
) -> (
    super::PreparedTaskExecution,
    Arc<dyn crate::runtime::task::io::ExchangeReceiverPort>,
    crate::runtime::task::io::ExchangeReceiverKey,
) {
    let context = LocalTaskPrepareContext::default();
    let port = Arc::clone(&context.exchange_receiver_port);
    let mut dormant = prepare_compiled_task(empty_submission(id), context).unwrap();
    let tracker = crate::runtime::layout_probe::LayoutProbe::new("receiver retirement fixture");
    let factory = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        tracker,
        Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default()),
    ).unwrap();
    let declaration =
        crate::exec::chunk::typed_fixture::layout(Arc::new(Schema::empty()), &[], &[]);
    let schema = factory.create_compiled_chunk_schema(&declaration).unwrap();
    let key = crate::runtime::task::io::ExchangeReceiverKey {
        task: crate::runtime::exchange::test_task(),
        node_id: 71,
    };
    dormant
        .resources
        .acquire_compiled_exchange(
            vec![crate::runtime::task::io::ExchangeReceiverRegistration {
                key,
                expected_senders: 1,
                wire_chunk_schema: schema.clone(),
                expected_chunk_schema: schema,
                column_binding: crate::runtime::exchange::ExchangeColumnBinding::Positional,
                creation_factory: factory,
            }],
            None,
        )
        .unwrap();
    (dormant, port, key)
}

#[test]
fn direct_execution_keeps_original_receiver_terminal_cleanup_without_transfer() {
    for (ordinal, failed) in [false, true].into_iter().enumerate() {
        let (dormant, port, key) = empty_task_with_receiver(UniqueId::new(84_100, ordinal as i64));
        assert!(port.snapshot(key).is_some());
        let running = if failed {
            dormant.start_failed(novarocks_functions::KernelFailure::Internal(
                novarocks_functions::KernelDiagnostic::new("original execution failure"),
            ))
        } else {
            dormant.start()
        };
        let fact = running.join();
        assert_eq!(
            matches!(fact.outcome(), LocalTaskOutcome::Failed(_)),
            failed
        );
        assert!(port.snapshot(key).is_none());
    }
}

#[test]
fn plan_tree_receiver_prepare_rollback_preserves_primary_and_cleanup_diagnostics() {
    use crate::exec::fragment::program::FragmentNodeId;
    use crate::runtime::task::instance::ExchangeInputAssignment;
    use crate::runtime::task::resources::ResourceKind;

    let session = BoundedRootSession::new();
    let task = session.spec.task;
    // The fixture builds a single-column physical Gather
    // and compiles its ExchangeSource through the production local compiler.
    let program = super::compiled_prepare::tests::gather_receiver_program();
    assert_eq!(program.exchange_inputs().len(), 1);
    let (&compiled_node, input) = program.exchange_inputs().iter().next().unwrap();
    assert!(matches!(
        program.graph().nodes()[compiled_node.index()].kind(),
        novarocks_local_program::ProgramNodeKind::ExchangeSource { .. }
    ));
    let node = FragmentNodeId::new(i32::try_from(input.receiver_node).unwrap());
    let instance = TaskInstanceSpec::new(
        FragmentContractVersion::CURRENT,
        task.query_execution_id().query_id(),
        TaskKey::new(task.task_key()),
        ExchangeInputAssignments::new(BTreeMap::from([(
            node,
            ExchangeInputAssignment::new(NonZeroUsize::MIN),
        )])),
        TaskSinkAssignment::None,
        TaskRuntimeOptions::new(QueryOptions::default()),
        NonZeroUsize::MIN,
    );
    let submission = CompiledTaskSubmission::try_new(
        program,
        super::super::scan::CompiledScanSources::new(),
        instance,
    )
    .unwrap();
    let runtime = crate::runtime::execution_runtime::test_execution_runtime();
    let port = ReceiverConstructionPort::new(runtime.clone());
    let context = session
        .context()
        .with_execution_runtime(runtime)
        .with_exchange_receiver_port(port.clone())
        .with_registration_owned_exchange_receivers()
        .with_prepare_failure(super::PrepareFailurePoint::AfterExchange)
        .with_cleanup_failure(ResourceKind::Exchange);

    let error = match prepare_compiled_task(submission, context) {
        Err(error) => error,
        Ok(_) => panic!("the original AfterExchange failure must refuse preparation"),
    };
    assert_eq!(error.stage(), super::LocalTaskLaunchStage::Register);
    assert_eq!(
        error.kind(),
        super::LocalTaskLaunchErrorKind::ResourceUnavailable
    );
    assert_eq!(
        error.detail(),
        super::PrepareFailurePoint::AfterExchange.detail()
    );
    let primary =
        novarocks_functions::KernelFailure::Internal(novarocks_functions::KernelDiagnostic::new(
            super::PrepareFailurePoint::AfterExchange.detail(),
        ));
    assert_eq!(
        error.cause().cause(),
        &crate::runtime::task::ExecutionFailureCause::Kernel(primary.clone()),
    );
    assert_eq!(
        std::error::Error::source(&error)
            .unwrap()
            .source()
            .unwrap()
            .downcast_ref::<novarocks_functions::KernelFailure>(),
        Some(&primary),
    );
    assert_eq!(
        error
            .cleanup_diagnostics()
            .iter()
            .map(|cause| cause.detail())
            .collect::<Vec<_>>(),
        &["injected exchange registration cleanup failure"]
    );
    let loans = port.registrations.lock().unwrap();
    assert_eq!(
        loans.len(),
        1,
        "the actual receiver was installed before failure"
    );
    let loan = &loans[0];
    assert_eq!(
        loan.key,
        ExchangeReceiverKey {
            task,
            node_id: node.get()
        }
    );
    assert!(port.snapshot(loan.key).is_none());
    assert_eq!(
        loan.creation_factory.observe_input_work(1).unwrap_err(),
        crate::exec::pipeline::operator::ConstructionFailure::Caller(Box::new(
            novarocks_functions::KernelFailure::Cancelled.into(),
        )),
    );
    let factory = Arc::downgrade(&loan.creation_factory);
    assert!(factory.upgrade().is_some());
    drop(loans);
    port.registrations.lock().unwrap().clear();
    assert!(factory.upgrade().is_none());
}

#[test]
fn transferred_receiver_survives_raw_terminal_until_explicit_retirement() {
    for (ordinal, failed) in [false, true].into_iter().enumerate() {
        let (mut dormant, port, key) =
            empty_task_with_receiver(UniqueId::new(84_101, ordinal as i64));
        let mut retirement = dormant
            .take_exchange_retirement()
            .expect("unique original receiver owner");
        assert!(dormant.take_exchange_retirement().is_none());
        let running = if failed {
            dormant.start_failed(novarocks_functions::KernelFailure::Internal(
                novarocks_functions::KernelDiagnostic::new("original execution failure"),
            ))
        } else {
            dormant.start()
        };
        let fact = running.join();
        assert_eq!(
            matches!(fact.outcome(), LocalTaskOutcome::Failed(_)),
            failed
        );
        assert!(port.snapshot(key).is_some());
        retirement.record_terminal(&fact);
        assert!(
            port.snapshot(key).is_some(),
            "recording a fact cannot close physical ingress"
        );
        retirement.retire();
        assert!(port.snapshot(key).is_none());
    }
}

#[test]
fn transferred_dormant_receiver_rolls_back_once_without_a_terminal_fact() {
    let (mut dormant, port, key) = empty_task_with_receiver(UniqueId::new(84_102, 1));
    let retirement = dormant.take_exchange_retirement().unwrap();
    drop(dormant);
    assert!(
        port.snapshot(key).is_some(),
        "dormant rollback no longer owns transferred ingress"
    );
    drop(retirement);
    assert!(port.snapshot(key).is_none());
}

#[test]
fn stopped_preparation_drain_preserves_refused_owner_and_original_failure() {
    use novarocks_failure_types::FailureProjection;
    let dormant = prepare_compiled_task(
        empty_submission(UniqueId::new(891, 892)),
        LocalTaskPrepareContext::default(),
    )
    .unwrap();
    let control = dormant.prepared.failure_control();
    let mut slot = Some(dormant);
    let original_address = slot.as_ref().unwrap() as *const super::PreparedTaskExecution;
    let refused = match super::PreparedTaskExecution::try_drain_stopped(&mut slot) {
        Err(error) => error,
        Ok(_) => panic!("healthy prepared work cannot enter stopped drain"),
    };
    assert_eq!(
        refused.failure_fact(),
        super::super::ExecutionFailure::from_domain(super::PreparedDrainRefusal::BeforeConclusion)
            .failure_fact()
    );
    assert_eq!(slot.as_ref().unwrap() as *const _, original_address);
    assert_eq!(slot.as_ref().unwrap().submitted_driver_count(), 0);
    let original: super::super::ExecutionFailure =
        novarocks_functions::KernelFailure::DeadlineExceeded.into();
    control.set_error(original.clone());
    let running = super::PreparedTaskExecution::try_drain_stopped(&mut slot).unwrap();
    assert!(slot.is_none());
    let fact = running.join();
    let LocalTaskOutcome::Failed(failure) = fact.outcome() else {
        panic!("the original stop remains the execution conclusion")
    };
    assert!(failure.cause().same_occurrence(&original));
    let missing = match super::PreparedTaskExecution::try_drain_stopped(&mut slot) {
        Err(error) => error,
        Ok(_) => panic!("the original owner transfers only once"),
    };
    assert_eq!(
        missing.failure_fact(),
        super::super::ExecutionFailure::from_domain(super::PreparedDrainRefusal::MissingOwner)
            .failure_fact()
    );
}

#[test]
fn execution_owner_prepares_starts_and_freezes_an_empty_fragment() {
    let handle = prepare_compiled_task(
        empty_submission(UniqueId::new(91, 92)),
        LocalTaskPrepareContext::default(),
    )
    .expect("fragment prepares");
    assert!(matches!(
        handle.start().join().outcome(),
        LocalTaskOutcome::Succeeded
    ));
}

#[test]
fn dropping_running_handle_cancels_a_blocked_result_write_without_waiting_for_the_client() {
    let session = BlockingResultSession::new();
    let (running, owner) = start_blocked_result_fragment(UniqueId::new(93, 94), &session);

    let entered_deadline = Instant::now() + Duration::from_secs(1);
    while !session.entered.load(Ordering::Acquire) && Instant::now() < entered_deadline {
        std::thread::yield_now();
    }
    assert!(
        session.entered.load(Ordering::Acquire),
        "test sink must hold the driver inside an unfinished result write"
    );

    let (stopped_tx, stopped_rx) = mpsc::sync_channel(1);
    running.bind_test_publisher(move |fact| {
        stopped_tx
            .send(fact.clone())
            .expect("stopped fact receiver remains available");
    });
    // The Task owner accepts cancellation. The blocked call still needs
    // the original handle to interrupt it before the driver can exit.
    novarocks_execution_types::TaskConclusionPort::submit(
        owner.as_ref(),
        novarocks_execution_types::TaskConclusionProposal::Canceled(
            novarocks_execution_types::CancelReason::UpstreamNoLongerNeeded,
        ),
    );
    assert!(!session.aborted.load(Ordering::Acquire));
    let (drop_tx, drop_rx) = mpsc::sync_channel(1);
    let drop_join = std::thread::spawn(move || {
        drop(running);
        drop_tx
            .send(())
            .expect("drop completion receiver remains available");
    });

    let drop_returned = drop_rx.recv_timeout(Duration::from_millis(50)).is_ok();
    drop_join.join().expect("drop thread must not panic");
    assert!(
        drop_returned,
        "dropping a running handle must not join its driver"
    );

    let stopped = stopped_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("result-session cancellation must unblock the driver");
    assert!(matches!(
        stopped.outcome(),
        LocalTaskOutcome::Cancelled { .. }
    ));
    assert!(
        session.aborted.load(Ordering::Acquire),
        "cancellation must abort the result session before actual driver stop"
    );
}

#[test]
fn explicit_cancellation_unblocks_a_root_result_write_without_client_release() {
    let session = BlockingResultSession::new();
    let (running, owner) = start_blocked_result_fragment(UniqueId::new(97, 98), &session);

    let entered_deadline = Instant::now() + Duration::from_secs(1);
    while !session.entered.load(Ordering::Acquire) && Instant::now() < entered_deadline {
        std::thread::yield_now();
    }
    assert!(
        session.entered.load(Ordering::Acquire),
        "test sink must hold the driver inside an unfinished result write"
    );

    let (stopped_tx, stopped_rx) = mpsc::sync_channel(1);
    running.bind_test_publisher(move |fact| {
        stopped_tx
            .send(fact.clone())
            .expect("stopped fact receiver remains available");
    });
    // The Task owner accepts cancellation. The blocked call still needs
    // the original handle to interrupt it before the driver can exit.
    novarocks_execution_types::TaskConclusionPort::submit(
        owner.as_ref(),
        novarocks_execution_types::TaskConclusionProposal::Canceled(
            novarocks_execution_types::CancelReason::UpstreamNoLongerNeeded,
        ),
    );
    assert!(!session.aborted.load(Ordering::Acquire));
    running.cancel(TaskCancelDetail::new("test cancellation"));

    let stopped = stopped_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("explicit cancellation must unblock the root driver");
    assert!(matches!(
        stopped.outcome(),
        LocalTaskOutcome::Cancelled { .. }
    ));
    assert!(
        session.aborted.load(Ordering::Acquire),
        "explicit cancellation must abort the result session"
    );
}

#[test]
fn stopped_observer_panic_before_terminal_freeze_is_isolated() {
    let session = BlockingResultSession::new();
    let context = BoundedRootSession::blocked(session.clone()).context();
    let running = prepare_compiled_task(
        submission(UniqueId::new(95, 96), one_row_chunk(), count_sink()),
        context,
    )
    .expect("result fragment prepares")
    .start();

    let entered_deadline = Instant::now() + Duration::from_secs(1);
    while !session.entered.load(Ordering::Acquire) && Instant::now() < entered_deadline {
        std::thread::yield_now();
    }
    assert!(
        session.entered.load(Ordering::Acquire),
        "test sink must hold the driver before terminal freeze"
    );

    let first_owner = prepare_compiled_task(
        empty_submission(UniqueId::new(98_601, 1)),
        LocalTaskPrepareContext::default(),
    )
    .unwrap()
    .start();
    let last_owner = prepare_compiled_task(
        empty_submission(UniqueId::new(98_601, 2)),
        LocalTaskPrepareContext::default(),
    )
    .unwrap()
    .start();
    let first = Arc::new(AtomicUsize::new(0));
    let first_callback = Arc::clone(&first);
    first_owner.bind_test_publisher(move |_| {
        first_callback.fetch_add(1, Ordering::SeqCst);
    });
    running.bind_test_publisher(|_| {
        panic!("injected fragment terminal observer panic");
    });
    let last = Arc::new(AtomicUsize::new(0));
    let last_callback = Arc::clone(&last);
    let (last_tx, last_rx) = mpsc::sync_channel(1);
    last_owner.bind_test_publisher(move |_| {
        last_callback.fetch_add(1, Ordering::SeqCst);
        last_tx
            .send(())
            .expect("last observer receiver remains available");
    });

    session.release();
    let terminal = running.join();
    last_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("observer delivery completes after terminal freeze");
    assert!(matches!(terminal.outcome(), LocalTaskOutcome::Succeeded));
    assert_eq!(running.stopped_fact(), Some(terminal));
    first_owner.join();
    last_owner.join();
    assert_eq!(first.load(Ordering::SeqCst), 1);
    assert_eq!(last.load(Ordering::SeqCst), 1);
}

struct OpaqueCompletionPanic(Arc<AtomicUsize>);
impl Drop for OpaqueCompletionPanic {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
        panic!("opaque payload must remain in original custody");
    }
}
struct UnknownResultHolder {
    drops: Arc<AtomicUsize>,
    payload_drops: Arc<AtomicUsize>,
    _charge: std::mem::ManuallyDrop<crate::runtime::layout_probe::LayoutReceipt>,
}
impl Drop for UnknownResultHolder {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
        std::panic::panic_any(OpaqueCompletionPanic(self.payload_drops.clone()));
    }
}
struct ResourceHolderGate {
    drops: AtomicUsize,
    entered: AtomicBool,
    released: Mutex<bool>,
    cv: Condvar,
}
/// Healthy sibling holder. Every Task stores the injected receiver port,
/// and an empty result submission leaves no extra receiver alias.
struct GatedReceiverPort {
    inner: Arc<dyn ExchangeReceiverPort>,
    gate: Arc<ResourceHolderGate>,
    charge: Option<crate::runtime::layout_probe::LayoutReceipt>,
}
impl ExchangeReceiverPort for GatedReceiverPort {
    fn bind_unit_receiver(
        &self,
        key: ExchangeReceiverKey,
        streams: Vec<novarocks_execution_types::ExchangeStreamIdentity>,
        control: Arc<crate::runtime::runtime_state::RuntimeErrorState>,
        grantable_unit_bytes: u64,
        observation: Option<novarocks_memory::lane::LaneShards>,
    ) -> Result<(), crate::runtime::exchange::ExchangeFailure> {
        self.inner
            .bind_unit_receiver(key, streams, control, grantable_unit_bytes, observation)
    }
    fn register_unit_demand(
        &self,
        key: ExchangeReceiverKey,
        entry: crate::runtime::task::io::exchange_unit::ExchangeDemandEntry,
    ) -> Result<
        crate::runtime::task::io::exchange_unit::ExchangeStreamObservation,
        novarocks_failure_types::FailureFact,
    > {
        self.inner.register_unit_demand(key, entry)
    }
    fn receive_unit(
        &self,
        key: ExchangeReceiverKey,
        frame: crate::runtime::task::io::exchange_unit::ExchangeUnitReceiverFrame,
    ) -> Result<
        crate::runtime::task::io::exchange_unit::ExchangeUnitReceipt,
        novarocks_failure_types::FailureFact,
    > {
        self.inner.receive_unit(key, frame)
    }
    fn unit_sender_states(
        &self,
        sender: novarocks_cluster_types::WorkerProcessId,
        after: Option<novarocks_execution_types::ExchangeStreamIdentity>,
        limit: usize,
    ) -> Result<
        Vec<crate::runtime::task::io::exchange_unit::ExchangeStreamObservation>,
        novarocks_failure_types::FailureFact,
    > {
        self.inner.unit_sender_states(sender, after, limit)
    }
    fn set_unit_state_listener(
        &self,
        listener: Arc<dyn crate::runtime::task::io::exchange_unit::ExchangeUnitStateListener>,
    ) -> Result<(), novarocks_failure_types::FailureFact> {
        self.inner.set_unit_state_listener(listener)
    }
    fn register(
        &self,
        registration: ExchangeReceiverRegistration,
    ) -> Result<(), crate::runtime::exchange::ExchangeFailure> {
        self.inner.register(registration)
    }
    fn register_with_close_observer(
        &self,
        registration: ExchangeReceiverRegistration,
    ) -> Result<
        crate::runtime::exchange::ExchangeReceiverCloseObserver,
        crate::runtime::exchange::ExchangeFailure,
    > {
        self.inner.register_with_close_observer(registration)
    }
    fn close_observer(
        &self,
        key: ExchangeReceiverKey,
    ) -> Result<
        crate::runtime::exchange::ExchangeReceiverCloseObserver,
        crate::runtime::exchange::ExchangeFailure,
    > {
        self.inner.close_observer(key)
    }
    fn cancel(&self, key: ExchangeReceiverKey) {
        self.inner.cancel(key);
    }
    fn cancel_failed(&self, key: ExchangeReceiverKey) {
        self.inner.cancel_failed(key);
    }
    fn remove(&self, key: ExchangeReceiverKey) {
        self.inner.remove(key);
    }
    fn cancel_task(&self, task_key: novarocks_execution_types::TaskIdentity) {
        self.inner.cancel_task(task_key);
    }
    fn receiver_pin(
        &self,
        key: ExchangeReceiverKey,
        expected_senders: usize,
    ) -> Result<
        crate::runtime::exchange::ExchangeReceiverPin,
        crate::runtime::exchange::ExchangeFailure,
    > {
        self.inner.receiver_pin(key, expected_senders)
    }
    fn stream_close_facts(
        &self,
        key: ExchangeReceiverKey,
        expected: &[novarocks_execution_types::ExchangeStreamIdentity],
    ) -> Result<
        Vec<novarocks_execution_types::ExchangeStreamClose>,
        crate::runtime::exchange::ExchangeFailure,
    > {
        self.inner.stream_close_facts(key, expected)
    }

    fn snapshot(
        &self,
        key: ExchangeReceiverKey,
    ) -> Option<crate::runtime::exchange::ExchangeReceiverSnapshot> {
        self.inner.snapshot(key)
    }
}
impl Drop for GatedReceiverPort {
    fn drop(&mut self) {
        self.gate.drops.fetch_add(1, Ordering::SeqCst);
        self.gate.entered.store(true, Ordering::Release);
        self.gate.cv.notify_all();
        let mut released = self.gate.released.lock().unwrap();
        while !*released && !std::thread::panicking() {
            released = self.gate.cv.wait(released).unwrap();
        }
        drop(released);
        drop(self.charge.take());
    }
}

fn original_query_resources(
    execution: novarocks_execution_types::QueryExecutionId,
) -> Arc<crate::runtime::node_execution_resources::NodeExecutionResources> {
    let binding = crate::runtime::query_memory::test_query_memory_binding(
        execution,
        crate::runtime::execution_runtime::test_memory_manager(),
    );
    Arc::new(
        crate::runtime::node_execution_resources::NodeExecutionResources::try_new(
            execution, binding,
        )
        .unwrap(),
    )
}

#[test]
fn query_task_guard_exits_with_resources_before_publication_even_with_running_handle_aliases() {
    let root = BoundedRootSession::new();
    let query = original_query_resources(root.spec.task.query_execution_id());
    let weak = Arc::downgrade(&query);
    let running = prepare_compiled_task(
        root.submission(),
        root.context().with_query_task_guard(query.task_guard()),
    )
    .unwrap()
    .start();
    let alias = running.clone();
    wait_for_task_probe(|| root.finishing.load(Ordering::Acquire));
    assert_eq!(
        query.active_tasks(),
        1,
        "a physically held result resource keeps its original Task guard"
    );
    assert!(running.stopped_fact().is_none());
    let observed = Arc::new(AtomicBool::new(false));
    let seen = observed.clone();
    let original = Arc::downgrade(&query);
    running.bind_test_publisher(move |_| {
        assert_eq!(original.upgrade().unwrap().active_tasks(), 0, "the resources release their original guard before terminal publication and finisher CompletionExited");
        seen.store(true, Ordering::Release);
    });
    root.actual_exit();
    assert!(matches!(
        running.join().outcome(),
        LocalTaskOutcome::Succeeded
    ));
    wait_for_task_probe(|| observed.load(Ordering::Acquire));
    assert_eq!(query.active_tasks(), 0);
    assert!(alias.stopped_fact().is_some());
    // The extra Running handle retains neither an active Task guard nor
    // this NodeExecutionResources owner after actual resource retirement.
    drop(query);
    assert!(weak.upgrade().is_none());
    assert!(matches!(
        alias.join().outcome(),
        LocalTaskOutcome::Succeeded
    ));
}

#[test]
fn unknown_result_holder_does_not_block_healthy_receiver_port_holder_or_revoke_body_fact() {
    use crate::runtime::{
        local_completion::LocalCompletionPoller, runtime_state::RuntimeErrorState,
    };

    let id = UniqueId::new(98_602, 1);
    let query = original_query_resources(
        novarocks_execution_types::QueryExecutionId::new(
            QueryId::new(id.high() - 2, id.low() - 2),
            novarocks_execution_types::AttemptId::new(1).unwrap(),
        )
        .unwrap(),
    );
    let gate = Arc::new(ResourceHolderGate {
        drops: AtomicUsize::new(0),
        entered: AtomicBool::new(false),
        released: Mutex::new(false),
        cv: Condvar::new(),
    });
    let healthy_tracker = crate::runtime::layout_probe::LayoutProbe::new("healthy fragment holder");
    let unknown_tracker =
        crate::runtime::layout_probe::LayoutProbe::new("unresolved fragment holder");
    let result_drops = Arc::new(AtomicUsize::new(0));
    let payload_drops = Arc::new(AtomicUsize::new(0));
    let (completion_work, poller) =
        LocalCompletionPoller::admit(RuntimeErrorState::default().exit_health_reporter());
    let context = LocalTaskPrepareContext::default()
        .with_completion_work(completion_work)
        .with_exchange_receiver_port(Arc::new(GatedReceiverPort {
            inner: crate::runtime::task::io::exchange::in_process_test_exchange_receiver_port(),
            gate: Arc::clone(&gate),
            charge: Some(
                crate::runtime::layout_probe::LayoutReceipt::try_new(256, healthy_tracker.clone())
                    .unwrap(),
            ),
        }))
        .with_query_task_guard(query.task_guard());
    let mut dormant = prepare_compiled_task(empty_submission(id), context).unwrap();
    let mut root = BoundedRootSession::collecting();
    Arc::get_mut(&mut root).unwrap()._holder = Some(UnknownResultHolder {
        drops: result_drops.clone(),
        payload_drops: payload_drops.clone(),
        _charge: std::mem::ManuallyDrop::new(
            crate::runtime::layout_probe::LayoutReceipt::try_new(512, unknown_tracker.clone())
                .unwrap(),
        ),
    });
    let task = root.spec.task;
    let sink = novarocks_local_program::StaticSinkProgram::RootResult(root.spec.contract.clone());
    dormant
        .resources
        .acquire_root_result_for_static(Some(&sink), Some(root), Some(task))
        .unwrap();
    let control = dormant.prepared.failure_control();
    let original =
        super::super::ExecutionFailure::from(novarocks_functions::KernelFailure::DeadlineExceeded);
    let running = dormant.start_failed(original.clone());
    // Drive the original local completion after start returns, so its
    // inline or asynchronous driver exit does not order the test's gate.
    let deadline = Instant::now() + Duration::from_secs(2);
    let completion_gate = Arc::clone(&gate);
    let settle = std::thread::spawn(move || {
        while !completion_gate.entered.load(Ordering::Acquire) && Instant::now() < deadline {
            poller.run();
            std::thread::yield_now();
        }
    });
    while !gate.entered.load(Ordering::Acquire) && Instant::now() < deadline {
        std::thread::yield_now();
    }
    // Record observations, then release every real gate before assertions.
    let entered = gate.entered.load(Ordering::Acquire);
    let stopped_body = running.inner.pipeline.stopped_fact();
    let terminal_while_held = running.stopped_fact();
    let charged_while_held = healthy_tracker.current();
    let tasks_while_held = query.active_tasks();
    *gate.released.lock().unwrap() = true;
    gate.cv.notify_all();
    settle.join().unwrap();
    running
        .inner
        .pipeline
        .join()
        .expect_err("original deadline is unchanged");
    let deadline = Instant::now() + Duration::from_secs(2);
    while running.inner.lifecycle.state.lock().unwrap().advancing && Instant::now() < deadline {
        std::thread::yield_now();
    }
    let advancing = running.inner.lifecycle.state.lock().unwrap().advancing;
    assert!(
        entered,
        "the healthy sibling reached its actual Box destructor"
    );
    assert!(
        stopped_body.is_some(),
        "all original driver work exited first"
    );
    assert!(terminal_while_held.is_none());
    assert_eq!(
        charged_while_held, 256,
        "a returned rollback is not holder exit"
    );
    assert!(
        !advancing,
        "the actual finisher callback must return after gate release"
    );
    assert_eq!(
        tasks_while_held, 1,
        "the healthy holder has not physically exited yet"
    );
    assert_eq!(
        query.active_tasks(),
        1,
        "the unknown sibling retains the original Task guard after the healthy receiver port reaches its destructor"
    );
    assert_eq!(healthy_tracker.current(), 0);
    assert_eq!(unknown_tracker.current(), 512);
    assert_eq!(gate.drops.load(Ordering::SeqCst), 1);
    assert_eq!(result_drops.load(Ordering::SeqCst), 1);
    assert_eq!(payload_drops.load(Ordering::SeqCst), 0);
    assert!(
        running.stopped_fact().is_none(),
        "unknown holder cannot publish FragmentTerminal"
    );
    let observed = control.error().unwrap();
    assert!(observed.same_occurrence(&original));
    assert_eq!(
        control.local_exit_fault().unwrap().fact().reason(),
        super::super::ExecutionReason::FragmentResourceHolderDropPanicked.reason()
    );
    running.inner.lifecycle.advance();
    assert_eq!(
        query.active_tasks(),
        1,
        "re-observation cannot manufacture unknown holder exit"
    );
    assert_eq!(gate.drops.load(Ordering::SeqCst), 1);
    assert_eq!(result_drops.load(Ordering::SeqCst), 1);
}

struct PublisherCaptureDrop {
    drops: Arc<AtomicUsize>,
    payload_drops: Arc<AtomicUsize>,
}
impl Drop for PublisherCaptureDrop {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
        std::panic::panic_any(OpaqueCompletionPanic(self.payload_drops.clone()));
    }
}

#[test]
fn terminal_publisher_keeps_both_opaque_payloads_without_revoking_physical_facts() {
    let dormant = prepare_compiled_task(
        empty_submission(UniqueId::new(98_604, 1)),
        LocalTaskPrepareContext::default(),
    )
    .unwrap();
    let control = dormant.prepared.failure_control();
    let weak_control = Arc::downgrade(&control);
    let running = dormant.start();
    let frozen = running.join();
    let body = running.inner.pipeline.stopped_fact().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let payload_drops = Arc::new(AtomicUsize::new(0));
    let capture = PublisherCaptureDrop {
        drops: drops.clone(),
        payload_drops: payload_drops.clone(),
    };
    let called = calls.clone();
    let primary_drops = payload_drops.clone();
    let mut publisher: Option<super::LocalTaskTerminalPublisher> = Some(Box::new(move |_| {
        let _capture_is_still_owned = &capture;
        called.fetch_add(1, Ordering::SeqCst);
        std::panic::panic_any(OpaqueCompletionPanic(primary_drops.clone()));
    }));
    running.bind_terminal_publisher(&mut publisher).unwrap();
    assert!(publisher.is_none());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert_eq!(payload_drops.load(Ordering::SeqCst), 0);
    assert_eq!(running.stopped_fact(), Some(frozen.clone()));
    assert_eq!(running.inner.pipeline.stopped_fact(), Some(body));
    assert!(
        control.error().is_none(),
        "metadata faults cannot become TaskRequired failures"
    );
    assert_eq!(
        control.local_exit_fault().unwrap().fact().reason(),
        super::super::ExecutionReason::TerminalPublisherCallPanicked.reason()
    );
    let terminal = running.stopped_fact().unwrap();
    running
        .inner
        .lifecycle
        .publisher
        .invoke(&terminal, &control);
    drop(running);
    drop(control);
    let deadline = Instant::now() + Duration::from_secs(2);
    while weak_control.upgrade().is_some() && Instant::now() < deadline {
        std::thread::yield_now();
    }
    assert!(
        weak_control.upgrade().is_none(),
        "pure metadata quarantine must not retain the Task control owner"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert_eq!(payload_drops.load(Ordering::SeqCst), 0);
}

#[test]
fn duplicate_terminal_publisher_preserves_its_original_slot_and_fact() {
    use novarocks_failure_types::{FailureClass, FailureProjection};
    let running = prepare_compiled_task(
        empty_submission(UniqueId::new(98_603, 1)),
        LocalTaskPrepareContext::default(),
    )
    .unwrap()
    .start();
    let fact = running.join();
    let called = Arc::new(AtomicUsize::new(0));
    let target = called.clone();
    running.bind_test_publisher(move |_| {
        target.fetch_add(1, Ordering::SeqCst);
    });
    let mut rejected: Option<super::LocalTaskTerminalPublisher> =
        Some(Box::new(|_| panic!("a refused role must never run")));
    let error = running.bind_terminal_publisher(&mut rejected).unwrap_err();
    assert!(rejected.is_some());
    assert_eq!(error.failure_fact().class(), FailureClass::Invariant);
    assert_eq!(
        error.failure_fact().reason(),
        super::super::ExecutionReason::CompletionRoleBindingConflict.reason()
    );
    assert_eq!(called.load(Ordering::SeqCst), 1);
    assert_eq!(running.stopped_fact(), Some(fact));
}

#[test]
fn stopped_observer_panic_after_terminal_freeze_is_isolated() {
    let running = prepare_compiled_task(
        empty_submission(UniqueId::new(97, 98)),
        LocalTaskPrepareContext::default(),
    )
    .expect("fragment prepares")
    .start();
    let terminal = running.join();

    let first_owner = prepare_compiled_task(
        empty_submission(UniqueId::new(98_601, 1)),
        LocalTaskPrepareContext::default(),
    )
    .unwrap()
    .start();
    let last_owner = prepare_compiled_task(
        empty_submission(UniqueId::new(98_601, 2)),
        LocalTaskPrepareContext::default(),
    )
    .unwrap()
    .start();
    let first = Arc::new(AtomicUsize::new(0));
    let first_callback = Arc::clone(&first);
    let expected = first_owner.join();
    first_owner.bind_test_publisher(move |fact| {
        assert_eq!(fact, &expected);
        first_callback.fetch_add(1, Ordering::SeqCst);
    });
    running.bind_test_publisher(|_| {
        panic!("injected immediate fragment terminal observer panic");
    });
    let last = Arc::new(AtomicUsize::new(0));
    let last_callback = Arc::clone(&last);
    let expected = last_owner.join();
    last_owner.bind_test_publisher(move |fact| {
        assert_eq!(fact, &expected);
        last_callback.fetch_add(1, Ordering::SeqCst);
    });

    first_owner.join();
    last_owner.join();
    assert_eq!(first.load(Ordering::SeqCst), 1);
    assert_eq!(last.load(Ordering::SeqCst), 1);
    assert_eq!(running.stopped_fact(), Some(terminal));
}

#[test]
fn refused_ready_storage_drains_transferred_stopped_preparation_once() {
    let mut dormant = prepare_compiled_task(
        empty_submission(UniqueId::new(893, 894)),
        LocalTaskPrepareContext::default(),
    )
    .unwrap();
    dormant.prepared.refuse_ready_reservation();
    let control = dormant.prepared.failure_control();
    let original: super::super::ExecutionFailure =
        novarocks_functions::KernelFailure::DeadlineExceeded.into();
    control.set_error(original.clone());
    let mut slot = Some(dormant);
    let running = PreparedTaskExecution::try_drain_stopped(&mut slot).unwrap();
    assert!(slot.is_none());
    assert_eq!(running.submitted_driver_count(), 0);
    let fact = running.join();
    let LocalTaskOutcome::Failed(failure) = fact.outcome() else {
        panic!("the original stop remains the execution conclusion")
    };
    assert!(failure.cause().same_occurrence(&original));
    assert!(PreparedTaskExecution::try_drain_stopped(&mut slot).is_err());
}

fn prepared_execution_job(id: i64) -> PreparedTaskExecution {
    prepare_compiled_task(
        empty_submission(UniqueId::new(84200, id)),
        LocalTaskPrepareContext {
            execution_job: true,
            ..LocalTaskPrepareContext::default()
        },
    )
    .unwrap()
}

#[test]
fn empty_group_sends_stop_before_start_returns_and_validation_precedes_it() {
    let mut prepared = prepared_execution_job(1);
    prepared.prepared.use_empty_group();
    let original: super::super::ExecutionFailure =
        novarocks_functions::KernelFailure::DeadlineExceeded.into();
    let cause = original.clone();
    let prepared = prepared.with_success_validator(move || Err(cause));
    let control = prepared.prepared.failure_control();
    let (send, mut receive) = tokio::sync::oneshot::channel();
    let mut job = prepared.into_execution_job(send);
    job.start(None);
    let result = receive.try_recv().expect("empty group stops inline");
    assert!(result.as_ref().unwrap_err().same_occurrence(&original));
    assert!(control.error().unwrap().same_occurrence(&original));
    let fact = job.retire(result);
    let LocalTaskOutcome::Failed(failure) = fact.outcome() else {
        panic!("validation failure disappeared at retirement")
    };
    assert!(failure.cause().same_occurrence(&original));
}

#[test]
fn stopped_dormant_group_drains_without_submitting_or_validating_success() {
    for (id, explicit) in [(2, false), (3, true)] {
        let prepared = prepared_execution_job(id).with_success_validator(|| {
            panic!("a discarded dormant group cannot produce a successful result")
        });
        assert!(prepared.prepared.driver_count() > 0);
        let original: super::super::ExecutionFailure =
            novarocks_functions::KernelFailure::DeadlineExceeded.into();
        prepared
            .prepared
            .failure_control()
            .set_error(original.clone());
        let (send, receive) = tokio::sync::oneshot::channel();
        let mut job = prepared.into_execution_job(send);
        if explicit {
            job.finish_without_start();
        } else {
            job.start(None);
        }
        assert!(job.running.is_none());
        let result = receive.blocking_recv().expect("dormant runners drained");
        assert!(result.as_ref().unwrap_err().same_occurrence(&original));
        assert!(matches!(
            job.retire(result).outcome(),
            LocalTaskOutcome::Failed(_)
        ));
    }
}

#[test]
fn refused_and_closed_executor_drain_original_group_once() {
    for closed in [false, true] {
        let runtime = crate::runtime::execution_runtime::test_execution_runtime();
        let mut prepared = prepare_compiled_task(
            empty_submission(UniqueId::new(84200, 4 + i64::from(closed))),
            LocalTaskPrepareContext {
                execution_job: true,
                ..LocalTaskPrepareContext::default().with_execution_runtime(runtime.clone())
            },
        )
        .unwrap();
        assert!(prepared.prepared.driver_count() > 0);
        if closed {
            runtime.shutdown_driver_execution().unwrap();
        } else {
            prepared.prepared.refuse_ready_reservation();
        }
        let (send, receive) = tokio::sync::oneshot::channel();
        let mut job = prepared.into_execution_job(send);
        job.start(None);
        assert_eq!(job.running.as_ref().unwrap().submitted_driver_count(), 0);
        let result = receive.blocking_recv().expect("refused runner retirement");
        assert!(result.is_err());
        assert!(matches!(
            job.retire(result).outcome(),
            LocalTaskOutcome::Failed(_)
        ));
    }
}

#[test]
fn failed_start_keeps_the_original_error_through_driver_retirement() {
    let prepared = prepared_execution_job(6);
    let original: super::super::ExecutionFailure =
        novarocks_functions::KernelFailure::DeadlineExceeded.into();
    let (send, receive) = tokio::sync::oneshot::channel();
    let mut job = prepared.into_execution_job(send);
    job.start(Some(original.clone()));
    assert!(job.running.as_ref().unwrap().submitted_driver_count() > 0);
    let result = receive
        .blocking_recv()
        .expect("all submitted runners exited");
    assert!(result.as_ref().unwrap_err().same_occurrence(&original));
    let fact = job.retire(result);
    let LocalTaskOutcome::Failed(failure) = fact.outcome() else {
        panic!("the original start failure was lost")
    };
    assert!(failure.cause().same_occurrence(&original));
}

#[test]
fn execution_job_reads_accepted_cancellation_after_group_stop() {
    use novarocks_execution_types::{
        CancelReason, TaskConclusionPort, TaskConclusionProposal, TaskFailurePhase,
    };
    let owner = crate::runtime::task_control::test_support::Owner::new_measured();
    let control = Arc::new(owner.view(TaskFailurePhase::Execution));
    let prepared = prepare_compiled_task(
        empty_submission(UniqueId::new(84200, 7)),
        LocalTaskPrepareContext {
            execution_job: true,
            ..LocalTaskPrepareContext::default()
                .with_result_identity(control.identity())
                .with_task_control(control)
        },
    )
    .unwrap();
    let (send, receive) = tokio::sync::oneshot::channel();
    let mut job = prepared.into_execution_job(send);
    job.start(None);
    let result = receive.blocking_recv().unwrap();
    assert!(result.is_ok());
    owner.submit(TaskConclusionProposal::Canceled(
        CancelReason::UpstreamNoLongerNeeded,
    ));
    assert!(matches!(
        job.retire(result).outcome(),
        LocalTaskOutcome::Cancelled { .. }
    ));
}
