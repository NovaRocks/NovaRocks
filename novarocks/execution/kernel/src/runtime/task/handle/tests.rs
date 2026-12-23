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
use std::sync::{Arc, Condvar, Mutex};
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
    CompiledTaskSubmission, LocalTaskOutcome, LocalTaskPrepareContext, TaskCancelDetail,
    TestExecution, prepare_compiled_task,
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
            blocking.write();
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
    assert!(!running.is_stopped());
    assert!(root.input.lock().unwrap().is_some());
    root.actual_exit();
    let fact = running.join();
    assert!(matches!(fact.outcome(), LocalTaskOutcome::Succeeded));
    assert!(
        root.aborts.lock().unwrap().is_empty(),
        "successful Task retirement must not close the context-held root"
    );
}

#[test]
fn bounded_root_cancellation_retains_host_input_until_actual_exit() {
    let root = BoundedRootSession::new();
    let task = crate::runtime::task_control::test_support::owner_for(root.spec.task);
    let control = Arc::new(task.view(novarocks_execution_types::TaskFailurePhase::Execution));
    let mut running = prepare_compiled_task(root.submission(), root.context_with_control(control))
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
    assert!(!running.is_stopped());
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

pub(super) struct BlockingResultSession {
    entered: AtomicBool,
    aborted: Mutex<bool>,
    changed: Condvar,
}
impl BlockingResultSession {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            entered: AtomicBool::new(false),
            aborted: Mutex::new(false),
            changed: Condvar::new(),
        })
    }
    fn write(&self) {
        self.entered.store(true, Ordering::Release);
        drop(
            self.changed
                .wait_while(self.aborted.lock().unwrap(), |aborted| !*aborted)
                .unwrap(),
        );
    }
    fn abort(&self) {
        *self.aborted.lock().unwrap() = true;
        self.changed.notify_all();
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
fn strict_input_failure_precedes_group_stop_and_receiver_retirement() {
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
        let mut running = dormant.start();

        let stopped = running.group_stopped();
        assert!(
            owner.accepted().is_none(),
            "handoff does not imply an accepted conclusion"
        );
        assert!(port.snapshot(key).is_some());
        assert_eq!(port.removed.load(Ordering::SeqCst), 0);
        owner.advance_all();

        let terminal = running.retire(stopped);
        if consumed {
            assert!(matches!(terminal.outcome(), LocalTaskOutcome::Succeeded));
            assert_eq!(port.removed.load(Ordering::SeqCst), 1);
        } else {
            let LocalTaskOutcome::Failed(error) = terminal.outcome() else {
                panic!("strict input failure must survive group stop");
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

    let terminal = running.join();
    assert!(matches!(
        terminal.outcome(),
        LocalTaskOutcome::Cancelled { .. }
    ));
    assert_eq!(invoked.load(Ordering::SeqCst), 0);
    assert_eq!(port.cancelled.load(Ordering::SeqCst), 1);
}
fn start_blocked_result_fragment(
    task_key: UniqueId,
    session: &Arc<BlockingResultSession>,
) -> (
    TestExecution,
    Arc<crate::runtime::task_control::test_support::Owner>,
) {
    let root = BoundedRootSession::blocked(session.clone());
    let owner = crate::runtime::task_control::test_support::owner_for(root.spec.task);
    let control = Arc::new(owner.view(novarocks_execution_types::TaskFailurePhase::Execution));
    let context = root.context_with_control(control);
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
fn explicit_cancellation_unblocks_a_root_result_write_without_client_release() {
    let session = BlockingResultSession::new();
    let (mut running, owner) = start_blocked_result_fragment(UniqueId::new(97, 98), &session);

    let entered_deadline = Instant::now() + Duration::from_secs(1);
    while !session.entered.load(Ordering::Acquire) && Instant::now() < entered_deadline {
        std::thread::yield_now();
    }
    assert!(
        session.entered.load(Ordering::Acquire),
        "test sink must hold the driver inside an unfinished result write"
    );

    // The Task owner accepts cancellation. The blocked call still needs
    // the original handle to interrupt it before the driver can exit.
    novarocks_execution_types::TaskConclusionPort::submit(
        owner.as_ref(),
        novarocks_execution_types::TaskConclusionProposal::Canceled(
            novarocks_execution_types::CancelReason::UpstreamNoLongerNeeded,
        ),
    );
    assert!(!*session.aborted.lock().unwrap());
    running.cancel(TaskCancelDetail::new("test cancellation"));

    let stopped = running.join();
    assert!(matches!(
        stopped.outcome(),
        LocalTaskOutcome::Cancelled { .. }
    ));
    assert!(
        *session.aborted.lock().unwrap(),
        "explicit cancellation must abort the result session"
    );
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
fn task_guard_returns_only_when_the_execution_job_retires() {
    let root = BoundedRootSession::new();
    let query = original_query_resources(root.spec.task.query_execution_id());
    let weak = Arc::downgrade(&query);
    let running = prepare_compiled_task(
        root.submission(),
        root.context().with_query_task_guard(query.task_guard()),
    )
    .unwrap()
    .start();
    wait_for_task_probe(|| root.finishing.load(Ordering::Acquire));
    assert_eq!(
        query.active_tasks(),
        1,
        "a physically held result resource keeps its original Task guard"
    );
    assert!(!running.is_stopped());
    root.actual_exit();
    assert!(matches!(
        running.join().outcome(),
        LocalTaskOutcome::Succeeded
    ));
    assert_eq!(query.active_tasks(), 0);
    drop(query);
    assert!(weak.upgrade().is_none());
}
fn prepared_execution_job(id: i64) -> PreparedTaskExecution {
    prepare_compiled_task(
        empty_submission(UniqueId::new(84200, id)),
        LocalTaskPrepareContext {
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
