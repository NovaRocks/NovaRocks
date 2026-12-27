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
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow::array::Int32Array;
use arrow::datatypes::{DataType, Field, Schema};

use crate::exec::chunk::Chunk;
use crate::exec::fragment::program::FragmentContractVersion;
use crate::runtime::exchange::{
    EndpointClose, ExchangeEndpointFactory, ExchangeReceiveEndpoint, endpoint::fixture,
};
use crate::runtime::query_options::QueryOptions;
use crate::runtime::runtime_state::RuntimeErrorState;
use crate::runtime::task::instance::{
    ExchangeInputAssignments, TaskInstanceSpec, TaskKey, TaskRuntimeOptions, TaskSinkAssignment,
};
use crate::runtime::task::resources::TaskExchangeEndpoints;
use novarocks_cluster_types::UniqueId;
use novarocks_execution_types::QueryId;
use novarocks_local_program::SlotId;

use super::{
    CompiledTaskSubmission, JobTaskExecution, LocalTaskOutcome, LocalTaskPrepareContext,
    StartOutcome, local_completion::TestExecution, prepare_compiled_task,
};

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
/// A host Root writer that keeps every batch and can withhold End.
pub(super) struct RootHost {
    task: novarocks_execution_types::TaskIdentity,
    contract: Arc<novarocks_result_types::RootOutputContract>,
    pub(super) chunks: Mutex<Vec<Chunk>>,
    writable: Arc<crate::runtime::observable::Observable>,
    withhold_end: AtomicBool,
    finishing: AtomicBool,
    /// Writers that ended without publishing End.
    stopped: AtomicUsize,
}
impl RootHost {
    pub(super) fn new() -> Arc<Self> {
        use novarocks_execution_types::{AttemptId, QueryExecutionId, StageId, TaskId};
        Self::for_task(novarocks_execution_types::TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(390, 391), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        ))
    }
    pub(super) fn for_task(task: novarocks_execution_types::TaskIdentity) -> Arc<Self> {
        Arc::new(Self {
            task,
            contract: Arc::new(novarocks_result_types::RootOutputContract::new(
                novarocks_result_types::RootProfileId::V1,
                novarocks_result_types::FrozenRootOutput::CountOnly,
            )),
            chunks: Mutex::default(),
            writable: Arc::new(crate::runtime::observable::Observable::new()),
            withhold_end: AtomicBool::new(false),
            finishing: AtomicBool::new(false),
            stopped: AtomicUsize::new(0),
        })
    }
    fn withholding_end() -> Arc<Self> {
        let root = Self::new();
        root.withhold_end.store(true, Ordering::Release);
        root
    }
    fn release_end(&self) {
        self.withhold_end.store(false, Ordering::Release);
        self.writable.notify_observers();
    }
    pub(super) fn stopped(&self) -> usize {
        self.stopped.load(Ordering::Acquire)
    }
    pub(super) fn writer(self: &Arc<Self>) -> Box<dyn crate::runtime::task::io::RootResultWriter> {
        Box::new(RootHostWriter {
            host: Arc::clone(self),
            ended: false,
        })
    }
    pub(super) fn context(self: &Arc<Self>) -> LocalTaskPrepareContext {
        let owner = crate::runtime::task_control::test_support::owner_for(self.task);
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
            .with_result_identity(self.task)
            .with_root_result_writer(self.writer())
    }
    fn submission(&self) -> CompiledTaskSubmission {
        static_submission(
            UniqueId::new(399, 400),
            one_row_chunk(),
            novarocks_local_program::StaticSinkProgram::RootResult(Arc::clone(&self.contract)),
        )
    }
}

struct RootHostWriter {
    host: Arc<RootHost>,
    ended: bool,
}
impl crate::runtime::task::io::RootResultWriter for RootHostWriter {
    fn start(&mut self) {}
    fn gate(
        &mut self,
    ) -> crate::runtime::task::ExecutionResult<crate::runtime::task::io::RootInputGate> {
        Ok(crate::runtime::task::io::RootInputGate::Open)
    }
    fn accept(&mut self, input: Chunk) -> crate::runtime::task::ExecutionResult<()> {
        self.host.chunks.lock().unwrap().push(input);
        Ok(())
    }
    fn advance(
        &mut self,
    ) -> crate::runtime::task::ExecutionResult<crate::runtime::task::io::RootWriterStep> {
        use crate::runtime::task::io::RootWriterStep;
        let seen = self.host.writable.generation();
        if !self.host.finishing.load(Ordering::Acquire) {
            return Ok(RootWriterStep::InputDone);
        }
        if self.host.withhold_end.load(Ordering::Acquire) {
            return Ok(RootWriterStep::Full(seen));
        }
        self.ended = true;
        Ok(RootWriterStep::Complete)
    }
    fn finish(&mut self) {
        self.host.finishing.store(true, Ordering::Release);
    }
    fn stop(&mut self) {
        if !std::mem::replace(&mut self.ended, true) {
            self.host.stopped.fetch_add(1, Ordering::AcqRel);
        }
    }
    fn writable(&self) -> Arc<crate::runtime::observable::Observable> {
        Arc::clone(&self.host.writable)
    }
}
impl Drop for RootHostWriter {
    fn drop(&mut self) {
        crate::runtime::task::io::RootResultWriter::stop(self);
    }
}

#[test]
fn only_a_bounded_root_takes_a_writer_and_it_requires_one() {
    let root = RootHost::new();
    let mut missing = root.context();
    missing.root_result_writer = None;
    assert!(prepare_compiled_task(root.submission(), missing).is_err());
    assert_eq!(root.stopped(), 1, "the unused writer is dropped");

    let other = RootHost::new();
    assert!(
        prepare_compiled_task(
            empty_submission(UniqueId::new(399, 400)),
            LocalTaskPrepareContext::default().with_root_result_writer(other.writer()),
        )
        .is_err()
    );
    assert_eq!(other.stopped(), 1);
}

#[test]
fn a_root_that_never_ran_stops_its_writer_once() {
    let root = RootHost::new();
    assert!(
        prepare_compiled_task(
            root.submission(),
            root.context()
                .with_prepare_failure(super::PrepareFailurePoint::AfterExchange)
        )
        .is_err()
    );
    assert_eq!(root.stopped(), 1);
    let root = RootHost::new();
    let dormant = prepare_compiled_task(root.submission(), root.context()).unwrap();
    assert_eq!(root.stopped(), 0);
    drop(dormant);
    assert_eq!(root.stopped(), 1);
}

#[test]
fn a_successful_root_ends_only_after_its_end_is_published() {
    let root = RootHost::withholding_end();
    let running = prepare_compiled_task(root.submission(), root.context())
        .unwrap()
        .start();
    wait_for_task_probe(|| root.finishing.load(Ordering::Acquire));
    assert!(!running.is_stopped());
    assert_eq!(root.chunks.lock().unwrap().len(), 1);
    root.release_end();
    let fact = running.join();
    assert!(matches!(fact.outcome(), LocalTaskOutcome::Succeeded));
    assert_eq!(root.stopped(), 0, "a completed Root keeps its output");
}

#[test]
fn cancellation_ends_a_root_that_waits_for_its_host() {
    let root = RootHost::withholding_end();
    let task = crate::runtime::task_control::test_support::owner_for(root.task);
    let control = Arc::new(task.view(novarocks_execution_types::TaskFailurePhase::Execution));
    let running = prepare_compiled_task(root.submission(), root.context_with_control(control))
        .unwrap()
        .start();
    wait_for_task_probe(|| root.finishing.load(Ordering::Acquire));
    assert!(!running.is_stopped());
    crate::runtime::task_control::TaskConclusionPort::submit(
        task.as_ref(),
        crate::runtime::task_control::TaskConclusionProposal::Canceled(
            novarocks_execution_types::CancelReason::UpstreamNoLongerNeeded,
        ),
    );
    assert!(matches!(
        running.join().outcome(),
        LocalTaskOutcome::Cancelled { .. }
    ));
    assert_eq!(root.stopped(), 1);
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
/// One input of `task` held by a dormant Task whose own program has none.
/// These tests isolate the close of the input from its pipeline.
fn hold_receiver(
    dormant: &mut super::PreparedTaskExecution,
    task: novarocks_execution_types::TaskIdentity,
    control: Arc<RuntimeErrorState>,
) -> (
    Arc<ExchangeReceiveEndpoint>,
    novarocks_execution_types::ExchangeStreamIdentity,
) {
    use crate::exec::pipeline::operator::input_construction::try_receiver_input_construction_factory;
    let (factory, stop) = try_receiver_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        crate::runtime::layout_probe::LayoutProbe::new("receiver close fixture"),
        control.clone(),
    )
    .unwrap();
    let (mut input, streams) = fixture::input(task, 73, 1);
    input.creation_factory = factory;
    input.control = control;
    let endpoint = ExchangeEndpointFactory::default().create(input).unwrap();
    dormant
        .resources
        .hold_exchange(TaskExchangeEndpoints::new(vec![endpoint.clone()], stop));
    (endpoint, streams[0])
}

fn deferred_task_with_receiver(
    id: UniqueId,
    owner: &Arc<crate::runtime::task_control::test_support::DeferredOwner>,
) -> (
    super::PreparedTaskExecution,
    Arc<ExchangeReceiveEndpoint>,
    novarocks_execution_types::ExchangeStreamIdentity,
) {
    use crate::runtime::task_control::TaskConclusionPort;
    use novarocks_execution_types::TaskFailurePhase;
    let control = Arc::new(owner.view(TaskFailurePhase::Execution));
    let context = LocalTaskPrepareContext::default()
        .with_task_control(control.clone())
        .with_result_identity(owner.identity());
    let mut dormant = prepare_compiled_task(empty_submission(id), context).unwrap();
    let (endpoint, stream) = hold_receiver(
        &mut dormant,
        owner.identity(),
        Arc::new(RuntimeErrorState::for_task(control)),
    );
    (dormant, endpoint, stream)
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
    use crate::runtime::task_control::TaskConclusionPort;
    for consumed in [false, true] {
        let id = UniqueId::new(84100 + i64::from(consumed), 1);
        let owner = deferred_task_owner(id);
        let (dormant, endpoint, stream) = deferred_task_with_receiver(id, &owner);
        endpoint
            .register(
                crate::runtime::task::io::exchange_unit::ExchangeDemandEntry::test_end(
                    stream, 1, 0,
                ),
            )
            .unwrap();
        if consumed {
            let pin = endpoint.consumer().unwrap();
            assert!(matches!(
                pin.consume_unit_for_fixture().unwrap(),
                Some(crate::runtime::exchange::ExchangePopResult::Finished(_))
            ));
            pin.complete_input_consumption().unwrap();
        }
        let original: super::super::ExecutionFailure =
            novarocks_functions::KernelFailure::InvalidProgram(
                novarocks_functions::KernelDiagnostic::new("required input remains unread"),
            )
            .into();
        let failure = original.clone();
        let receiver = endpoint.clone();
        let dormant = dormant.with_success_validator(move || {
            let closes = receiver.stream_closes();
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
        assert!(endpoint.consumer().is_ok(), "the job has not closed it yet");
        owner.advance_all();

        let terminal = running.retire(stopped);
        if consumed {
            assert!(matches!(terminal.outcome(), LocalTaskOutcome::Succeeded));
        } else {
            let LocalTaskOutcome::Failed(error) = terminal.outcome() else {
                panic!("strict input failure must survive group stop");
            };
            assert!(error.cause().same_occurrence(&original));
        }
        assert!(endpoint.consumer().is_err());
        assert_eq!(endpoint.is_normally_closed(), consumed);
    }
}

#[test]
fn preaccepted_cancel_does_not_run_success_validator() {
    use crate::runtime::task_control::{TaskConclusionPort, TaskConclusionProposal};
    use novarocks_execution_types::CancelReason;
    let id = UniqueId::new(84102, 1);
    let owner = deferred_task_owner(id);
    let (dormant, endpoint, _) = deferred_task_with_receiver(id, &owner);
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
    assert!(endpoint.is_normally_closed());
}
fn empty_task_with_receiver(
    id: UniqueId,
) -> (super::PreparedTaskExecution, Arc<ExchangeReceiveEndpoint>) {
    let context = LocalTaskPrepareContext::default();
    let mut dormant = prepare_compiled_task(empty_submission(id), context).unwrap();
    let (endpoint, _) = hold_receiver(
        &mut dormant,
        crate::runtime::exchange::test_task(),
        Arc::default(),
    );
    (dormant, endpoint)
}

fn start(dormant: super::PreparedTaskExecution, failed: bool) -> TestExecution {
    if failed {
        dormant.start_failed(novarocks_functions::KernelFailure::Internal(
            novarocks_functions::KernelDiagnostic::new("original execution failure"),
        ))
    } else {
        dormant.start()
    }
}

#[test]
fn an_execution_that_keeps_its_inputs_closes_them_by_its_own_outcome() {
    for (ordinal, failed) in [false, true].into_iter().enumerate() {
        let (dormant, endpoint) = empty_task_with_receiver(UniqueId::new(84_100, ordinal as i64));
        assert!(endpoint.consumer().is_ok());
        let fact = start(dormant, failed).join();
        assert_eq!(
            matches!(fact.outcome(), LocalTaskOutcome::Failed(_)),
            failed
        );
        assert!(endpoint.consumer().is_err());
        assert_eq!(endpoint.is_normally_closed(), !failed);
    }
}

#[test]
fn taken_inputs_stay_open_past_the_outcome_until_the_job_closes_them() {
    for (ordinal, failed) in [false, true].into_iter().enumerate() {
        let (mut dormant, endpoint) =
            empty_task_with_receiver(UniqueId::new(84_101, ordinal as i64));
        let inputs = dormant
            .take_exchange_endpoints()
            .expect("the Task holds its inputs once");
        assert!(dormant.take_exchange_endpoints().is_none());
        let fact = start(dormant, failed).join();
        assert_eq!(
            matches!(fact.outcome(), LocalTaskOutcome::Failed(_)),
            failed
        );
        assert!(endpoint.consumer().is_ok());
        inputs.close(EndpointClose::Normal);
        assert!(endpoint.is_normally_closed());
    }
}

#[test]
fn taken_inputs_dropped_without_a_close_stop_as_a_failure() {
    let (mut dormant, endpoint) = empty_task_with_receiver(UniqueId::new(84_102, 1));
    let inputs = dormant.take_exchange_endpoints().unwrap();
    drop(dormant);
    assert!(endpoint.consumer().is_ok());
    drop(inputs);
    assert!(endpoint.consumer().is_err());
    assert!(!endpoint.is_normally_closed());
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
    let root = RootHost::withholding_end();
    let query = original_query_resources(root.task.query_execution_id());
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
        "a Root still waiting for its host keeps the Task guard"
    );
    assert!(!running.is_stopped());
    root.release_end();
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

fn drain_unstarted(job: &mut JobTaskExecution) {
    futures::executor::block_on(std::future::poll_fn(|cx| job.poll_unstarted(cx)));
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
    assert_eq!(job.start(None), StartOutcome::Submitted);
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
fn a_stopped_group_drains_without_validating_success() {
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
            // A Task stopped before its start submits nothing.
            assert_eq!(job.start(None), StartOutcome::Unstarted);
        }
        drain_unstarted(&mut job);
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
        assert_eq!(job.start(None), StartOutcome::Unstarted);
        drain_unstarted(&mut job);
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
    assert_eq!(job.start(Some(original.clone())), StartOutcome::Submitted);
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
    use crate::runtime::task_control::{TaskConclusionPort, TaskConclusionProposal};
    use novarocks_execution_types::{CancelReason, TaskFailurePhase};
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
    assert_eq!(job.start(None), StartOutcome::Submitted);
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
