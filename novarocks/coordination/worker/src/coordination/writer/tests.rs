// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use super::*;
use crate::coordination::execution_job::tests::failure;
use crate::{
    FilterSenders, FinalNodeExecutionEvidence, ManualClock, MonotonicInstant,
    NodeExecutionHostInstance, NodeExecutionMaterializationControl, NodeRejection,
    SharedFactsRequest, TaskCreationProjection, TaskExecutionPorts, TaskPreparationLimits,
    WorkerIngressResponsibility,
    coordination::{
        directory::Directory, execution_job::tests::Host, preparation::Pool, reply::ReplyWait,
    },
};
use novarocks_cluster_types::testkit::{coordinator_process_id, worker_process_id};
use novarocks_execution_types::failure::{FailureEvidence, FailureFact, FailureProjection};
use novarocks_execution_types::{
    AbortCause, AbortNodeExecution, AttemptId, CancelReason, CancelTask, CodecOwnedContent,
    ConfidentialContent, ContentFingerprint, CreateTask, CredentialDomainId, CredentialEpoch,
    DataStreamPartitionType, ExchangeDestination, ExchangeEdge, ExchangeEdgeId, ExchangeTopology,
    FragmentNodeId, FrozenBytes, NodeExecutionCreationHeader, NodeExecutionRef, OperationIdentity,
    PlanNodeId, QueryExecutionId, QueryId, ReleaseNodeExecution, RuntimeEndpoint, SplitOffer,
    SplitSequence, StageId, TaskCreationInput, TaskDescriptor, TaskId, TaskState,
    TerminationDetail, UpdateTask, operation::SplitAssignmentIntent, testkit::task_operation_id,
};
use novarocks_worker_decisions::node_execution::RequestResult;
use novarocks_worker_decisions::proposal_summary::{
    Diagnostic, Proposal, ProposalSummary, SourceId,
};
use std::{
    num::{NonZeroU32, NonZeroUsize},
    time::Duration,
};

pub(crate) fn node() -> NodeExecutionRef {
    static NODE: OnceLock<NodeExecutionRef> = OnceLock::new();
    *NODE.get_or_init(|| {
        NodeExecutionRef::new(
            QueryExecutionId::new(QueryId::new(1, 21), AttemptId::new(1).unwrap()).unwrap(),
            coordinator_process_id(),
            worker_process_id(),
        )
    })
}
pub(crate) fn task(id: u32) -> TaskIdentity {
    TaskIdentity::new(
        node().query_execution_id(),
        StageId::new(1).unwrap(),
        TaskId::new(id).unwrap(),
        node().worker_process_id(),
    )
}
fn edge() -> ExchangeEdgeId {
    ExchangeEdgeId::from_physical_ordinal(1).unwrap()
}
fn public_details(age: u64) -> Arc<TaskInfoIndex> {
    Arc::new(TaskInfoIndex::new(Duration::from_secs(age), Arc::default()))
}
fn time(s: u64) -> MonotonicInstant {
    MonotonicInstant::from_origin(Duration::from_secs(s))
}
#[derive(Debug)]
struct Bytes;
impl CodecOwnedContent for Bytes {
    fn fingerprint(&self) -> ContentFingerprint {
        ContentFingerprint::from_bytes([4; 16])
    }
    fn encoded_len(&self) -> usize {
        4
    }
}
impl ConfidentialContent for Bytes {
    fn encoded_len(&self) -> usize {
        5
    }
    fn matches(&self, _: &dyn ConfidentialContent) -> bool {
        true
    }
}
pub(crate) fn header(op: TaskOperationId) -> RequestKind {
    header_for(op, node())
}
pub(crate) fn header_for(op: TaskOperationId, node: NodeExecutionRef) -> RequestKind {
    RequestKind::Header(NodeExecutionCreationHeader::new(
        op,
        node,
        Arc::new(Bytes),
        Arc::new(Bytes),
        Arc::new(Bytes),
        CredentialUpdate::new(
            CredentialDomainId::new(1),
            CredentialEpoch::new(1).unwrap(),
            Arc::new(Bytes),
        ),
        OperationIdentity::Background,
        novarocks_execution_types::testkit::node_execution_timing(),
    ))
}
impl SharedHostFactory for Host {
    fn create(
        self: Arc<Self>,
        _: NodeExecutionRef,
        _: FilterSenders,
    ) -> Result<Arc<dyn NodeExecutionHostInstance>, NodeRejection> {
        Ok(self)
    }
}
impl NodeExecutionHostInstance for Host {
    fn node_execution(&self) -> NodeExecutionRef {
        node()
    }
    fn materialize(
        &self,
        _: SharedFactsRequest<'_>,
        stop: &dyn NodeExecutionMaterializationControl,
    ) -> Result<(), NodeRejection> {
        if self.pause_materialization.load(Ordering::Acquire) {
            self.materializing.notify_one();
            self.materialize.block();
            self.observed_stop
                .store(stop.is_stopped(), Ordering::Release);
        }
        Ok(())
    }
    fn release(&self) -> FinalNodeExecutionEvidence {
        self.releases.fetch_add(1, Ordering::SeqCst);
        FinalNodeExecutionEvidence::none()
    }
    fn advance_shared_domain(&self, _: &NodeExecutionDomainUpdate) -> Result<(), NodeRejection> {
        Ok(())
    }
}
pub(crate) struct Fixture {
    pub writer: NodeTask,
    pub pool: Pool,
    pub host: Arc<Host>,
    pub clock: Arc<ManualClock>,
    pub directory: Directory<Board, Host>,
}
impl Fixture {
    fn pending(root: bool) -> (Self, ReplyWait<RequestReply>) {
        let host = Arc::new(Host {
            root,
            ..Default::default()
        });
        let clock = Arc::new(ManualClock::new());
        let ports = Arc::new(TaskExecutionPorts::new(
            crate::local_activity::TestTermination(Duration::from_secs(5)),
            host.clone(),
            host.clone(),
        ));
        let now = clock.clone();
        ports.local_activity().bind_node(move || now.now(), || {});
        let executor = JobExecutor::data(tokio::runtime::Handle::current());
        let pool = Pool::start(TaskPreparationLimits::try_new(2).unwrap()).unwrap();
        let execution = ExecutionService {
            queue: pool.queue.clone(),
            ports,
            executor: executor.clone(),
            handoff: Arc::new(|_| panic!("outstanding steps")),
        };
        let mut directory = Directory::with_serving(Arc::default());
        let services = Services {
            execution,
            clock: clock.clone(),
            routes: Arc::new(directory.reader()),
            config: NodeExecutionConfig {
                client_timeout: Duration::from_secs(30),
                info_max_age: Duration::from_secs(60),
                metric_publish_interval: Duration::from_millis(250),
            },
            task_info: public_details(60),
            projection: ObservationProjection {
                fact_bytes: |_| Ok(8),
                max_frame_bytes: NonZeroUsize::new(8192).unwrap(),
            },
            report: Arc::new(|_, _| {}),
            handoff: Arc::new(|_| {}),
            coordinator: executor,
            ingress_closed: watch::channel(false).1,
        };
        let op = task_operation_id();
        let (slot, reply) = ReplySlot::pair();
        let first = Box::new(NodeRequest::new(time(0), time(200), op, header(op), slot));
        let writer = NodeTask::establish(
            Instance {
                node: node(),
                id: NonZeroU64::MIN,
            },
            services,
            host.services(),
            first,
        )
        .unwrap();
        directory.publish(writer.route.clone(), host.clone());
        let result = Self {
            writer,
            pool,
            host,
            clock,
            directory,
        };
        (result, reply)
    }
    pub async fn active(root: bool) -> Self {
        Self::activate(Self::pending(root)).await
    }
    async fn activate((mut result, reply): (Self, ReplyWait<RequestReply>)) -> Self {
        result.writer.turn().unwrap();
        result.until(|w| w.business.is_empty()).await;
        assert!(
            matches!(reply.await,Ok(Reply::Control(body)) if matches!(body.as_ref(),WorkerControlReplyBody::NodeExecution(ack) if ack.outcome==OperationOutcome::Accepted))
        );
        result
    }
    pub async fn until(&mut self, done: impl Fn(&NodeTask) -> bool) {
        let start = Instant::now();
        loop {
            self.writer.turn().unwrap();
            if done(&self.writer) {
                return;
            }
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "writer stalled at {:?}",
                self.writer.core().state()
            );
            tokio::task::yield_now().await;
        }
    }
    pub fn enqueue(
        &self,
        op: TaskOperationId,
        kind: RequestKind,
        deadline: u64,
    ) -> ReplyWait<RequestReply> {
        let (reply, wait) = ReplySlot::pair();
        let request = NodeRequest::new(self.clock.now(), time(deadline), op, kind, reply);
        assert!(self.writer.route.request(Box::new(request)).is_ok());
        wait
    }
    pub fn create(&self, id: u32, deadline: u64) -> ReplyWait<RequestReply> {
        let op = task_operation_id();
        let fragment = FragmentNodeId::new(3);
        let outbound = ExchangeEdge::try_new(
            edge(),
            fragment,
            DataStreamPartitionType::HashPartitioned,
            vec![ExchangeDestination::new(
                task(3),
                RuntimeEndpoint::new("127.0.0.1", 9010).unwrap(),
                fragment,
            )],
            0,
            NonZeroU32::MIN,
        )
        .unwrap();
        let topology = ExchangeTopology::try_new(vec![outbound], vec![]).unwrap();
        let request = Arc::new(CreateTask::new(
            op,
            TaskDescriptor::new(
                task(id),
                node().coordinator_process_id(),
                NonZeroUsize::MIN,
                topology,
            ),
        ));
        let input = TaskCreationInput::new(FrozenBytes::freeze_encoded(vec![1]));
        let projection = TaskCreationProjection::project(&request, &input, 41).unwrap();
        self.enqueue(
            op,
            RequestKind::Create {
                request,
                input,
                ingress: WorkerIngressResponsibility::from_admitted(self.host.clone()),
                projection,
            },
            deadline,
        )
    }
    pub async fn running(&mut self) {
        self.host.prepare.release();
        let result = self.create(1, 200);
        self.until(|w| {
            w.core()
                .status(task(1))
                .is_some_and(|s| s.state() == TaskState::Running)
        })
        .await;
        expect(result, OperationOutcome::Accepted).await;
        self.host.started.notified().await;
    }
    fn update(&self, op: TaskOperationId, domain: TaskDomainUpdate) -> ReplyWait<RequestReply> {
        self.enqueue(
            op,
            RequestKind::Update(
                UpdateTask::try_new(op, task(1), domain).unwrap(),
                WorkerIngressResponsibility::from_admitted(self.host.clone()),
            ),
            200,
        )
    }
    pub(crate) fn abort(&self) -> ReplyWait<RequestReply> {
        let op = task_operation_id();
        self.enqueue(
            op,
            RequestKind::Abort(AbortNodeExecution::new(
                op,
                node(),
                AbortCause::QueryFailed,
                novarocks_execution_types::testkit::protocol_retention(),
            )),
            200,
        )
    }
    pub(crate) fn release(&self) -> ReplyWait<RequestReply> {
        let op = task_operation_id();
        self.enqueue(
            op,
            RequestKind::Release(ReleaseNodeExecution::new(
                op,
                node(),
                novarocks_execution_types::testkit::protocol_retention(),
            )),
            200,
        )
    }
    pub(crate) fn cancel(&self) -> ReplyWait<RequestReply> {
        let op = task_operation_id();
        self.enqueue(
            op,
            RequestKind::Cancel(CancelTask::new(
                op,
                task(1),
                CancelReason::UpstreamNoLongerNeeded,
            )),
            200,
        )
    }
    pub async fn shutdown(mut self) {
        self.host.prepare.release();
        self.host.apply.release();
        assert!(self.writer.inbox.sender.send(NodeMessage::Drain).is_ok());
        assert!(
            self.writer
                .inbox
                .sender
                .send(NodeMessage::IngressClosed)
                .is_ok()
        );
        self.until(|w| w.removing && w.business.is_empty() && w.cleanup.is_empty())
            .await;
        assert_eq!(self.host.releases.load(Ordering::SeqCst), 1);
        self.pool.join()
    }
}
async fn expect(reply: ReplyWait<RequestReply>, outcome: OperationOutcome) {
    let Ok(Reply::Node(body)) = reply.await else {
        panic!("expected node reply")
    };
    assert!(body.matches(RequestResult::Outcome(outcome)), "{body:?}");
}
#[tokio::test(start_paused = true)]
async fn seal_and_release_report_the_first_published_classification_once() {
    let f = Fixture::active(false).await;
    let host = f.host.clone();
    let read = f.writer.route.published.final_info.subscribe();
    assert!(read.borrow().is_none());
    f.shutdown().await;
    let snapshot = read.borrow();
    let evidence = snapshot.as_ref().unwrap().as_ref().unwrap();
    assert_eq!(
        *host.seals.lock().unwrap(),
        [(node(), evidence.runtime_filter_observation())],
    );
}

#[tokio::test(start_paused = true)]
async fn drain_flag_fences_new_admission_while_accepted_creation_replays() {
    let mut f = Fixture::active(false).await;
    f.pool.queue.pause(true);
    let original = f.create(1, 100);
    f.writer.turn().unwrap();
    expect(original, OperationOutcome::Accepted).await;
    assert_eq!(f.pool.queue.usage().waiting, 1);
    f.directory.begin_drain();
    let fresh = f.create(2, 100);
    let replay = f.create(1, 100);
    f.writer.turn().unwrap();
    expect(fresh, OperationOutcome::NodeExecutionTerminalReceipt).await;
    expect(replay, OperationOutcome::Idempotent).await;
    assert_eq!(f.pool.queue.usage().waiting, 0);
    assert!(!f.writer.tasks.contains_key(&task(2)));
    f.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_held_preparation_detaches_only_its_task_before_node_release() {
    use crate::WorkKind;
    let mut f = Fixture::active(false).await;
    let activity = f.writer.services.execution.ports.local_activity();
    let create = f.create(1, 200);
    f.writer.turn().unwrap();
    f.host.entered.notified().await;
    let abort = f.abort();
    let result = f.writer.turn();
    f.clock.advance(Duration::from_secs(6));
    activity.observe_deadline();
    let task = activity.detached_count(WorkKind::Task);
    let node = activity.detached_count(WorkKind::NodeExecution);
    f.host.prepare.release();
    result.unwrap();
    expect(create, OperationOutcome::Accepted).await;
    assert!(abort.await.is_ok());
    assert_eq!((task, node), (1, 0));
    f.until(|w| w.release_published).await;
    assert_eq!(activity.detached_count(WorkKind::Task), 0);
    f.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn blocked_split_allows_withdrawal_cancellation_and_close() {
    let mut f = Fixture::active(false).await;
    f.running().await;
    let split = TaskDomainUpdate::SplitAssignment(SplitAssignmentIntent::new(
        PlanNodeId::new(3).unwrap(),
        SplitOffer::Batch {
            first: SplitSequence::new(1).unwrap(),
            last: SplitSequence::new(1).unwrap(),
            no_more: false,
        },
        Arc::new(Bytes),
    ));
    let op = task_operation_id();
    let answer = f.update(op, split.clone());
    f.writer.turn().unwrap();
    f.host.applying.notified().await;
    let replay = f.update(op, split);
    let withdraw = f.update(
        task_operation_id(),
        TaskDomainUpdate::CloseExchangeDestination {
            destinations: vec![(edge(), task(3))],
        },
    );
    let cancel = f.cancel();
    let abort = f.abort();
    f.writer.turn().unwrap();
    let withdrawn = f.host.withdrawn.load(Ordering::SeqCst);
    let blocked = f
        .writer
        .route
        .published
        .applying
        .lock()
        .unwrap()
        .contains_key(&NodeJob::Apply(task(1)));
    f.host.apply.release();
    assert!(blocked);
    assert_eq!(withdrawn, 1);
    expect(withdraw, OperationOutcome::Accepted).await;
    assert!(cancel.await.is_ok() && abort.await.is_ok());
    f.until(|w| w.business.is_empty()).await;
    expect(answer, OperationOutcome::Accepted).await;
    expect(replay, OperationOutcome::Accepted).await;
    f.until(|w| w.release_published && w.cleanup.is_empty())
        .await;
    assert!(f.writer.tasks.is_empty());
    let status = f
        .writer
        .route
        .published
        .binding(task(1))
        .unwrap()
        .snapshot()
        .unwrap();
    assert!(status.status.is_terminal());
    let create_again = f.create(1, 200);
    let read = f.enqueue(
        task_operation_id(),
        RequestKind::DynamicFilters {
            task: task(1),
            acknowledged: None,
        },
        200,
    );
    f.writer.turn().unwrap();
    expect(create_again, OperationOutcome::Idempotent).await;
    expect(read, OperationOutcome::Idempotent).await;
    f.shutdown().await;
}

struct Crossing {
    calls: std::sync::atomic::AtomicUsize,
    resume: Mutex<Option<(Arc<crate::coordination::message::Sender>, NodeMessage)>>,
}
impl std::fmt::Debug for Crossing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Crossing")
    }
}
impl WorkerMonotonicClock for Crossing {
    fn now(&self) -> MonotonicInstant {
        match self.calls.fetch_add(1, Ordering::SeqCst) {
            0 => time(92),
            12 => {
                if let Some((sender, open)) = self.resume.lock().unwrap().take() {
                    assert!(sender.send(open).is_ok())
                }
                time(93)
            }
            1..12 => time(92),
            _ => time(94),
        }
    }
}
#[tokio::test(start_paused = true)]
async fn crossing_a_deadline_defers_abandonment_and_does_not_admit_an_expired_create() {
    for resume in [false, true] {
        let mut f = Fixture::active(false).await;
        f.clock.advance(Duration::from_secs(63));
        for _ in 0..100 {
            drop(f.enqueue(
                task_operation_id(),
                RequestKind::DynamicFilters {
                    task: task(2),
                    acknowledged: None,
                },
                110,
            ));
        }
        let create = f.create(1, 93);
        let (reply, mut wait) = ReplySlot::pair();
        let open = NodeMessage::Subscription(StreamEvent::Open {
            operation: task_operation_id(),
            generation: 1,
            deadline: time(110),
            resume_revision: 0,
            reply,
        });
        f.writer.services.clock = Arc::new(Crossing {
            calls: Default::default(),
            resume: Mutex::new(resume.then_some((f.writer.inbox.sender.clone(), open))),
        });
        f.writer.turn().unwrap();
        expect(create, OperationOutcome::OperationTimedOut).await;
        assert!(f.writer.tasks.is_empty());
        assert!(f.writer.core().close().is_none());
        assert!(f.writer.core().current_subscription().is_none());
        f.writer.turn().unwrap();
        assert_eq!(f.writer.core().close().is_none(), resume);
        assert_eq!(f.writer.core().current_subscription().is_some(), resume);
        let _stream = if resume {
            Some((&mut wait).await.unwrap())
        } else {
            None
        };
        f.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn latest_authorized_arrival_survives_backlog_and_later_unobserved_turns() {
    for latest in [63, 90] {
        let mut f = Fixture::active(false).await;
        f.clock.advance(Duration::from_secs(latest));
        let reply = f.enqueue(
            task_operation_id(),
            RequestKind::DynamicFilters {
                task: task(1),
                acknowledged: None,
            },
            200,
        );
        f.clock.advance(Duration::from_secs(93 - latest));
        f.writer.turn().unwrap();
        assert!(reply.await.is_ok());
        assert_eq!(f.writer.core().close().is_some(), latest == 63);
        f.clock.advance(Duration::from_secs(27));
        f.writer.turn().unwrap();
        assert!(f.writer.core().close().is_some());
        f.shutdown().await;
    }
}

#[cfg(novarocks_dev_controls)]
#[tokio::test(start_paused = true)]
async fn canceled_task_publishes_execution_counters_before_actual_stop() {
    for previous in [None, Some(2)] {
        let mut f = Fixture::active(false).await;
        // No split or memory sampler, so only the controlled read can publish progress.
        f.host.manual_sampling.store(true, Ordering::SeqCst);
        f.running().await;
        let execution = &f.writer.tasks[&task(1)].execution;
        let measurements = f.host.measurements.clone();
        let advance = |amount| measurements.advance(amount);
        if let Some(value) = previous {
            advance(value);
            execution.statistics.sample_execution(None);
            f.clock.advance(Duration::from_secs(1));
            f.writer.turn().unwrap();
        }
        let binding = f.writer.route.published.binding(task(1)).unwrap();
        let running = binding.snapshot().unwrap();
        assert_eq!(running.status.state(), TaskState::Running);
        let progress = running.status.execution_counters();
        assert_eq!(
            progress.map(|v| (v.cpu_time_nanos, v.physical_input_bytes)),
            previous.map(|value| (Some(value), Some(value)))
        );

        advance(9 - previous.unwrap_or(0));
        let cancel = f.cancel();
        f.until(|w| w.core().status(task(1)).unwrap().is_terminal())
            .await;
        let terminal = binding.snapshot().unwrap();
        assert_eq!(terminal.status.state(), TaskState::Canceled);
        let logical = terminal.status.execution_counters().unwrap();
        assert_eq!(logical.cpu_time_nanos, Some(9));
        assert_eq!(logical.physical_input_bytes, Some(9));
        assert!(!terminal.convergence.actual_stopped());
        assert!(terminal.counters.is_none());

        // Only a subsequent writer turn can join the receiver job.
        f.until(|w| w.business.is_empty()).await;
        assert!(cancel.await.is_ok());
        let joined = binding.snapshot().unwrap();
        assert!(joined.convergence.actual_stopped());
        assert_eq!(joined.status, terminal.status);
        assert_eq!(joined.counters.unwrap().final_counters(), logical);
        f.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn first_failure_wins_before_cancel_and_abort_but_a_late_failure_becomes_a_diagnostic() {
    for abort_first in [false, true] {
        let mut f = Fixture::active(false).await;
        f.running().await;
        let mut abort = abort_first.then(|| f.abort());
        f.writer.tasks[&task(1)]
            .execution
            .control
            .port
            .submit(failure(TaskFailurePhase::Execution, SourceId(1)));
        let cancel = f.cancel();
        let abort = abort.take().unwrap_or_else(|| f.abort());
        f.host.finish();
        f.until(|w| w.business.is_empty()).await;
        assert!(cancel.await.is_ok());
        assert!(abort.await.is_ok());
        let snapshot = f
            .writer
            .route
            .published
            .binding(task(1))
            .unwrap()
            .snapshot()
            .unwrap();
        assert_eq!(
            snapshot.status.state(),
            if abort_first {
                TaskState::Aborted
            } else {
                TaskState::Failed
            }
        );
        assert_eq!(
            snapshot.diagnostics.entries().count(),
            usize::from(abort_first)
        );
        assert!(snapshot.counters.is_some());
        assert!(snapshot.convergence.actual_stopped());
        f.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_cleanup_error_decides_only_when_it_arrives_before_every_conclusion() {
    #[derive(Debug)]
    struct StoppedCleanup;
    impl std::fmt::Display for StoppedCleanup {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("cleanup observed its own stop")
        }
    }
    impl std::error::Error for StoppedCleanup {}
    impl FailureProjection for StoppedCleanup {
        fn failure_fact(&self) -> FailureFact {
            FailureFact::stop_observation(
                crate::failure_reason::WorkerFailureReason::NodeExecutionWorkUnresolved.reason(),
            )
        }
    }
    for abort_first in [false, true] {
        let mut f = Fixture::active(false).await;
        f.running().await;
        let control = f.writer.tasks[&task(1)].execution.control.clone();
        let abort = || {
            control.port.submit(Proposal {
                conclusion: novarocks_execution_types::TaskConclusion::Terminated(
                    TerminationDetail::Aborted(AbortCause::PeerTaskFailed),
                ),
                evidence: None,
                source: None,
                cleanup: false,
                diagnostic: None,
            });
        };
        let mut batch = Box::<ProposalSummary>::default();
        batch.cleanup(Diagnostic {
            fact: StoppedCleanup.failure_fact(),
            phase: TaskFailurePhase::Execution,
            cleanup: true,
            detail: novarocks_execution_types::SafeDetail::truncating("observed stop"),
        });
        assert!(
            f.writer
                .inbox
                .sender
                .send(NodeMessage::Proposals {
                    task: task(1),
                    batch
                })
                .is_ok()
        );
        if abort_first {
            abort();
        }
        let mut cleanup = failure(TaskFailurePhase::Execution, SourceId(2));
        cleanup.cleanup = true;
        cleanup.diagnostic.as_mut().unwrap().cleanup = true;
        control.port.submit(cleanup);
        if !abort_first {
            abort();
        }
        f.host.finish();
        f.until(|w| w.business.is_empty()).await;
        let snapshot = f
            .writer
            .route
            .published
            .binding(task(1))
            .unwrap()
            .snapshot()
            .unwrap();
        let cleanup = snapshot
            .diagnostics
            .entries()
            .filter(|entry| entry.kind() == crate::TaskDiagnosticKind::Cleanup)
            .count();
        if abort_first {
            assert_eq!(snapshot.status.state(), TaskState::Aborted);
            assert_eq!(cleanup, 2);
        } else {
            let Some(TerminationDetail::Failed(failure)) = snapshot.status.termination() else {
                panic!("cleanup failure must fail the Task");
            };
            assert_eq!(failure.fact().evidence(), FailureEvidence::Originating);
            assert_eq!(failure.phase(), TaskFailurePhase::Execution);
            assert_eq!(cleanup, 1);
        }
        assert!(snapshot.convergence.actual_stopped());
        f.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn original_header_and_replay_return_control_acknowledgements() {
    let mut f = Fixture::active(false).await;
    let op = f.writer.core().header().operation;
    let replay = f.enqueue(op, header(op), 100);
    f.writer.turn().unwrap();
    assert!(
        matches!(replay.await,Ok(Reply::Control(body)) if matches!(body.as_ref(),WorkerControlReplyBody::NodeExecution(ack) if ack.outcome==OperationOutcome::Idempotent))
    );
    f.shutdown().await;
}

mod materialization;

#[tokio::test(start_paused = true)]
async fn retired_task_rejects_late_updates_even_while_the_previous_payload_is_being_destroyed() {
    use crate::coordination::execution_job::tests::Gate;
    struct PausedPayload(Option<tokio::sync::oneshot::Sender<()>>, Arc<Gate>);
    impl std::fmt::Debug for PausedPayload {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("PausedPayload")
        }
    }
    impl CodecOwnedContent for PausedPayload {
        fn fingerprint(&self) -> ContentFingerprint {
            ContentFingerprint::from_bytes([17; 16])
        }
        fn encoded_len(&self) -> usize {
            4
        }
    }
    impl Drop for PausedPayload {
        fn drop(&mut self) {
            let _ = self.0.take().unwrap().send(());
            self.1.block();
        }
    }
    let mut f = Fixture::active(false).await;
    f.running().await;
    let cancel = f.cancel();
    f.until(|w| w.business.is_empty()).await;
    assert!(cancel.await.is_ok());
    assert_eq!(
        f.writer.core().status(task(1)).unwrap().state(),
        TaskState::Canceled
    );
    let (entered, held) = tokio::sync::oneshot::channel();
    let gate = Arc::new(Gate::default());
    let make_update = |payload: Arc<dyn CodecOwnedContent>| {
        TaskDomainUpdate::SplitAssignment(SplitAssignmentIntent::new(
            PlanNodeId::new(3).unwrap(),
            SplitOffer::Batch {
                first: SplitSequence::new(1).unwrap(),
                last: SplitSequence::new(1).unwrap(),
                no_more: false,
            },
            payload,
        ))
    };
    let first = f.update(
        task_operation_id(),
        make_update(Arc::new(PausedPayload(Some(entered), gate.clone()))),
    );
    drop(first);
    f.writer.turn().unwrap();
    held.await.unwrap();
    let next = f.update(task_operation_id(), make_update(Arc::new(Bytes)));
    let abort = f.abort();
    let turn = f.writer.turn();
    gate.release();
    turn.unwrap();
    expect(next, OperationOutcome::TerminalRejected).await;
    assert!(abort.await.is_ok());
    f.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn first_filter_read_after_host_release_keeps_both_domains_through_expiry() {
    use novarocks_execution_types::DomainVersion;
    let mut f = Fixture::active(false).await;
    let (send, receive) = std::sync::mpsc::channel();
    *f.host.capture_filters.lock().unwrap() = Some(send);
    f.running().await;
    let producer = receive.try_recv().unwrap();
    let writer = producer.writer();
    let first: Arc<dyn CodecOwnedContent> = Arc::new(Bytes);
    let second: Arc<dyn CodecOwnedContent> = Arc::new(Bytes);
    for (channel, payload) in [(13, &first), (7, &second)] {
        assert_eq!(
            writer.submit(channel, payload.clone(), None),
            crate::DynamicFilterSubmission::Pending
        );
    }
    drop(producer);
    f.until(|w| {
        w.core()
            .status(task(1))
            .and_then(|s| s.dynamic_filters().map(|d| d.version().get()))
            == Some(2)
    })
    .await;
    let abort = f.abort();
    f.host.finish();
    f.until(|w| w.release_published && w.cleanup.is_empty())
        .await;
    assert!(abort.await.is_ok());
    assert!(f.writer.tasks.is_empty());
    let read = f.enqueue(
        task_operation_id(),
        RequestKind::DynamicFilters {
            task: task(1),
            acknowledged: None,
        },
        200,
    );
    f.writer.turn().unwrap();
    let Ok(Reply::DynamicFilters(_, pinned)) = read.await else {
        panic!("expected the final feedback snapshot")
    };
    assert_eq!(pinned.version(), DomainVersion::new(2).unwrap());
    f.shutdown().await;
    assert_eq!(pinned.domains().len(), 2);
    for (version, payload) in [(1, &first), (2, &second)] {
        assert!(
            pinned
                .domains()
                .iter()
                .any(|(v, item)| v.get() == version && Arc::ptr_eq(payload, item))
        );
    }
    drop(pinned);
    assert_eq!(Arc::strong_count(&first), 1);
    assert_eq!(Arc::strong_count(&second), 1);
}

#[tokio::test(start_paused = true)]
async fn an_abort_stops_an_installed_input_after_publishing_why_its_task_ended() {
    let mut f = Fixture::active(false).await;
    f.running().await;
    let control = f.writer.tasks[&task(1)].execution.control.clone();
    let explained = Arc::new(OnceLock::new());
    let seen = explained.clone();
    *f.host.on_seal.lock().unwrap() = Some(Box::new(move || {
        let _ = seen.set(control.port.has_conclusion());
    }));
    let abort = f.abort();
    f.writer.turn().unwrap();
    assert_eq!(
        *f.host.endpoint_seal.lock().unwrap(),
        Some(crate::EndpointSeal::Aborted)
    );
    assert_eq!(explained.get(), Some(&true));
    assert_eq!(
        *f.host.seal_at_installation.lock().unwrap(),
        [(task(1), None)]
    );
    assert!(abort.await.is_ok());
    f.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn abort_and_installation_in_one_batch_seal_after_adoption() {
    abort_before_installation(false).await;
}

#[tokio::test(start_paused = true)]
async fn an_input_installed_after_the_node_closed_is_held_but_never_open() {
    abort_before_installation(true).await;
}

async fn abort_before_installation(separate_turn: bool) {
    let mut f = Fixture::active(false).await;
    let create = f.create(1, 200);
    f.writer.turn().unwrap();
    f.host.entered.notified().await;
    // The close is already queued when the finished installation arrives.
    let abort = f.abort();
    // A turn decides the whole batch before publishing conclusions and
    // sealing inputs. A later turn must see the seal during installation.
    if separate_turn {
        f.writer.turn().unwrap();
        assert_eq!(
            *f.host.endpoint_seal.lock().unwrap(),
            Some(crate::EndpointSeal::Aborted)
        );
    }
    f.host.prepare.release();
    while f.writer.route.sender.snapshot().messages < 2 {
        tokio::task::yield_now().await;
    }
    f.until(|w| w.route.published.closed.get().is_some() && w.business.is_empty())
        .await;
    assert_eq!(
        *f.host.endpoint_seal.lock().unwrap(),
        Some(crate::EndpointSeal::Aborted)
    );
    assert_eq!(
        *f.host.seal_at_installation.lock().unwrap(),
        [(
            task(1),
            separate_turn.then_some(crate::EndpointSeal::Aborted)
        )]
    );
    assert!(create.await.is_ok() && abort.await.is_ok());
    f.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn same_batch_delivery_assigns_the_new_task_before_publishing_its_failure() {
    let mut f = Fixture::active(false).await;
    f.running().await;
    let third = f.create(3, 200);
    f.until(|w| {
        w.core()
            .status(task(3))
            .is_some_and(|s| s.state() == TaskState::Running)
    })
    .await;
    expect(third, OperationOutcome::Accepted).await;

    let cancel = f.cancel();
    let second = f.create(2, 200);
    let source = SourceId(27);
    assert!(
        f.writer
            .inbox
            .sender
            .send(NodeMessage::DeliveryFailed {
                failure: Box::new(failure(TaskFailurePhase::Execution, source))
            })
            .is_ok()
    );
    f.writer.turn().unwrap();
    assert!(cancel.await.is_ok());
    expect(second, OperationOutcome::Accepted).await;
    let assignments = f.host.assigned.lock().unwrap().clone();
    assert_eq!(assignments.len(), 3);
    for n in 1..=3 {
        assert!(assignments.contains(&(task(n), source)));
    }
    assert_eq!(*f.host.released.lock().unwrap(), [source]);
    assert_eq!(*f.host.discarded.lock().unwrap(), [(task(1), source)]);
    assert!(matches!(
        f.writer.core().status(task(1)).unwrap().termination(),
        Some(TerminationDetail::Canceled(_))
    ));
    for (n, phase) in [
        (2, TaskFailurePhase::Preparation),
        (3, TaskFailurePhase::Execution),
    ] {
        let status = f.writer.core().status(task(n)).unwrap();
        assert!(
            matches!(status.termination(),Some(TerminationDetail::Failed(error)) if error.phase()==phase)
        );
    }
    f.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn synchronous_exchange_failures_precede_cancellation_enqueued_during_application() {
    for domain in [
        TaskDomainUpdate::OpenExchangeEdges {
            edges: vec![edge()],
        },
        TaskDomainUpdate::CloseExchangeDestination {
            destinations: vec![(edge(), task(3))],
        },
    ] {
        let mut f = Fixture::active(false).await;
        f.running().await;
        let route = f.writer.route.clone();
        let op = task_operation_id();
        let (slot, cancel) = ReplySlot::pair();
        let request = NodeRequest::new(
            f.clock.now(),
            time(200),
            op,
            RequestKind::Cancel(CancelTask::new(
                op,
                task(1),
                CancelReason::UpstreamNoLongerNeeded,
            )),
            slot,
        );
        *f.host.on_update.lock().unwrap() = Some(Box::new(move || {
            assert!(route.request(Box::new(request)).is_ok())
        }));
        f.host.fail_update.store(true, Ordering::Release);
        f.host.apply.release();
        let answer = f.update(task_operation_id(), domain);
        f.writer.turn().unwrap();
        expect(answer, OperationOutcome::InvalidStateOrRequest).await;
        let status = f.writer.core().status(task(1)).unwrap();
        assert!(
            matches!(status.termination(),Some(TerminationDetail::Failed(error)) if error.phase()==TaskFailurePhase::Execution)
        );
        assert!(f.host.discarded.lock().unwrap().is_empty());
        f.until(|w| w.business.is_empty()).await;
        assert!(cancel.await.is_ok());
        assert_eq!(
            f.writer.core().status(task(1)).unwrap().state(),
            TaskState::Failed
        );
        f.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn asynchronous_split_failure_cannot_overtake_an_enqueued_cancel() {
    let mut f = Fixture::active(false).await;
    f.running().await;
    f.host.fail_update.store(true, Ordering::Release);
    let split = TaskDomainUpdate::SplitAssignment(SplitAssignmentIntent::new(
        PlanNodeId::new(3).unwrap(),
        SplitOffer::Batch {
            first: SplitSequence::new(1).unwrap(),
            last: SplitSequence::new(1).unwrap(),
            no_more: false,
        },
        Arc::new(Bytes),
    ));
    let answer = f.update(task_operation_id(), split);
    f.writer.turn().unwrap();
    f.host.applying.notified().await;
    let cancel = f.cancel();
    f.host.apply.release();
    f.until(|w| w.business.is_empty()).await;
    assert!(cancel.await.is_ok());
    expect(answer, OperationOutcome::InvalidStateOrRequest).await;
    let snapshot = f
        .writer
        .route
        .published
        .binding(task(1))
        .unwrap()
        .snapshot()
        .unwrap();
    assert!(matches!(
        snapshot.status.termination(),
        Some(TerminationDetail::Canceled(_))
    ));
    assert_eq!(snapshot.diagnostics.entries().count(), 1);
    assert_eq!(*f.host.discarded.lock().unwrap(), [(task(1), SourceId(12))]);
    f.shutdown().await;
}

struct LiveDetails;
impl crate::TaskInfoSource for LiveDetails {
    fn details(
        &self,
    ) -> (
        Vec<novarocks_execution_types::OperatorStats>,
        Vec<novarocks_execution_types::DriverStats>,
    ) {
        let driver = novarocks_execution_types::DriverStats {
            pipeline_id: 4,
            started_at: None,
            cpu: Duration::ZERO,
            scheduled: Duration::ZERO,
            blocked: Duration::ZERO,
            operators: vec![],
        };
        (totals(1).statistics, vec![driver])
    }
}
fn totals(rows: u64) -> crate::TaskTerminalStatistics {
    use novarocks_execution_types::{OperatorStats, SafeDetail};
    crate::TaskTerminalStatistics {
        statistics: vec![
            OperatorStats::new(1, SafeDetail::truncating("scan")).with_output_rows(rows),
        ],
        truncated: false,
    }
}
/// Cancel the running Task. Its job has not been joined on return.
async fn end_without_stop(f: &mut Fixture) {
    *f.host.totals.lock().unwrap() = Some(totals(9));
    f.running().await;
    f.writer.tasks[&task(1)]
        .execution
        .statistics
        .bind_info_source(Arc::new(LiveDetails));
    drop(f.cancel());
    f.until(|w| w.core().status(task(1)).unwrap().is_terminal())
        .await;
}
fn stopped(f: &Fixture) -> bool {
    let binding = f.writer.route.published.binding(task(1)).unwrap();
    binding.snapshot().unwrap().counters.is_some()
}

#[tokio::test(start_paused = true)]
async fn a_stop_fills_in_the_public_totals_without_restarting_their_age() {
    use novarocks_execution_types::TaskInfoUnavailable;
    let mut f = Fixture::active(false).await;
    f.writer.services.task_info = public_details(10);
    let details = f.writer.services.task_info.clone();
    end_without_stop(&mut f).await;
    assert!(!stopped(&f));
    let live = details.read(task(1), f.clock.now()).unwrap();
    assert_eq!(live.status.state(), TaskState::Canceled);
    assert_eq!(live.operators, totals(1).statistics);
    assert_eq!(live.drivers.len(), 1);

    f.clock.advance(Duration::from_secs(6));
    f.until(|w| w.business.is_empty()).await;
    assert!(stopped(&f));
    f.clock.advance(Duration::from_secs(3));
    let last = details.read(task(1), f.clock.now()).unwrap();
    assert_eq!(last.operators, totals(9).statistics);
    assert!(last.drivers.is_empty());
    assert_eq!(last.status.diagnostics(), live.status.diagnostics());
    assert!(last.status.diagnostics().unwrap().ended_at.is_some());

    f.clock.advance(Duration::from_secs(1));
    assert_eq!(
        details.read(task(1), f.clock.now()),
        Err(TaskInfoUnavailable::NotFound)
    );
    assert_eq!(details.take_expired(f.clock.now()).len(), 1);
    assert!(details.next_due().is_none());
    assert!(f.writer.core().final_task_info(task(1)).is_some());
    f.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_task_that_expires_before_its_stop_stays_gone_while_the_protocol_keeps_its_totals() {
    use novarocks_execution_types::TaskInfoUnavailable;
    let mut f = Fixture::active(false).await;
    f.writer.services.task_info = public_details(0);
    let details = f.writer.services.task_info.clone();
    end_without_stop(&mut f).await;
    assert!(!stopped(&f));
    assert_eq!(
        details.read(task(1), f.clock.now()),
        Err(TaskInfoUnavailable::NotFound)
    );
    assert_eq!(details.take_expired(f.clock.now()).len(), 1);

    f.until(|w| w.business.is_empty()).await;
    let totals = f.writer.core().final_task_info(task(1)).unwrap();
    assert_eq!(totals.operator_stats(), self::totals(9).statistics);
    assert_eq!(
        details.read(task(1), f.clock.now()),
        Err(TaskInfoUnavailable::NotFound)
    );
    assert!(details.next_due().is_none());
    f.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn the_public_totals_outlive_an_expired_protocol_record() {
    let mut f = Fixture::active(false).await;
    f.writer.services.task_info = public_details(3600);
    let details = f.writer.services.task_info.clone();
    end_without_stop(&mut f).await;
    f.until(|w| w.business.is_empty()).await;
    drop(f.release());
    f.until(|w| w.release_published && w.cleanup.is_empty())
        .await;
    f.clock
        .advance(novarocks_execution_types::testkit::protocol_retention().get());
    f.until(|w| w.removing).await;
    let info = details.read(task(1), f.clock.now()).unwrap();
    assert_eq!(info.operators, totals(9).statistics);
    f.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_change_of_diagnostics_alone_is_published_and_the_last_sample_ends_the_task() {
    use novarocks_execution_types::TaskDiagnostics;
    let buffered = |bytes| TaskDiagnostics {
        buffered_bytes: Some(bytes),
        ..Default::default()
    };
    let mut f = Fixture::active(false).await;
    f.running().await;
    let binding = f.writer.route.published.binding(task(1)).unwrap();
    let statistics = f.writer.tasks[&task(1)].execution.statistics.clone();
    let before = binding.snapshot().unwrap();
    statistics.submit_diagnostics(buffered(5));
    f.clock.advance(Duration::from_secs(1));
    f.writer.turn().unwrap();
    let running = binding.snapshot().unwrap();
    assert!(running.status.version() > before.status.version());
    let seen = running.status.diagnostics().unwrap();
    assert_eq!(seen.buffered_bytes, Some(5));
    assert_eq!(
        seen.created_at,
        before.status.diagnostics().unwrap().created_at
    );

    statistics.submit_diagnostics(buffered(0));
    drop(f.cancel());
    f.until(|w| w.core().status(task(1)).unwrap().is_terminal())
        .await;
    let last = binding.snapshot().unwrap().status.diagnostics().unwrap();
    assert_eq!(last.buffered_bytes, Some(0));
    assert_eq!(last.created_at, seen.created_at);
    assert!(last.ended_at.is_some());
    f.shutdown().await;
}
