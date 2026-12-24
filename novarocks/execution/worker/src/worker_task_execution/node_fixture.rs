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

//! Shared test/dev-control fixtures backed by the production Worker Node and original roles.
//!
//! The metadata fixture pauses the real preparation callback. Its weak view
//! neither accepts a conclusion nor creates replacement preparation authority.

use novarocks_execution::runtime::{
    execution_health::ExecutionHealth, task::ExecutionFailure, task_control::TaskExecutionControl,
};
use novarocks_execution_types::{
    AbortCause, AbortNodeExecution, CancelReason, CancelTask, CodecOwnedContent,
    ConfidentialContent, ContentFingerprint, CreateTask, CredentialDomainId, CredentialEpoch,
    CredentialUpdate, ExchangeTopology, FrozenBytes, NodeExecutionCreationHeader, NodeExecutionRef,
    OperationOutcome, TaskCreationInput, TaskDescriptor, TaskFailureCategory, TaskIdentity,
};
use novarocks_worker::{
    FinalNodeExecutionEvidence, HostRejection, ManualClock, NodeExecutionConfig,
    NodeExecutionHostInstance, PreparationControlLoan, PreparationFailure, PreparationWork,
    PreparedTask, PreparedTaskInstallation, SharedFactsRequest, SharedHostFactory,
    TaskPreparationView, TaskPreparer, WorkerControlReplyBody, WorkerCreateReply, WorkerNodeConfig,
    WorkerNodeExecutionReplyBody, WorkerNodeRuntime, WorkerTaskControl,
};
use std::{
    collections::BTreeMap,
    future::Future,
    num::NonZeroUsize,
    pin::pin,
    rc::Rc,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    time::{Duration, Instant},
};

/// Poll the original delivery; this helper neither creates an ACK nor retries a
/// business request. Production physical pools supply its original wake.
pub fn await_original<F: Future>(future: F) -> F::Output {
    await_original_until(future, Instant::now() + Duration::from_secs(10))
}
fn await_original_until<F: Future>(future: F, deadline: Instant) -> F::Output {
    let runtime = crate::execution_test_support::test_worker_runtime();
    let _timer = runtime.enter();
    struct Waiter(std::thread::Thread);
    impl Wake for Waiter {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Waker::from(Arc::new(Waiter(std::thread::current())));
    let mut context = Context::from_waker(&waker);
    let mut future = pin!(future);
    loop {
        if let Poll::Ready(result) = future.as_mut().poll(&mut context) {
            return result;
        }
        assert!(
            Instant::now() < deadline,
            "original Node delivery did not complete"
        );
        std::thread::park_timeout(Duration::from_millis(10));
    }
}
fn nz(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).unwrap()
}

struct ComponentIngressBacking;
impl novarocks_worker::WorkerIngressBacking for ComponentIngressBacking {}

pub struct RpcNodeFixture {
    subscription_generation: std::sync::atomic::AtomicU64,
    owner: Option<WorkerNodeRuntime>,
    pub control: WorkerTaskControl,
    clock: Arc<ManualClock>,
}
impl RpcNodeFixture {
    pub fn start(
        backend: novarocks_cluster_types::WorkerProcessId,
        factory: Arc<dyn SharedHostFactory>,
        execution: Arc<dyn TaskPreparer>,
        health: Arc<ExecutionHealth>,
        preparing: usize,
    ) -> Self {
        Self::start_observed(
            backend,
            factory,
            execution,
            health,
            preparing,
            observation_projection(),
        )
    }
    pub fn start_observed(
        backend: novarocks_cluster_types::WorkerProcessId,
        factory: Arc<dyn SharedHostFactory>,
        execution: Arc<dyn TaskPreparer>,
        health: Arc<ExecutionHealth>,
        preparing: usize,

        observation: novarocks_worker::ObservationProjection,
    ) -> Self {
        let data = crate::execution_test_support::test_worker_runtime();
        let clock = Arc::new(ManualClock::new());
        let config = WorkerNodeConfig {
            observation,
            backend,
            clock: clock.clone(),
            node_execution_factory: factory,
            execution,
            execution_ports: crate::task_execution_observation::worker_task_execution_ports(
                novarocks_execution::runtime::termination::Termination::worker(
                    novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
                ),
                health,
                #[cfg(novarocks_dev_controls)]
                None,
                #[cfg(novarocks_dev_controls)]
                None,
            ),
            node_execution: NodeExecutionConfig {
                client_timeout: Duration::from_secs(120),
                info_max_age: Duration::from_secs(300),
                metric_publish_interval: novarocks_worker::METRIC_PUBLISH_MIN_INTERVAL,
            },
            preparation: novarocks_worker::TaskPreparationLimits::try_new(preparing).unwrap(),
            coordination: WorkerNodeRuntime::fixture_executor(),
            data,
        };
        // Unlike the deployed role, this isolated Node does not start its
        // own Root pool. Install the same service observation for its index.
        config
            .execution_ports
            .local_activity()
            .bind_schedule_observation(
                &crate::execution_test_support::test_local_memory().create_service_observation(),
            );
        let owner = WorkerNodeRuntime::start(config).expect("production Node fixture startup");
        Self {
            control: owner.task_control(),
            subscription_generation: std::sync::atomic::AtomicU64::new(1),
            owner: Some(owner),
            clock,
        }
    }
    /// Listener admission is exercised separately by RPC system scenarios.
    pub fn ingress_responsibility(&self) -> novarocks_worker::WorkerIngressResponsibility {
        novarocks_worker::WorkerIngressResponsibility::from_admitted(Arc::new(
            ComponentIngressBacking,
        ))
    }
    pub fn deadline(&self) -> novarocks_worker::WorkerMonotonicInstant {
        self.control.now().saturating_add(Duration::from_secs(10))
    }
    /// Wake the production control task and node writers. Each reads
    /// the test clock and supplies its own timer inputs.
    pub fn advance_clock(&self, delta: Duration) {
        self.clock.advance(delta);
        self.owner
            .as_ref()
            .expect("the original Node runtime owns the fixture clock")
            .notify_clock_changed();
    }
    pub fn create(
        &self,
        request: CreateTask,
        input: TaskCreationInput,
    ) -> novarocks_worker::WorkerCreateDelivery {
        await_original(self.control.create(
            Arc::new(request),
            input,
            0,
            self.deadline(),
            self.ingress_responsibility(),
        ))
        .expect("the original Create delivery")
    }
    pub fn status(
        &self,
        node_execution: NodeExecutionRef,
        task: TaskIdentity,
    ) -> novarocks_execution_types::TaskStatus {
        self.wait_status(node_execution, task, Duration::from_secs(10), |_| true)
    }
    pub fn next_subscription_generation(&self) -> u64 {
        self.subscription_generation
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }
    pub fn wait_status(
        &self,
        node_execution: NodeExecutionRef,
        task: TaskIdentity,
        budget: Duration,
        accepted: impl Fn(&novarocks_execution_types::TaskStatus) -> bool,
    ) -> novarocks_execution_types::TaskStatus {
        let until = Instant::now() + budget;
        let mut source = self
            .control
            .begin_status_subscription(
                node_execution,
                novarocks_execution_types::testkit::task_operation_id(),
                self.deadline(),
                self.next_subscription_generation(),
                0,
            )
            .expect("the original covered subscription");
        loop {
            let frame = await_original_until(source.next(), until)
                .expect("the original selected status frame");
            use novarocks_worker::{
                NodeCoveredObservationFact as Fact, NodeCoveredObservationFrame as Frame,
            };
            let status = match &frame.selected().frame {
                Frame::CatchUp(Fact::Status(status))
                | Frame::Live {
                    fact: Fact::Status(status),
                    ..
                } => Some(status.clone()),
                _ => None,
            };
            frame.delivered().unwrap_or_else(|(_error, original)| {
                drop(original);
                panic!("the actual selected frame was not accepted")
            });
            // The source covers the whole NodeExecution. Deliver every
            // selected frame while waiting for this exact Task.
            if let Some(status) = status
                && status.identity() == task
                && accepted(&status)
            {
                return status;
            }
        }
    }
    pub fn establish(&self, node_execution: NodeExecutionRef) {
        self.establish_with(
            node_execution,
            NodeExecutionContents {
                catalog: Arc::new(Content),
                filters: Arc::new(Content),
                options: Arc::new(Content),
                credential: CredentialUpdate::new(
                    CredentialDomainId::new(1),
                    CredentialEpoch::FIRST,
                    Arc::new(Secret),
                ),
            },
        );
    }
    pub fn establish_with(
        &self,
        node_execution: NodeExecutionRef,
        contents: NodeExecutionContents,
    ) {
        let result = await_original(self.control.establish(
            NodeExecutionCreationHeader::new(
                novarocks_execution_types::testkit::task_operation_id(),
                node_execution,
                contents.catalog,
                contents.filters,
                contents.options,
                contents.credential,
                novarocks_execution_types::OperationIdentity::Background,
            ),
            self.deadline(),
        ))
        .unwrap();
        assert!(
            matches!(result.body(), WorkerControlReplyBody::NodeExecution(ack)
            if ack.outcome == OperationOutcome::Accepted),
            "{:?}",
            result.body()
        );
    }
}
impl Drop for RpcNodeFixture {
    fn drop(&mut self) {
        let Some(owner) = self.owner.take() else {
            return;
        };
        owner.begin_drain().expect("close actual Node admission");
        // This in-process fixture never opened a listener or transport handle.
        owner
            .confirm_ingress_closed()
            .expect("no RPC ingress remains");
        let deadline = Instant::now() + Duration::from_secs(10);
        if owner.drain_until(deadline).is_err() {
            eprintln!(
                "Worker fixture failed to drain: {:?}",
                self.control.metrics_snapshot()
            );
            std::process::abort();
        }
    }
}

pub struct NodeExecutionContents {
    pub catalog: Arc<dyn CodecOwnedContent>,
    pub filters: Arc<dyn CodecOwnedContent>,
    pub options: Arc<dyn CodecOwnedContent>,
    pub credential: CredentialUpdate,
}

#[derive(Debug)]
struct Content;
impl CodecOwnedContent for Content {
    fn fingerprint(&self) -> ContentFingerprint {
        ContentFingerprint::from_bytes([1; 16])
    }
    fn encoded_len(&self) -> usize {
        1
    }
}
struct Secret;
impl ConfidentialContent for Secret {
    fn encoded_len(&self) -> usize {
        1
    }
    fn matches(&self, other: &dyn ConfidentialContent) -> bool {
        other.encoded_len() == 1
    }
}
pub trait FixtureFacts: Send + Sync {
    fn materialize(&self, request: SharedFactsRequest<'_>) -> Result<(), HostRejection>;
    fn release(&self, node: NodeExecutionRef) -> FinalNodeExecutionEvidence;
    fn advance_shared_domain(
        &self,
        node: NodeExecutionRef,
        domain: &novarocks_execution_types::NodeExecutionDomainUpdate,
    ) -> Result<(), HostRejection>;
}
pub fn factory_from_host(host: Arc<dyn FixtureFacts>) -> Arc<dyn SharedHostFactory> {
    struct Factory(Arc<dyn FixtureFacts>);
    struct Instance {
        node_execution: NodeExecutionRef,
        original: Arc<dyn FixtureFacts>,
    }
    impl SharedHostFactory for Factory {
        fn create(
            self: Arc<Self>,
            node_execution: NodeExecutionRef,
            _: novarocks_worker::FilterSenders,
        ) -> Result<Arc<dyn NodeExecutionHostInstance>, HostRejection> {
            Ok(Arc::new(Instance {
                node_execution,
                original: self.0.clone(),
            }))
        }
    }
    impl NodeExecutionHostInstance for Instance {
        fn node_execution(&self) -> NodeExecutionRef {
            self.node_execution
        }
        fn materialize(
            &self,
            request: SharedFactsRequest<'_>,
            _control: &dyn novarocks_worker::NodeExecutionMaterializationControl,
        ) -> Result<(), HostRejection> {
            assert_eq!(request.node_execution(), self.node_execution);
            self.original.materialize(request)
        }
        fn release(&self) -> FinalNodeExecutionEvidence {
            self.original.release(self.node_execution)
        }
        fn advance_shared_domain(
            &self,
            domain: &novarocks_execution_types::NodeExecutionDomainUpdate,
        ) -> Result<(), HostRejection> {
            self.original
                .advance_shared_domain(self.node_execution, domain)
        }
    }
    Arc::new(Factory(host))
}

struct MetadataFactory;
struct MetadataNodeExecutionHost(NodeExecutionRef);
impl SharedHostFactory for MetadataFactory {
    fn create(
        self: Arc<Self>,
        node_execution: NodeExecutionRef,
        _: novarocks_worker::FilterSenders,
    ) -> Result<Arc<dyn NodeExecutionHostInstance>, HostRejection> {
        Ok(Arc::new(MetadataNodeExecutionHost(node_execution)))
    }
}
impl NodeExecutionHostInstance for MetadataNodeExecutionHost {
    fn node_execution(&self) -> NodeExecutionRef {
        self.0
    }
    fn materialize(
        &self,
        request: SharedFactsRequest<'_>,
        _control: &dyn novarocks_worker::NodeExecutionMaterializationControl,
    ) -> Result<(), HostRejection> {
        assert_eq!(request.node_execution(), self.0);
        Ok(())
    }
    fn release(&self) -> FinalNodeExecutionEvidence {
        FinalNodeExecutionEvidence::none()
    }
    fn advance_shared_domain(
        &self,
        _: &novarocks_execution_types::NodeExecutionDomainUpdate,
    ) -> Result<(), HostRejection> {
        unreachable!("metadata fixture has no domain update")
    }
}
#[derive(Debug)]
struct MetadataTurnFinished;
impl std::fmt::Display for MetadataTurnFinished {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the original metadata preparation turn returned")
    }
}
impl std::error::Error for MetadataTurnFinished {}
impl novarocks_execution_types::failure::FailureProjection for MetadataTurnFinished {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        FailureFact::new(
            FailureClass::Control,
            FailureReason::new(domain::RPC, std::num::NonZeroU16::new(60045).unwrap()),
        )
    }
}
type PreparationGateState = (
    Option<TaskPreparationView>,
    Option<novarocks_worker::TaskDynamicFilterWriter>,
    bool,
    Option<std::sync::Weak<TaskExecutionControl>>,
);

#[derive(Default)]
struct PreparationGate {
    state: Mutex<PreparationGateState>,
    changed: Condvar,
}
struct MetadataExecution(BTreeMap<TaskIdentity, Arc<PreparationGate>>);
impl TaskPreparer for MetadataExecution {
    fn close_node_execution_admission(&self, _: NodeExecutionRef) {}

    fn forget_node_execution_admission(&self, _: NodeExecutionRef) {}
    fn abort_node_execution_admission(&self, _: NodeExecutionRef) {}
    fn retains_normal_close(&self, _: NodeExecutionRef) -> bool {
        false
    }
    fn prepare(
        self: Arc<Self>,
        work: PreparationWork,
        _: &novarocks_worker::StopToken,
    ) -> Result<Arc<dyn PreparedTask>, PreparationFailure> {
        let gate = &self.0[&work.descriptor.identity()];
        let control = work.control;
        let mut state = gate.state.lock().unwrap();
        state.0 = Some(work.view);
        state.1 = Some(work.dynamic_filters.writer());
        state.3 = Some(Arc::downgrade(&control));
        gate.changed.notify_all();
        while !state.2 {
            state = gate.changed.wait(state).unwrap();
        }
        drop(state);
        Err(PreparationFailure {
            failure: HostRejection::from_domain(
                TaskFailureCategory::Execution,
                MetadataTurnFinished,
            ),
            rollback: None,
        })
    }
}

#[derive(Clone, Copy)]
pub enum PreparationStop {
    Cancel(CancelReason),
    Abort(AbortCause),
}
pub struct RpcNodePreparation {
    view: TaskPreparationView,
    gate: Arc<PreparationGate>,
    node: Rc<RpcNodeFixture>,
    task: TaskIdentity,
    node_execution: NodeExecutionRef,
    writer: novarocks_worker::TaskDynamicFilterWriter,
}
impl RpcNodePreparation {
    pub fn new(task: TaskIdentity) -> Self {
        let node_execution = NodeExecutionRef::new(
            task.query_execution_id(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            task.worker_process_id(),
        );
        Self::with_node_execution(
            node_execution,
            Arc::new(MetadataFactory),
            NodeExecutionContents {
                catalog: Arc::new(Content),
                filters: Arc::new(Content),
                options: Arc::new(Content),
                credential: CredentialUpdate::new(
                    CredentialDomainId::new(1),
                    CredentialEpoch::FIRST,
                    Arc::new(Secret),
                ),
            },
            &[task],
        )
        .pop()
        .unwrap()
    }
    pub fn with_node_execution(
        node_execution: NodeExecutionRef,
        factory: Arc<dyn SharedHostFactory>,
        contents: NodeExecutionContents,
        tasks: &[TaskIdentity],
    ) -> Vec<Self> {
        Self::with_node_execution_each(node_execution, factory, contents, tasks, |_, _| {})
    }
    /// Each Task enters its own actual preparation callback. The observer
    /// borrows that Task's original writer while its unique gate is held;
    /// then that callback may return before the next same-scope body runs.
    pub fn with_node_execution_each(
        node_execution: NodeExecutionRef,
        factory: Arc<dyn SharedHostFactory>,
        contents: NodeExecutionContents,
        tasks: &[TaskIdentity],
        mut observe: impl FnMut(usize, &Self),
    ) -> Vec<Self> {
        assert!(!tasks.is_empty());
        let gates: BTreeMap<_, _> = tasks
            .iter()
            .copied()
            .map(|task| {
                task.verify_node_execution(node_execution).unwrap();
                (task, Arc::new(PreparationGate::default()))
            })
            .collect();
        assert_eq!(gates.len(), tasks.len());
        let node = Rc::new(RpcNodeFixture::start(
            node_execution.worker_process_id(),
            factory,
            Arc::new(MetadataExecution(gates.clone())),
            Arc::new(ExecutionHealth::default()),
            tasks.len(),
        ));
        node.establish_with(node_execution, contents);
        let mut originals = Vec::new();
        for (ordinal, &task) in tasks.iter().enumerate() {
            let descriptor = TaskDescriptor::new(
                task,
                node_execution.coordinator_process_id(),
                nz(1),
                ExchangeTopology::default(),
            );
            let request = Arc::new(CreateTask::new(
                novarocks_execution_types::testkit::task_operation_id(),
                descriptor,
            ));
            let delivery = await_original(node.control.create(
                request,
                TaskCreationInput::new(FrozenBytes::freeze(bytes::Bytes::from_static(&[1]))),
                0,
                node.deadline(),
                node.ingress_responsibility(),
            ))
            .unwrap();
            assert!(
                matches!(
                    delivery.reply(),
                    WorkerCreateReply::NodeExecution(WorkerNodeExecutionReplyBody::Create {
                        outcome: OperationOutcome::Accepted,
                        ..
                    })
                ),
                "original Create must be Accepted"
            );
            drop(delivery);
            let gate = gates[&task].clone();
            let until = Instant::now() + Duration::from_secs(10);
            let mut state = gate.state.lock().unwrap();
            while state.0.is_none() {
                let (next, timeout) = gate
                    .changed
                    .wait_timeout(state, until.saturating_duration_since(Instant::now()))
                    .unwrap();
                state = next;
                assert!(
                    !timeout.timed_out(),
                    "original preparation callback did not start"
                );
            }
            let view = state.0.take().unwrap();
            let writer = state.1.take().unwrap();
            drop(state);
            originals.push(Self {
                view,
                gate,
                node: node.clone(),
                task,
                node_execution,
                writer,
            });
            let original = originals.last().unwrap();
            observe(ordinal, original);
            if ordinal + 1 < tasks.len() {
                // Preparation is serial within this original Scope even
                // when multiple physical workers exist. Release only this
                // entry's gate; the next entry keeps its own fresh gate.
                let mut state = original.gate.state.lock().unwrap();
                state.2 = true;
                original.gate.changed.notify_all();
            }
        }
        originals
    }
    pub fn status(&self) -> novarocks_execution_types::TaskStatus {
        self.node.status(self.node_execution, self.task)
    }
    pub fn wait_status(
        &self,
        accepted: impl Fn(&novarocks_execution_types::TaskStatus) -> bool,
    ) -> novarocks_execution_types::TaskStatus {
        self.node.wait_status(
            self.node_execution,
            self.task,
            Duration::from_secs(10),
            accepted,
        )
    }
    pub fn dynamic_filters(&self) -> novarocks_worker::WorkerTaskReadDelivery {
        await_original(self.node.control.get_dynamic_filters(
            self.node_execution,
            novarocks_execution_types::FetchTaskDynamicFilters::new(
                novarocks_execution_types::testkit::task_operation_id(),
                self.task,
                None,
            ),
            self.node.deadline(),
        ))
        .expect("the original Node dynamic-filter read")
    }
    pub fn dynamic_filter_writer(&self) -> novarocks_worker::TaskDynamicFilterWriter {
        self.writer.clone()
    }
    pub fn release_node_execution(originals: &[Self]) {
        let first = originals
            .first()
            .expect("the original NodeExecution members");
        for original in originals {
            assert_eq!(original.node_execution, first.node_execution);
            assert!(Rc::ptr_eq(&original.node, &first.node));
            let mut state = original.gate.state.lock().unwrap();
            state.2 = true;
            original.gate.changed.notify_all();
        }
        let release = await_original(first.node.control.release(
            novarocks_execution_types::ReleaseNodeExecution::new(
                novarocks_execution_types::testkit::task_operation_id(),
                first.node_execution,
            ),
            first.node.deadline(),
        ))
        .unwrap();
        let novarocks_worker::WorkerCloseDelivery::Hosted(release) = release else {
            panic!("expected a hosted close")
        };
        match release.body() {
            WorkerNodeExecutionReplyBody::NodeExecution(ack)
                if matches!(
                    ack.outcome,
                    novarocks_execution_types::OperationOutcome::Accepted
                        | novarocks_execution_types::OperationOutcome::NodeExecutionTerminalReceipt
                ) && ack.receipt.state()
                    == novarocks_execution_types::NodeExecutionState::Releasing
                    && ack.receipt.termination_cause().is_none() => {}
            other => panic!("unexpected original Release: {other:?}"),
        }
    }
    pub fn loan(&self) -> PreparationControlLoan<'_> {
        self.view.borrow_control()
    }
    pub fn stop_view(&self) -> TaskPreparationView {
        self.view.clone()
    }
    pub fn execution_control(&self) -> Arc<TaskExecutionControl> {
        self.gate
            .state
            .lock()
            .unwrap()
            .3
            .as_ref()
            .and_then(std::sync::Weak::upgrade)
            .expect("the original physical preparation still lends its control")
    }

    pub fn report_failure(&self, source: ExecutionFailure) {
        self.execution_control()
            .in_phase(novarocks_execution_types::TaskFailurePhase::Preparation)
            .report_failure(source);
        self.wait_stopped();
    }
    fn wait_stopped(&self) {
        let until = Instant::now() + Duration::from_secs(10);
        while self.loan().checkpoint().is_ok() {
            assert!(
                Instant::now() < until,
                "original Core did not accept the stop"
            );
            std::thread::yield_now();
        }
    }
    pub fn stop(&self, stop: PreparationStop) -> bool {
        match stop {
            PreparationStop::Cancel(reason) => {
                drop(
                    await_original(self.node.control.cancel(
                        CancelTask::new(
                            novarocks_execution_types::testkit::task_operation_id(),
                            self.task,
                            reason,
                        ),
                        self.node.deadline(),
                    ))
                    .unwrap(),
                );
            }
            PreparationStop::Abort(cause) => {
                drop(
                    await_original(self.node.control.abort(
                        AbortNodeExecution::new(
                            novarocks_execution_types::testkit::task_operation_id(),
                            self.node_execution,
                            cause,
                        ),
                        self.node.deadline(),
                    ))
                    .unwrap(),
                );
            }
        }
        self.wait_stopped();
        true
    }
}
impl Drop for RpcNodePreparation {
    fn drop(&mut self) {
        let mut state = self.gate.state.lock().unwrap();
        state.2 = true;
        self.gate.changed.notify_all();
    }
}

/// An assertion borrows the original physical result before its one return to
/// Worker. No HostRejection, RootArc, permit or role escapes this observation.
type InstallAssertion = Box<dyn FnOnce(&Result<PreparedTaskInstallation, HostRejection>) + Send>;
struct InspectInstall {
    original: Arc<super::WorkerTaskExecutionHost>,
    assertion: Mutex<Option<InstallAssertion>>,
    completed: AtomicBool,
    foreign_descriptor: Option<TaskDescriptor>,
}
impl TaskPreparer for InspectInstall {
    fn close_node_execution_admission(&self, node_execution: NodeExecutionRef) {
        self.original.close_node_execution_admission(node_execution)
    }
    fn abort_node_execution_admission(&self, node_execution: NodeExecutionRef) {
        self.original.abort_node_execution_admission(node_execution)
    }

    fn forget_node_execution_admission(&self, node_execution: NodeExecutionRef) {
        self.original
            .forget_node_execution_admission(node_execution)
    }
    fn retains_normal_close(&self, node_execution: NodeExecutionRef) -> bool {
        self.original.retains_normal_close(node_execution)
    }
    fn prepare(
        self: Arc<Self>,
        mut work: PreparationWork,
        stop: &novarocks_worker::StopToken,
    ) -> Result<Arc<dyn PreparedTask>, PreparationFailure> {
        if let Some(foreign) = &self.foreign_descriptor {
            work.descriptor = Arc::new(foreign.clone());
        }
        let assertion = self.assertion.lock().unwrap().take().unwrap();
        self.original.clone().prepare_observed(
            work,
            stop,
            Some(Box::new(move |result| {
                assertion(result);
                self.completed.store(true, Ordering::Release);
                Err(HostRejection::from_domain(
                    TaskFailureCategory::Execution,
                    MetadataTurnFinished,
                ))
            })),
        )
    }
}

pub fn inspect_install(
    original: Arc<super::WorkerTaskExecutionHost>,
    factory: Arc<dyn SharedHostFactory>,
    health: Arc<ExecutionHealth>,
    descriptor: TaskDescriptor,
    input: TaskCreationInput,
    foreign_descriptor: Option<TaskDescriptor>,
    assertion: impl FnOnce(&Result<PreparedTaskInstallation, HostRejection>) + Send + 'static,
) {
    let task = descriptor.identity();
    let execution = Arc::new(InspectInstall {
        original,
        assertion: Mutex::new(Some(Box::new(assertion))),
        completed: AtomicBool::new(false),
        foreign_descriptor,
    });
    let node = RpcNodeFixture::start(
        task.worker_process_id(),
        factory,
        execution.clone(),
        health,
        1,
    );
    let node_execution = descriptor.node_execution();
    node.establish(node_execution);
    let result = node.create(
        CreateTask::new(
            novarocks_execution_types::testkit::task_operation_id(),
            descriptor,
        ),
        input,
    );
    assert!(
        matches!(
            result.reply(),
            WorkerCreateReply::NodeExecution(WorkerNodeExecutionReplyBody::Create {
                outcome: OperationOutcome::Accepted,
                ..
            })
        ),
        "the actual original creation must reach preparation"
    );
    drop(result);
    let deadline = Instant::now() + Duration::from_secs(10);
    while !execution.completed.load(Ordering::Acquire) {
        assert!(
            Instant::now() < deadline,
            "the original backend install assertion did not return"
        );
        std::thread::yield_now();
    }
    // Actual Node drain then waits on the same preparation/kernel/Root/source
    // inventories. This is not a synthetic rollback or a terminal publication.
    drop(node);
}

// Measure fixture frames using the original observation projection contract.
use novarocks_rpc_codec::operation::{
    CoveredStatusStreamEvent, CoveredStatusStreamFact, RPC_GRPC_DECODED_MESSAGE_MAX_BYTES,
    encode_revision_status_event,
};
use novarocks_worker::{
    NodeCoveredObservationFact as Fact, ObservationProjection, ObservationProjectionError,
};
use prost::Message;

pub(crate) fn observation_projection() -> ObservationProjection {
    ObservationProjection {
        fact_bytes,
        max_frame_bytes: NonZeroUsize::new(RPC_GRPC_DECODED_MESSAGE_MAX_BYTES)
            .expect("the frozen RPC frame limit is positive"),
    }
}

fn stream_fact(fact: &Fact) -> CoveredStatusStreamFact {
    match fact {
        Fact::Status(value) => CoveredStatusStreamFact::Status(value.clone()),
        Fact::FinalCounters(value) => CoveredStatusStreamFact::FinalCounters(*value),
    }
}

fn fact_bytes(fact: &Fact) -> Result<usize, ObservationProjectionError> {
    // Live revision occupies its largest legal varint. This is an explicit
    // conservative cost from the same encoder, not a guessed per-record size.
    encode_revision_status_event(&CoveredStatusStreamEvent {
        fact: stream_fact(fact),
        source_revision: Some(u64::MAX),
    })
    .map(|wire| wire.encoded_len())
    .map_err(|_| ObservationProjectionError::InvalidFact)
}

#[cfg(test)]
pub fn run_compiled(
    host: Arc<dyn FixtureFacts>,
    execution: Arc<dyn novarocks_worker::TaskPreparer>,
    health: Arc<ExecutionHealth>,
    descriptor: TaskDescriptor,
    input: TaskCreationInput,
) {
    use novarocks_execution_types::testkit::task_operation_id;
    use novarocks_worker as node;
    let data = crate::execution_test_support::test_worker_runtime();
    let task = descriptor.identity();
    let node = descriptor.node_execution();
    let ports = crate::task_execution_observation::worker_task_execution_ports(
        novarocks_execution::runtime::termination::Termination::worker(Duration::from_secs(5)),
        health,
        None,
        None,
    );
    ports.local_activity().bind_schedule_observation(
        &crate::execution_test_support::test_local_memory().create_service_observation(),
    );
    let runtime = node::WorkerNodeRuntime::start(node::WorkerNodeConfig {
        observation: node::ObservationProjection {
            fact_bytes: |_| Ok(16),
            max_frame_bytes: nz(8192),
        },
        backend: task.worker_process_id(),
        clock: Arc::new(ManualClock::new()),
        node_execution_factory: factory_from_host(host),
        execution,
        execution_ports: ports,
        node_execution: NodeExecutionConfig {
            client_timeout: Duration::from_secs(120),
            info_max_age: Duration::from_secs(300),
            metric_publish_interval: novarocks_worker::METRIC_PUBLISH_MIN_INTERVAL,
        },
        preparation: novarocks_worker::TaskPreparationLimits::try_new(1).unwrap(),
        coordination: novarocks_coordination_runtime::CoordinationExecutor::for_test(data.clone()),
        data: data.clone(),
    })
    .unwrap();
    let control = runtime.task_control();
    let deadline = control.now().saturating_add(Duration::from_secs(10));
    data.block_on(async{
        let header=NodeExecutionCreationHeader::new(task_operation_id(),node,Arc::new(Content),Arc::new(Content),Arc::new(Content),
            CredentialUpdate::new(CredentialDomainId::new(1),CredentialEpoch::FIRST,Arc::new(Secret)),
            novarocks_execution_types::OperationIdentity::Background);
        let established=control.establish(header,deadline).await.unwrap();
        assert!(matches!(established.body(),WorkerControlReplyBody::NodeExecution(ack) if ack.outcome==OperationOutcome::Accepted));
        let accepted=control.create(Arc::new(CreateTask::new(task_operation_id(),descriptor)),input,0,deadline,
            novarocks_worker::WorkerIngressResponsibility::from_admitted(Arc::new(ComponentIngressBacking))).await.unwrap();
        assert!(matches!(accepted.reply(),node::WorkerCreateReply::NodeExecution(WorkerNodeExecutionReplyBody::Create{outcome:OperationOutcome::Accepted,..})));
        tokio::time::timeout(Duration::from_secs(10),async{
            loop{
                if let Some(status)=control.status_for_test(task){
                    if status.installed(){break}
                    assert!(!status.is_terminal(),"{status:?}");
                }
                tokio::task::yield_now().await;
            }
        }).await.unwrap();
        control.abort(AbortNodeExecution::new(task_operation_id(),node,AbortCause::QueryFailed),deadline).await.unwrap();
    });
    runtime.begin_drain().unwrap();
    runtime.confirm_ingress_closed().unwrap();
    assert!(
        runtime
            .drain_until(Instant::now() + Duration::from_secs(10))
            .is_ok()
    );
    assert!(control.node_execution_for_task(task).is_none());
    assert_eq!(control.metrics_snapshot().active_tasks, 0);
}
