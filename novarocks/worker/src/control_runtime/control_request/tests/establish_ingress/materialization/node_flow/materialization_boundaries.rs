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

//! The original three M/R properties share the fresh production Node fixture.
//! Only foreign materialization and holder destruction are held. Protocol
//! decisions, convergence publication and physical retirement stay real.
use super::*;
use novarocks_memory::{
    AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer, MemoryTrackingContext,
    QueryContext,
    attribution::{AttributingAllocator, binding},
    lane::RecordRef,
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::ptr::NonNull;
use std::sync::atomic::AtomicBool;

type BoundaryScene = Scenario<ColdNotificationPool>;
#[derive(Default)]
struct BoundaryState {
    released: bool,
    requested_samples: usize,
    samples: Vec<bool>,
}
#[derive(Default)]
struct Boundary {
    entered: AtomicBool,
    state: Mutex<BoundaryState>,
    changed: Condvar,
    forbidden: Mutex<Option<NodeExecutionRef>>,
    factory_thread: Mutex<Option<std::thread::ThreadId>>,
    materialize_thread: Mutex<Option<std::thread::ThreadId>>,
    release_thread: Mutex<Option<std::thread::ThreadId>>,
    disposal_thread: Mutex<Option<std::thread::ThreadId>>,
    hold_disposal: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    converged: Mutex<Vec<crate::NodeExecutionLifecycleEvent>>,
}
impl crate::NodeExecutionLifecycleObserver for Boundary {
    fn try_observe(&self, event: crate::NodeExecutionLifecycleEvent) {
        if matches!(
            event.fact,
            crate::NodeExecutionLifecycleFact::AbortConverged(_)
        ) {
            self.converged.lock().unwrap().push(event);
        }
    }
}
impl Boundary {
    fn release(&self) {
        self.state.lock().unwrap().released = true;
        self.changed.notify_all();
    }
    fn materialize(&self, control: &dyn crate::NodeExecutionMaterializationControl) {
        self.entered.store(true, Ordering::Release);
        let mut state = self.state.lock().unwrap();
        while !state.released {
            while state.samples.len() < state.requested_samples {
                // Only the original M thread reads the borrowed Scope control.
                // The test thread receives observations, never the capability.
                state.samples.push(control.is_stopped());
                self.changed.notify_all();
            }
            state = self.changed.wait(state).unwrap();
        }
    }
    fn sample_control(&self) -> Option<bool> {
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut state = self.state.lock().unwrap();
        let index = state.requested_samples;
        state.requested_samples += 1;
        self.changed.notify_all();
        loop {
            if let Some(sample) = state.samples.get(index) {
                return Some(*sample);
            }
            if state.released {
                return None;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return None;
            }
            state = self.changed.wait_timeout(state, remaining).unwrap().0;
        }
    }
}
struct ReleaseOnExit(Arc<Boundary>);
impl Drop for ReleaseOnExit {
    fn drop(&mut self) {
        self.0.release();
    }
}
struct BoundaryFactory {
    calls: Arc<Calls>,
    boundary: Arc<Boundary>,
}
struct BoundaryInstance {
    node_execution: NodeExecutionRef,
    calls: Arc<Calls>,
    boundary: Arc<Boundary>,
}
impl NodeExecutionHostFactory for BoundaryFactory {
    fn create_instance(
        self: Arc<Self>,
        node_execution: NodeExecutionRef,
        grant: crate::NodeExecutionInstanceGrant,
    ) -> Result<Arc<dyn NodeExecutionHostInstance>, HostRejection> {
        assert_ne!(
            *self.boundary.forbidden.lock().unwrap(),
            Some(node_execution),
            "a withdrawn queued M cannot call its factory"
        );
        self.calls.observe_host();
        self.calls.factories.fetch_add(1, Ordering::SeqCst);
        *self.boundary.factory_thread.lock().unwrap() = Some(std::thread::current().id());
        Ok(grant
            .bind_test_instance(Arc::new(BoundaryInstance {
                node_execution,
                calls: self.calls.clone(),
                boundary: self.boundary.clone(),
            }))
            .expect("fixture binds its exact original instance"))
    }
}
impl NodeExecutionHostInstance for BoundaryInstance {
    fn node_execution(&self) -> NodeExecutionRef {
        self.node_execution
    }
    fn materialize(
        &self,
        request: SharedFactsRequest<'_>,
        control: &dyn crate::NodeExecutionMaterializationControl,
    ) -> Result<(), HostRejection> {
        assert_eq!(request.node_execution(), self.node_execution);
        self.calls.observe_host();
        self.calls.materializations.fetch_add(1, Ordering::SeqCst);
        *self.boundary.materialize_thread.lock().unwrap() = Some(std::thread::current().id());
        self.boundary.materialize(control);
        Ok(())
    }
    fn release(&self) -> FinalNodeExecutionEvidence {
        self.calls.observe_host();
        self.calls.releases.fetch_add(1, Ordering::SeqCst);
        *self.boundary.release_thread.lock().unwrap() = Some(std::thread::current().id());
        FinalNodeExecutionEvidence::none()
    }
    fn advance_shared_domain(
        &self,
        _: &novarocks_execution_types::task_execution::operation::NodeExecutionDomainUpdate,
    ) -> Result<(), HostRejection> {
        panic!("the original M/R boundary has no domain update");
    }
}
impl Drop for BoundaryInstance {
    fn drop(&mut self) {
        self.calls.observe_host();
        self.calls.instance_drops.fetch_add(1, Ordering::SeqCst);
        *self.boundary.disposal_thread.lock().unwrap() = Some(std::thread::current().id());
        if let Some(held) = self.boundary.hold_disposal.lock().unwrap().take() {
            let _ = held.recv();
        }
    }
}
fn start(positions: usize, boundary: &Arc<Boundary>) -> StartedScenario<ColdNotificationPool> {
    start_scenario(
        1,
        positions,
        ReservationResources::default(),
        |root| {
            let (mut ports, resources) = start_cold_notifications(root)?;
            ports.protocol_events = Some(
                ports
                    .protocol_events
                    .take()
                    .unwrap()
                    .with_node_execution_observer(boundary.clone()),
            );
            Ok((ports, resources))
        },
        |calls| {
            Arc::new(BoundaryFactory {
                calls,
                boundary: boundary.clone(),
            })
        },
    )
}
fn deadline() -> MonotonicInstant {
    MonotonicInstant::from_origin(Duration::from_secs(100))
}
fn establish(
    scene: &BoundaryScene,
    operation: TaskOperationId,
    raw: NodeExecutionCreationHeader,
) -> ControlRequestHandle {
    scene
        .node
        .submit_establish(
            scene.node.next_source(),
            operation,
            deadline(),
            raw,
            scene.node.next_payload(),
        )
        .unwrap()
}
fn settle_establish(handle: &mut ControlRequestHandle, expected: OperationOutcome) {
    let delivery = wait_delivery(handle).expect("the original Establish reply completes");
    assert_eq!(delivery.request(), handle.request());
    assert!(
        matches!(delivery.body(), DirectoryDecision::Reply(ControlReplyBody::NodeExecution(ack)) if ack.outcome == expected)
    );
    drop(delivery);
}
fn probe_during_materialization(
    scene: &BoundaryScene,
    node_execution: NodeExecutionRef,
    number: u8,
    expired: bool,
    expected_requests: u64,
) {
    let operation = operation_number(number);
    if !expired {
        use crate::control_runtime::node_execution_host::requests::observation::NodeExecutionObservationStreamError;
        let mut stream = scene
            .node
            .begin_status_subscription(
                node_execution,
                scene.node.next_source(),
                operation,
                deadline(),
                0,
                0,
            )
            .unwrap();
        let rejection = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                tokio::time::timeout(
                    Duration::from_secs(5),
                    std::future::poll_fn(|cx| stream.poll_next(cx)),
                )
                .await
                .expect("the original observer reached a refusal")
            });
        assert!(matches!(
            rejection,
            Err(NodeExecutionObservationStreamError::IntakeRejected(
                NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                    OperationOutcome::InvalidStateOrRequest
                ))
            ))
        ));
        assert_eq!(
            scene.node.registered_requests_for_test() as u64,
            expected_requests
        );
        drop(stream);
        return;
    }
    let mut handle = scene
        .node
        .submit_node_execution(
            node_execution,
            scene.node.next_source(),
            operation,
            deadline(),
            NodeExecutionCommand::Release,
        )
        .unwrap();
    let delivery = wait_delivery(&mut handle).expect("control progresses while actual M is held");
    assert_eq!(delivery.request(), handle.request());
    assert!(matches!(
        delivery.body(),
        NodeExecutionReplyBody::NodeExecution(ack) if matches!(ack.outcome,novarocks_execution_types::OperationOutcome::NodeExecutionTerminalReceipt) && ack.receipt.termination_cause()==Some(novarocks_execution_types::AbortCause::Abandoned)
    ));
    // External delivery still owns this exact R. In the queued case this
    // is the derived peak A Establish + B Establish + B control = three.
    assert_eq!(
        scene.node.registered_requests_for_test() as u64,
        expected_requests
    );
    drop(delivery);
    drop(handle);
}
fn expire(scene: &BoundaryScene) {
    scene.clock.0.store(30_000_000_002, Ordering::SeqCst);
    scene.runtime.notify_pollers();
}
fn finish(scene: BoundaryScene, boundary: &Boundary) {
    let calls = scene.calls.clone();
    scene.node.begin_drain().unwrap();
    scene.node.confirm_ingress_closed().unwrap();
    if !wait_until(|| scene.runtime.is_empty() && scene.ledger.is_empty()) {
        scene.fail("same fresh Node original M/R/H drain", ());
    }
    finish_scene(
        scene,
        1,
        "OriginalMaterialization",
        shutdown_cold_notifications,
    );
    assert_eq!(calls.factories.load(Ordering::SeqCst), 1);
    assert_eq!(calls.materializations.load(Ordering::SeqCst), 1);
    assert_eq!(calls.releases.load(Ordering::SeqCst), 1);
    assert_eq!(calls.instance_drops.load(Ordering::SeqCst), 1);
    assert_eq!(calls.on_host.load(Ordering::SeqCst), 4);
    let factory = *boundary.factory_thread.lock().unwrap();
    let materialize = *boundary.materialize_thread.lock().unwrap();
    let release = *boundary.release_thread.lock().unwrap();
    let disposal = *boundary.disposal_thread.lock().unwrap();
    assert!(factory.is_some() && release.is_some());
    assert_eq!(factory, materialize);
    assert_eq!(release, disposal);
    assert_ne!(materialize, release);
    assert_ne!(release, Some(std::thread::current().id()));
}
pub(super) fn accepted_creator_retains_only_node_execution_custody() {
    let boundary = Arc::new(Boundary::default());
    boundary.release();
    let _release = ReleaseOnExit(boundary.clone());
    let StartedScenario {
        scene,
        raw,
        getters,
        source_drops,
        node_execution,
    } = start(2, &boundary);

    assert!(wait_until(|| scene.node.registered_requests_for_test()
        as u64
        == 0));
    let mut original = establish(&scene, operation(), raw);
    settle_establish(&mut original, OperationOutcome::Accepted);
    drop(original);
    let original_rpc_exited = wait_until(|| {
        scene.node.registered_requests_for_test() as u64 == 0
            && source_drops.load(Ordering::SeqCst) == 3
    });
    let active_route = scene
        .node
        .route(node_execution)
        .is_some_and(|route| route.read().state == NodeExecutionState::Active);
    let releases_while_active = scene.calls.releases.load(Ordering::SeqCst);
    let mut observed = None;
    let active_custody_observed = wait_until(|| {
        if let Some(snapshot) = scene.node.try_execution_quiescence_snapshot() {
            observed = Some(snapshot);
            snapshot.node_executions_with_execution_custody == 1
        } else {
            false
        }
    });
    let getter_calls = getters.load(Ordering::SeqCst);
    // Preserve the original observations, then close and join the actual Node
    // before any failing assertion about a missing/busy observation.
    finish(scene, &boundary);
    assert!(original_rpc_exited);
    assert!(active_route);
    assert_eq!(releases_while_active, 0);
    assert!(
        active_custody_observed,
        "original active custody observation: {observed:?}"
    );
    assert_eq!(getter_calls, 3);
    assert_eq!(source_drops.load(Ordering::SeqCst), 4);
}
pub(super) fn blocked_materialization_keeps_control_live() {
    for client_timed_out in [true, false] {
        blocked_materialization_observes_original_stop(client_timed_out);
    }
}
fn blocked_materialization_observes_original_stop(client_timed_out: bool) {
    let boundary = Arc::new(Boundary::default());
    let _release = ReleaseOnExit(boundary.clone());
    let StartedScenario {
        scene,
        raw,
        getters,
        source_drops,
        node_execution,
    } = start(2, &boundary);

    assert!(wait_until(|| scene.node.registered_requests_for_test()
        as u64
        == 0));
    let mut original = establish(&scene, operation(), raw);
    assert!(wait_until(|| boundary.entered.load(Ordering::Acquire)));
    let before_probe = boundary.sample_control();
    probe_during_materialization(&scene, node_execution, 13, false, 2);
    assert!(wait_until(|| scene.node.registered_requests_for_test()
        as u64
        == 1));
    let after_probe = boundary.sample_control();
    let expected = if client_timed_out {
        expire(&scene);
        probe_during_materialization(&scene, node_execution, 14, true, 2);
        OperationOutcome::NodeExecutionTerminalReceipt
    } else {
        let mut abort = scene
            .node
            .submit_node_execution(
                node_execution,
                scene.node.next_source(),
                operation_number(14),
                deadline(),
                NodeExecutionCommand::Abort {
                    cause: novarocks_execution_types::AbortCause::QueryFailed,
                },
            )
            .unwrap();
        let delivery = wait_delivery(&mut abort)
            .expect("the real Abort completes while original materialization stays blocked");
        assert_eq!(delivery.request(), abort.request());
        assert!(
            matches!(delivery.body(), NodeExecutionReplyBody::NodeExecution(ack)
            if ack.outcome == OperationOutcome::Accepted)
        );
        assert_eq!(scene.node.registered_requests_for_test() as u64, 2);
        drop(delivery);
        drop(abort);
        OperationOutcome::NodeExecutionTerminalReceipt
    };
    assert!(wait_until(|| scene.node.registered_requests_for_test()
        as u64
        == 1));
    let activity = scene.node.local_activity();
    let scope = scene
        .node
        .original_node_execution_scope_for_test(node_execution)
        .unwrap();
    use novarocks_execution::runtime::termination::WorkKind;
    let (disposal, hold) = std::sync::mpsc::channel();
    *boundary.hold_disposal.lock().unwrap() = Some(hold);
    assert!(wait_until(|| activity.waiting_deadlines() == 1));
    if client_timed_out {
        // This instance is still inside its original establishment callback.
        scene.advance_past_local_timeout();
        assert!(wait_until(|| activity
            .detached_count(WorkKind::NodeExecution)
            == 1));
        assert!(!activity.has_active_local_work());
        assert!(scope.snapshot().is_ok());
        assert!(boundary.converged.lock().unwrap().is_empty());
        assert_ne!(
            scene.node.route(node_execution).unwrap().read().state,
            NodeExecutionState::TerminalRetained
        );
    }
    let after_stop = boundary.sample_control();
    let repeated_stop = boundary.sample_control();
    let original_still_pending = original.try_take().is_none();
    let releases_before_materialization_exit = scene.calls.releases.load(Ordering::SeqCst);
    let source_drops_before_materialization_exit = source_drops.load(Ordering::SeqCst);
    // Stop observation must not substitute for the foreign call's real exit.
    // Preserve the held observations, then release/join before asserting them.
    boundary.release();
    settle_establish(&mut original, expected);
    drop(original);
    // This observer receives the original PublishNodeExecutionConvergence
    // effect after HostReleased. The separate Control route waits for the
    // execution Scope to retire, including the original H destructor.
    let observed = wait_until(|| {
        boundary.disposal_thread.lock().unwrap().is_some()
            && !boundary.converged.lock().unwrap().is_empty()
    });
    if !observed {
        drop(disposal);
        scene.fail(
            "H did not hold the original HostReleased receipt",
            (boundary.clone(), scope),
        );
    }
    let receipt = boundary.converged.lock().unwrap()[0];
    assert_eq!(receipt.node_execution, node_execution);
    assert_eq!(&*boundary.converged.lock().unwrap(), &[receipt]);
    if !client_timed_out {
        assert_eq!(activity.detached_count(WorkKind::NodeExecution), 0);
        scene.advance_past_local_timeout();
    }
    assert!(wait_until(|| activity
        .detached_count(WorkKind::NodeExecution)
        == 1));
    assert!(!activity.has_active_local_work());
    assert!(scope.snapshot().is_ok());
    assert_eq!(&*boundary.converged.lock().unwrap(), &[receipt]);
    disposal.send(()).unwrap();
    if !wait_until(|| {
        activity.detached_count(WorkKind::NodeExecution) == 0
            && matches!(
                scope.snapshot(),
                Err(novarocks_control_runtime::transaction::RuntimeError::UnknownScope)
            )
            && scene
                .node
                .route(node_execution)
                .is_some_and(|route| route.read().state == NodeExecutionState::TerminalRetained)
    }) {
        scene.fail(
            "the original H return did not retire the Scope and publish the Control route",
            (boundary.clone(), scope),
        );
    }
    assert_eq!(&*boundary.converged.lock().unwrap(), &[receipt]);
    assert_eq!(getters.load(Ordering::SeqCst), 3);
    finish(scene, &boundary);
    assert_eq!(before_probe, Some(false));
    assert_eq!(after_probe, Some(false));
    assert_eq!(after_stop, Some(true));
    assert_eq!(repeated_stop, Some(true));
    assert!(original_still_pending);
    assert_eq!(releases_before_materialization_exit, 0);
    assert_eq!(source_drops_before_materialization_exit, 0);
    assert_eq!(source_drops.load(Ordering::SeqCst), 4);
}

fn second_raw(
    node_execution: NodeExecutionRef,
    operation: TaskOperationId,
) -> (
    NodeExecutionCreationHeader,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
) {
    let getters = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let content = || {
        Arc::new(Content {
            getters: getters.clone(),
            drops: drops.clone(),
            getter_gate: None,
            drop_gate: None,
            panic_drop: false,
            panic_getter: false,
        }) as Arc<dyn CodecOwnedContent>
    };
    let raw = NodeExecutionCreationHeader::new(
        operation,
        node_execution,
        content(),
        content(),
        content(),
        CredentialUpdate::new(
            CredentialDomainId::new(1),
            CredentialEpoch::FIRST,
            Arc::new(Credential {
                drops: drops.clone(),
                panic_drop: false,
            }),
        ),
        novarocks_execution_types::OperationIdentity::Background,
    );
    (raw, getters, drops)
}
pub(super) fn queued_materialization_withdraws_without_factory() {
    let boundary = Arc::new(Boundary::default());
    let _release = ReleaseOnExit(boundary.clone());
    let StartedScenario {
        scene,
        raw,
        getters,
        source_drops,
        node_execution,
    } = start(3, &boundary);

    assert!(wait_until(|| scene.node.registered_requests_for_test()
        as u64
        == 0));
    let mut blocking = establish(&scene, operation(), raw);
    assert!(wait_until(|| boundary.entered.load(Ordering::Acquire)));
    let target = NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(7001, 7003), AttemptId::new(1).unwrap()).unwrap(),
        node_execution.coordinator_process_id(),
        node_execution.worker_process_id(),
    );
    *boundary.forbidden.lock().unwrap() = Some(target);

    assert!(wait_until(|| scene.node.registered_requests_for_test()
        as u64
        == 1));
    let operation = operation_number(16);
    let (raw, target_getters, target_drops) = second_raw(target, operation);
    let mut queued = establish(&scene, operation, raw);
    let handles = scene.node_executions.handles().unwrap();
    assert!(wait_until(|| handles
        .original_materialization_queue_snapshot()
        .unwrap()
        .is_some_and(|s| s.queued == 1
            && s.running == 1
            && s.worker_limit == 1)));
    expire(&scene);
    probe_during_materialization(&scene, target, 17, true, 3);
    settle_establish(&mut queued, OperationOutcome::NodeExecutionTerminalReceipt);
    drop(queued);
    assert!(wait_until(|| scene.node.registered_requests_for_test()
        as u64
        == 1
        && target_drops.load(Ordering::SeqCst) == 4));
    assert_eq!(scene.calls.factories.load(Ordering::SeqCst), 1);
    assert_eq!(scene.calls.releases.load(Ordering::SeqCst), 0);
    assert!(blocking.try_take().is_none());
    assert_eq!(target_getters.load(Ordering::SeqCst), 3);
    assert_eq!(source_drops.load(Ordering::SeqCst), 0);
    boundary.release();
    settle_establish(
        &mut blocking,
        OperationOutcome::NodeExecutionTerminalReceipt,
    );
    drop(blocking);
    drop(handles);
    assert_eq!(getters.load(Ordering::SeqCst), 3);
    finish(scene, &boundary);
    assert_eq!(target_drops.load(Ordering::SeqCst), 4);
    assert_eq!(source_drops.load(Ordering::SeqCst), 4);
}

struct SenderExitBoundary {
    runtime: tokio::runtime::Handle,
    memory: LocalMemoryManager,
    retained_query_bytes: Mutex<Option<(QueryContext, Arc<RetainedQueryBytes>)>>,
    polled: AtomicBool,
    drop_entered: AtomicBool,
    dropped: AtomicBool,
    allow_drop: Mutex<bool>,
    changed: Condvar,
}

struct RetainedQueryBytes {
    block: NonNull<u8>,
    origin: RecordRef,
}
impl RetainedQueryBytes {
    const REQUEST: usize = 600;
    const TAGGED_BYTES: i64 = (Self::REQUEST + size_of::<u64>()) as i64;

    fn layout() -> Layout {
        Layout::from_size_align(Self::REQUEST, align_of::<u64>()).unwrap()
    }

    fn allocate() -> Self {
        let allocator = AttributingAllocator::new(System);
        // This request is in the tagged allocation band. Its original token
        // is stored in the aligned tail before the allocator returns.
        let block = NonNull::new(unsafe { allocator.alloc(Self::layout()) }).unwrap();
        let origin = unsafe { RecordRef::read(block.as_ptr().add(Self::REQUEST)) };
        Self { block, origin }
    }
}
// The pointer is never used to access mutable storage after allocation. The
// last Arc frees the exact original allocation, on whichever thread owns it.
unsafe impl Send for RetainedQueryBytes {}
unsafe impl Sync for RetainedQueryBytes {}
impl Drop for RetainedQueryBytes {
    fn drop(&mut self) {
        unsafe {
            AttributingAllocator::new(System).dealloc(self.block.as_ptr(), Self::layout());
        }
    }
}
impl SenderExitBoundary {
    fn open_drop(&self) {
        *self.allow_drop.lock().unwrap() = true;
        self.changed.notify_all();
    }
}
struct OpenSenderDropOnExit(Arc<SenderExitBoundary>);
impl Drop for OpenSenderDropOnExit {
    fn drop(&mut self) {
        self.0.open_drop();
    }
}
struct SenderExitCapture(Arc<SenderExitBoundary>);
impl Drop for SenderExitCapture {
    fn drop(&mut self) {
        self.0.drop_entered.store(true, Ordering::Release);
        let mut allowed = self.0.allow_drop.lock().unwrap();
        while !*allowed {
            allowed = self.0.changed.wait(allowed).unwrap();
        }
        self.0.dropped.store(true, Ordering::Release);
    }
}
struct PendingOriginalSender {
    boundary: Arc<SenderExitBoundary>,
    _capture: SenderExitCapture,
    _memory: MemoryTrackingContext,
}
impl std::future::Future for PendingOriginalSender {
    type Output = ();
    fn poll(self: std::pin::Pin<&mut Self>, _: &mut std::task::Context<'_>) -> std::task::Poll<()> {
        self.boundary.polled.store(true, Ordering::Release);
        std::task::Poll::Pending
    }
}
struct OriginalSenderWake(crate::NodeExecutionWorkWake);
impl Drop for OriginalSenderWake {
    fn drop(&mut self) {
        self.0.notify();
    }
}
struct OriginalSenderFuture<F> {
    // Match the runtime carrier's physical order: inner future/captures first,
    // the original WorkWake second. The wake contains metadata only.
    future: std::pin::Pin<Box<F>>,
    _wake: OriginalSenderWake,
}
impl<F: std::future::Future> std::future::Future for OriginalSenderFuture<F> {
    type Output = F::Output;
    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        self.get_mut().future.as_mut().poll(cx)
    }
}
type SenderJoin =
    tokio::task::JoinHandle<Result<(), novarocks_control_runtime::exit_work::ExitWorkError>>;
struct SenderInstanceCaptures {
    node_execution: NodeExecutionRef,
    calls: Arc<Calls>,
    boundary: Arc<SenderExitBoundary>,
    issuer: crate::InstanceWorkIssuer,
    worker: Mutex<Option<SenderJoin>>,
    released: AtomicBool,
}
struct SenderInstance {
    captures: Option<SenderInstanceCaptures>,
    work: Option<novarocks_control_runtime::exit_custody::ExitObligation>,
}
struct SenderFactory {
    calls: Arc<Calls>,
    boundary: Arc<SenderExitBoundary>,
}
impl NodeExecutionHostFactory for SenderFactory {
    fn create_instance(
        self: Arc<Self>,
        node_execution: NodeExecutionRef,
        grant: crate::NodeExecutionInstanceGrant,
    ) -> Result<Arc<dyn NodeExecutionHostInstance>, HostRejection> {
        assert_eq!(grant.node_execution(), node_execution);
        self.calls.observe_host();
        self.calls.factories.fetch_add(1, Ordering::SeqCst);
        let (mut work, issuer) = grant.into_parts();
        work.start()
            .expect("the original granted instance starts once");
        Ok(Arc::new(SenderInstance {
            captures: Some(SenderInstanceCaptures {
                node_execution,
                calls: self.calls.clone(),
                boundary: self.boundary.clone(),
                issuer,
                worker: Mutex::new(None),
                released: AtomicBool::new(false),
            }),
            work: Some(work),
        }))
    }
}
impl NodeExecutionHostInstance for SenderInstance {
    fn node_execution(&self) -> NodeExecutionRef {
        self.captures.as_ref().unwrap().node_execution
    }
    fn materialize(
        &self,
        request: SharedFactsRequest<'_>,
        control: &dyn crate::NodeExecutionMaterializationControl,
    ) -> Result<(), HostRejection> {
        let captures = self.captures.as_ref().unwrap();
        assert_eq!(request.node_execution(), captures.node_execution);
        assert!(!control.is_stopped());
        captures.calls.observe_host();
        captures
            .calls
            .materializations
            .fetch_add(1, Ordering::SeqCst);
        let execution = captures.node_execution.query_execution_id();
        let query_id = execution.query_id();
        let query = captures
            .boundary
            .memory
            .open_query(
                ExternalRef::new(query_id.high() as u64, query_id.low() as u64),
                None,
            )
            .unwrap();
        let memory = query
            .open_memory_context(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Named("RuntimeFilter"),
            )
            .unwrap();
        let retained = memory
            .run(|| Arc::new(RetainedQueryBytes::allocate()))
            .unwrap();
        assert_eq!(retained.origin, memory.record_ref());
        assert!(
            captures
                .boundary
                .retained_query_bytes
                .lock()
                .unwrap()
                .replace((query, retained))
                .is_none()
        );
        let (work, panic, wake) = captures
            .issuer
            .runtime_filter_sender()
            .unwrap()
            .into_parts();
        let sender = PendingOriginalSender {
            boundary: captures.boundary.clone(),
            _capture: SenderExitCapture(captures.boundary.clone()),
            _memory: memory,
        };
        let future = novarocks_control_runtime::exit_work::run_future(work, sender, panic);
        let worker = captures.boundary.runtime.spawn(OriginalSenderFuture {
            future: Box::pin(future),
            _wake: OriginalSenderWake(wake),
        });
        assert!(captures.worker.lock().unwrap().replace(worker).is_none());
        Ok(())
    }
    fn release(&self) -> FinalNodeExecutionEvidence {
        let captures = self.captures.as_ref().unwrap();
        captures.calls.observe_host();
        captures.calls.releases.fetch_add(1, Ordering::SeqCst);
        assert!(!captures.released.swap(true, Ordering::AcqRel));
        captures.worker.lock().unwrap().take().unwrap().abort();
        FinalNodeExecutionEvidence::none()
    }
    fn advance_shared_domain(
        &self,
        _: &novarocks_execution_types::task_execution::operation::NodeExecutionDomainUpdate,
    ) -> Result<(), HostRejection> {
        unreachable!("the original sender wake scenario has no domain update")
    }
}
impl Drop for SenderInstance {
    fn drop(&mut self) {
        let captures = self.captures.take().unwrap();
        assert!(captures.released.load(Ordering::Acquire));
        assert!(captures.worker.lock().unwrap().is_none());
        let calls = captures.calls.clone();
        calls.observe_host();
        // Actual instance captures, including its original issuer, leave H
        // before the original work records exit. RF is an independent child.
        drop(captures);
        self.work.take().unwrap().exited().unwrap();
        calls.instance_drops.fetch_add(1, Ordering::SeqCst);
    }
}

pub(super) fn sender_exit_wakes_original_node_after_holder_disposal() {
    for workers in [1, 2] {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let boundary = Arc::new(SenderExitBoundary {
            runtime: runtime.handle().clone(),
            memory: LocalMemoryManager::for_worker(1 << 30, 1 << 29, 1 << 20).unwrap(),
            retained_query_bytes: Mutex::new(None),
            polled: AtomicBool::new(false),
            drop_entered: AtomicBool::new(false),
            dropped: AtomicBool::new(false),
            allow_drop: Mutex::new(false),
            changed: Condvar::new(),
        });
        let _open_on_failure = OpenSenderDropOnExit(boundary.clone());
        let StartedScenario {
            scene,
            raw,
            getters,
            source_drops,
            node_execution,
        } = start_scenario(
            workers,
            2,
            ReservationResources::default(),
            start_cold_notifications,
            |calls| {
                Arc::new(SenderFactory {
                    calls,
                    boundary: boundary.clone(),
                })
            },
        );
        let clock_origin = scene.clock.now();

        assert!(wait_until(|| scene.node.registered_requests_for_test()
            as u64
            == 0));
        let mut original = establish(&scene, operation(), raw);
        settle_establish(&mut original, OperationOutcome::Accepted);
        drop(original);
        if !wait_until(|| {
            boundary.polled.load(Ordering::Acquire)
                && scene.node.registered_requests_for_test() as u64 == 0
        }) {
            scene.fail("the original RF sender did not actually start", ());
        }
        let scope = scene
            .node
            .original_node_execution_scope_for_test(node_execution)
            .expect("original NodeExecution scope is still attached");
        let expires = Instant::now() + Duration::from_secs(5);
        let mut release = scene
            .node
            .submit_node_execution(
                node_execution,
                scene.node.next_source(),
                operation_number(14),
                deadline(),
                NodeExecutionCommand::Release,
            )
            .unwrap();
        let delivery = wait_delivery(&mut release).expect("the original Release RPC completes");
        assert_eq!(delivery.request(), release.request());
        match delivery.body() {
            NodeExecutionReplyBody::NodeExecution(ack)
                if matches!(
                    ack.outcome,
                    novarocks_execution_types::OperationOutcome::Accepted
                ) && ack.receipt.state()
                    == novarocks_execution_types::NodeExecutionState::Releasing
                    && ack.receipt.termination_cause().is_none() =>
            {
                ()
            }
            other => panic!("unexpected original RF Release result: {other:?}"),
        };
        drop(delivery);
        drop(release);
        assert!(wait_until_deadline(
            expires,
            || scene.node.registered_requests_for_test() as u64 == 0
        ));
        let mut blocked = None;
        if !wait_until(|| {
            if scene.calls.instance_drops.load(Ordering::SeqCst) != 1
                || !boundary.drop_entered.load(Ordering::Acquire)
            {
                return false;
            }
            let Ok(Some(inventory)) = scene
                .node
                .node_execution_detachment_blockers(node_execution)
            else {
                return false;
            };
            if inventory.entries.len() != 2 {
                return false;
            }
            let instance = inventory.entries.iter().find(|entry| {
                entry.label == Some(crate::control_runtime::work_labels::NODE_EXECUTION_INSTANCE)
            });
            let sender = inventory.entries.iter().find(|entry| {
                entry.label == Some(crate::control_runtime::work_labels::RUNTIME_FILTER_SENDER)
            });
            if let (Some(instance), Some(sender)) = (instance, sender)
                && instance.body_exited
                && instance.captures_exited
                && !sender.body_exited
                && !sender.captures_exited
                && sender.parent == Some(instance.work)
                && !instance.unresolved
                && !sender.unresolved
            {
                blocked = Some(inventory);
                true
            } else {
                false
            }
        }) {
            scene.fail(
                "H retired but original instance/RF custody was not preserved",
                (scope, blocked),
            );
        }
        let blocked = blocked.unwrap();
        assert_eq!(
            blocked.live_by_label[crate::control_runtime::work_labels::NODE_EXECUTION_INSTANCE],
            1
        );
        assert_eq!(
            blocked.live_by_label[crate::control_runtime::work_labels::RUNTIME_FILTER_SENDER],
            1
        );
        assert!(!boundary.dropped.load(Ordering::Acquire));
        assert!(scope.gates().is_ok());
        assert_eq!(scene.clock.now(), clock_origin);
        let (query, backing) = boundary
            .retained_query_bytes
            .lock()
            .unwrap()
            .take()
            .unwrap();
        let late_alias = backing.clone();
        let pool = boundary.memory.pool().unwrap();
        assert_eq!(query.accounted_bytes(), RetainedQueryBytes::TAGGED_BYTES);
        assert_eq!(pool.residual_bytes(), 0);

        // Critical boundary: no more RPC, manual host/ledger progress, clock
        // advance or notify_pollers. Only the actual sender Drop can emit its
        // original header readiness and WorkWake to the original Node Actor.
        boundary.open_drop();
        if !wait_until(|| {
            query.accounted_bytes() == 0
                && pool.residual_bytes() == RetainedQueryBytes::TAGGED_BYTES
                && matches!(
                    scope.gates(),
                    Err(novarocks_control_runtime::transaction::RuntimeError::UnknownScope)
                )
        }) {
            scene.fail(
                "actual RF exit did not wake original Scope and memory retirement",
                blocked,
            );
        }
        assert!(boundary.dropped.load(Ordering::Acquire));
        assert_eq!(scene.clock.now(), clock_origin);
        drop(query);
        assert_eq!(boundary.memory.live_queries(), 0);
        drop(backing);
        assert_eq!(pool.residual_bytes(), RetainedQueryBytes::TAGGED_BYTES);
        std::thread::spawn(move || drop(late_alias)).join().unwrap();
        binding::flush_current();
        assert_eq!(pool.residual_bytes(), 0);
        assert_eq!(pool.accounted_bytes(), 0);
        if !wait_until(|| {
            scene
                .node
                .route(node_execution)
                .is_some_and(|route| route.read().state == NodeExecutionState::TerminalRetained)
        }) {
            scene.fail(
                "the original terminal route did not retain after execution Scope removal",
                (),
            );
        }
        assert_eq!(scene.calls.factories.load(Ordering::SeqCst), 1);
        assert_eq!(scene.calls.materializations.load(Ordering::SeqCst), 1);
        assert_eq!(scene.calls.releases.load(Ordering::SeqCst), 1);
        assert_eq!(scene.calls.instance_drops.load(Ordering::SeqCst), 1);
        assert_eq!(scene.calls.on_host.load(Ordering::SeqCst), 4);
        assert_eq!(getters.load(Ordering::SeqCst), 3);
        assert_eq!(source_drops.load(Ordering::SeqCst), 4);

        // Process closure follows the already-proven physical detachment and
        // joins the same original pools; it cannot make that proof pass.
        scene.node.begin_drain().unwrap();
        scene.node.confirm_ingress_closed().unwrap();
        if !wait_until(|| scene.runtime.is_empty() && scene.ledger.is_empty()) {
            scene.fail(
                "original RF Node process drain did not empty its runtime/ledger",
                (),
            );
        }
        finish_scene(
            scene,
            workers,
            "OriginalRfSenderWake",
            shutdown_cold_notifications,
        );
        drop(runtime);
    }
}
