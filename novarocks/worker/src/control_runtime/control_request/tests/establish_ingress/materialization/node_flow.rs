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

//! One real Node lifecycle, without manual effect dispatch, acknowledgement,
//! Scope exit or report consumption. Only the foreign NodeExecution I/O is symbolic.

mod materialization_boundaries;
pub(super) fn accepted_creator_retains_only_node_execution_custody() {
    materialization_boundaries::accepted_creator_retains_only_node_execution_custody();
}
pub(super) fn blocked_materialization_keeps_control_live() {
    materialization_boundaries::blocked_materialization_keeps_control_live();
}
pub(super) fn queued_materialization_withdraws_without_factory() {
    materialization_boundaries::queued_materialization_withdraws_without_factory();
}

#[test]
fn actual_sender_exit_wakes_the_original_node_after_hot_holder_disposal() {
    materialization_boundaries::sender_exit_wakes_original_node_after_holder_disposal();
}

use super::*;
use crate::control_runtime::{
    control_internal::CONTROL_INTERNAL_STORAGE,
    node::{NodeActorIds, NodeExecutionHostConfig, WorkerNodeHost},
    node_execution_host::TaskIoPorts,
    request_endpoint::{RequestDelivery, RequestExternalWait},
};
use novarocks_control_runtime::actor_turn::{Clock, PollerPool};
use novarocks_worker_decisions::node_execution::{NodeExecutionCommand, NodeExecutionReplyBody};

pub(super) type HeldTaskDelivery = (
    RequestDelivery<NodeExecutionReplyBody, crate::task_proposal_ingress::RequestMetadata>,
    RequestBinding,
);
use std::{mem::ManuallyDrop, num::NonZeroU64, sync::atomic::AtomicU64, time::Duration};

#[derive(Debug, Default)]
struct ScenarioClock(AtomicU64);
const CLIENT_TIMEOUT_AT: Tick = Tick(30_000_000_000);
impl Clock for ScenarioClock {
    fn now(&self) -> Tick {
        Tick(self.0.load(Ordering::SeqCst))
    }
}
impl crate::WorkerMonotonicClock for ScenarioClock {
    fn now(&self) -> MonotonicInstant {
        MonotonicInstant::from_origin(Duration::from_nanos(Clock::now(self).0))
    }
}
#[derive(Default)]
struct Calls {
    factories: AtomicUsize,
    materializations: AtomicUsize,
    releases: AtomicUsize,
    instance_drops: AtomicUsize,
    on_host: AtomicUsize,
}
impl Calls {
    fn observe_host(&self) {
        self.on_host.fetch_add(
            usize::from(
                std::thread::current()
                    .name()
                    .is_some_and(|name| name.starts_with("worker-host-")),
            ),
            Ordering::SeqCst,
        );
    }
}
struct Factory(Arc<Calls>);
struct Instance {
    node_execution: NodeExecutionRef,
    calls: Arc<Calls>,
}
impl NodeExecutionHostFactory for Factory {
    fn create_instance(
        self: Arc<Self>,
        node_execution: NodeExecutionRef,
        grant: crate::NodeExecutionInstanceGrant,
    ) -> Result<Arc<dyn NodeExecutionHostInstance>, HostRejection> {
        self.0.observe_host();
        self.0.factories.fetch_add(1, Ordering::SeqCst);
        // The fixture keeps the real granted instance obligation until Drop.
        Ok(grant
            .bind_test_instance(Arc::new(Instance {
                node_execution,
                calls: self.0.clone(),
            }))
            .expect("fixture binds its exact original instance"))
    }
}
impl NodeExecutionHostInstance for Instance {
    fn node_execution(&self) -> NodeExecutionRef {
        self.node_execution
    }
    fn materialize(
        &self,
        request: SharedFactsRequest<'_>,
        _control: &dyn crate::NodeExecutionMaterializationControl,
    ) -> Result<(), HostRejection> {
        if request.node_execution() != self.node_execution {
            panic!("the real Node must transfer its original NodeExecution source");
        }
        self.calls.observe_host();
        self.calls.materializations.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    fn release(&self) -> FinalNodeExecutionEvidence {
        self.calls.observe_host();
        self.calls.releases.fetch_add(1, Ordering::SeqCst);
        FinalNodeExecutionEvidence::none()
    }
    fn advance_shared_domain(
        &self,
        update: &novarocks_execution_types::task_execution::operation::NodeExecutionDomainUpdate,
    ) -> Result<(), HostRejection> {
        assert!(matches!(
            update,
            novarocks_execution_types::NodeExecutionDomainUpdate::SharedDynamicFilter {
                version: novarocks_execution_types::DomainVersion::FIRST,
                ..
            }
        ));
        Ok(())
    }
}
impl Drop for Instance {
    fn drop(&mut self) {
        self.calls.observe_host();
        self.calls.instance_drops.fetch_add(1, Ordering::SeqCst);
    }
}

pub(super) struct Scenario<T = ()> {
    pub(super) node: Arc<WorkerNodeHost>,
    pollers: PollerPool<WorkerActor>,
    sources: crate::control_runtime::establish_executors::EstablishExecutors,
    node_executions: NodeExecutionExecutors,
    pub(super) runtime: ActorRuntime<WorkerActor>,
    pub(super) ledger: RuntimeLedger,
    clock: Arc<ScenarioClock>,
    calls: Arc<Calls>,
    task_resources: Option<T>,
    pub(super) diagnostic_task:
        Mutex<Option<(NodeExecutionRef, novarocks_execution_types::TaskIdentity)>>,
}
impl<T: Send + 'static> Scenario<T> {
    pub(super) fn advance_to_client_timeout(&self) {
        assert_eq!(self.clock.now(), Tick(0));
        self.clock.0.store(CLIENT_TIMEOUT_AT.0, Ordering::SeqCst);
        self.runtime.notify_pollers();
    }

    pub(super) fn advance_past_local_timeout(&self) {
        let timeout = self.node.local_activity().termination().timeout();
        let delta = u64::try_from(timeout.as_nanos()).unwrap() + 1;
        self.clock.0.fetch_add(delta, Ordering::SeqCst);
        self.runtime.notify_pollers();
    }

    pub(super) fn task_control(
        &self,
        node_execution: NodeExecutionRef,
    ) -> crate::WorkerTaskControl {
        crate::WorkerTaskControl::from_node(
            self.node.clone(),
            self.clock.clone(),
            node_execution.worker_process_id(),
        )
    }
    fn fail<O: Send + 'static>(self, stage: &str, original: O) -> ! {
        let task = *self.diagnostic_task.lock().unwrap();
        if let Some((node_execution, task)) = task {
            self.node.print_neutral_task_inventory(node_execution, task);
        }
        eprintln!(
            "Node scenario failure at {stage}; clock={:?}; Root={:?}; NodeExecution={:?}; Requests={}; NodeExecutionRoles={:?}; RootRoles={:?}",
            self.clock.now(),
            self.runtime.snapshot(actor()),
            self.runtime.snapshot(node_execution_actor()),
            self.node.registered_requests_for_test() as u64,
            self.runtime
                .snapshot(node_execution_actor())
                .map(|snapshot| snapshot.standing_inputs),
            self.runtime
                .snapshot(actor())
                .map(|snapshot| snapshot.standing_inputs)
        );
        eprintln!(
            "original execution observation={:?}; original charge observation={:?}",
            self.node.try_execution_quiescence_snapshot(),
            self.node.try_preparation_snapshot()
        );
        retain_failure(stage, (self, original));
    }
}
pub(super) fn retain_failure<T: Send + 'static>(stage: &str, originals: T) -> ! {
    eprintln!(
        "retaining the actual Node/pool/refusal inventory at {stage}; no exit or cleanup inferred"
    );
    // Failure-only evidence custody. Do not unwind/drop unjoined pools or
    // opaque refusal originals and obscure the first failure with fake cleanup.
    std::panic::panic_any(ManuallyDrop::new(originals));
}
pub(super) fn operation_number(number: u8) -> TaskOperationId {
    let mut bytes = [number; 16];
    bytes[6] = 0x70;
    bytes[8] = 0x80;
    TaskOperationId::try_from_bytes(bytes).unwrap()
}
pub(super) fn wait_until(predicate: impl FnMut() -> bool) -> bool {
    wait_until_deadline(Instant::now() + Duration::from_secs(5), predicate)
}
fn wait_until_deadline(deadline: Instant, mut predicate: impl FnMut() -> bool) -> bool {
    loop {
        if predicate() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::yield_now();
    }
}
pub(super) fn wait_delivery<B, H: Copy>(
    handle: &mut RequestExternalWait<B, H>,
) -> Option<RequestDelivery<B, H>> {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(5), handle)
                .await
                .ok()?
                .ok()
        })
}

pub(super) enum NodeClose {
    Release,
    AlreadyReleased,
    Abort,
    AbortWithAbandonedCause,
    ClientTimeout,
}
fn start_scenario<T: Send + 'static>(
    workers: usize,
    positions: usize,
    task_geometry: ReservationResources,
    start_task_ports: impl FnOnce(
        &mut ProcessControlOwner,
    ) -> Result<(TaskIoPorts, T), Box<dyn std::any::Any + Send>>,
    make_factory: impl FnOnce(Arc<Calls>) -> Arc<dyn NodeExecutionHostFactory>,
) -> StartedScenario<T> {
    let policy = ControlRuntimePolicy::try_new(IngressPositionLimits {
        root_read_holders: 1,
    })
    .unwrap();
    // Empty-NodeExecution scenarios still compose the same production execution
    // observer. Declare its actual four-dimension limits from the existing
    // compiled-host fixture; missing dimensions mean unavailable, never zero.
    // This grants no Task/Work, and already configured Task geometry stays exact.
    let mut task_geometry = task_geometry;
    for (dimension, limit) in super::node_task_flow::compiled_task_geometry().quota.iter() {
        if task_geometry.quota.get(dimension) == 0 {
            task_geometry.quota = task_geometry
                .quota
                .checked_add(
                    &novarocks_control_runtime_core::capacity::ResourceVector::new([(
                        dimension, limit,
                    )])
                    .unwrap(),
                )
                .unwrap();
        }
    }
    let additional = ESTABLISH_REQUEST_STORAGE
        .checked_sub(CONTROL_REQUEST_STORAGE)
        .unwrap()
        .checked_add(NODE_EXECUTION_BOOTSTRAP_STORAGE)
        .unwrap()
        .checked_add(BRIDGE_STORAGE.checked_mul(2).unwrap())
        .unwrap()
        .checked_add(CONTROL_INTERNAL_STORAGE)
        .unwrap()
        .resources()
        .unwrap()
        .checked_add(&task_geometry)
        .unwrap();
    let storage = AdmissionStorage {
        loading: policy.loading.resources().unwrap(),
        accepted: policy.accepted.resources().unwrap(),
        node_execution: NODE_EXECUTION_BOOTSTRAP_STORAGE.resources().unwrap(),
    };
    // Fixture supplies only the original Root/bootstrap geometry. No Fixture
    // method polls, dispatches, publishes or tears down after this point.
    let mut f = Fixture::with_control_storage_and_usage(
        positions,
        positions,
        storage.clone(),
        additional,
        [],
    );
    let (raw, getters, source_drops) = request(&f, None, None, false);
    let one = NonZeroUsize::new(1).unwrap();
    let sources = match f.root.start_establish_executors(one, one) {
        Ok(owner) => owner,
        Err(original) => retain_failure("source pool startup", (f, raw, original)),
    };
    let node_executions = match start_original_node_execution_executors(&mut f) {
        Ok(owner) => owner,
        Err(original) => retain_failure("NodeExecution pool startup", (f, raw, sources, original)),
    };
    let source_handles = match sources.handles() {
        Some(handles) => handles,
        None => retain_failure("source pool handles", (f, raw, sources, node_executions)),
    };
    let node_execution_handles = match node_executions.handles() {
        Some(handles) => handles,
        None => retain_failure(
            "NodeExecution pool handles",
            (f, raw, sources, node_executions),
        ),
    };
    let (task_ports, task_resources) = match start_task_ports(&mut f.root) {
        Ok(originals) => originals,
        Err(original) => retain_failure(
            "Task physical startup",
            (f, raw, sources, node_executions, original),
        ),
    };
    let Fixture {
        positions: _,
        root,
        runtime,
        ledger,

        node_execution,
        requests,
    } = f;
    if !requests.is_empty() {
        retain_failure(
            "bootstrap unexpectedly contains RPCs",
            (root, raw, sources, node_executions, requests),
        );
    }
    let calls = Arc::new(Calls::default());
    let clock = Arc::new(ScenarioClock::default());
    let info_max_age = Duration::from_secs(60);
    let node = match WorkerNodeHost::from_started(
        root,
        node_execution_handles,
        task_ports,
        source_handles,
        make_factory(calls.clone()),
        NodeExecutionHostConfig {
            core: NodeExecutionConfig {
                client_timeout: std::time::Duration::from_secs(30),
                info_max_age,
                metric_publish_interval: Duration::from_millis(100),
            },
            policy,
            storage,
        },
        NodeActorIds::new(NonZeroU64::new(4).unwrap()),
        clock.clone(),
        crate::WorkerServingState::Running,
    ) {
        Ok(node) => Arc::new(node),
        Err(original) => retain_failure(
            "Node composition",
            (raw, sources, node_executions, task_resources, original),
        ),
    };
    let pollers = match node.start_pollers(workers) {
        Ok(pool) => pool,
        Err(original) => retain_failure(
            "Common poller startup",
            (
                node,
                raw,
                sources,
                node_executions,
                task_resources,
                original,
            ),
        ),
    };
    let scene = Scenario {
        node,
        pollers,
        sources,
        node_executions,
        runtime,
        ledger,
        clock,
        calls,
        task_resources: Some(task_resources),
        diagnostic_task: Mutex::new(None),
    };
    StartedScenario {
        scene,
        raw,
        getters,
        source_drops,
        node_execution,
    }
}

struct StartedScenario<T> {
    scene: Scenario<T>,
    raw: NodeExecutionCreationHeader,
    getters: Arc<AtomicUsize>,
    source_drops: Arc<AtomicUsize>,
    node_execution: NodeExecutionRef,
}

pub(super) fn run_node_lifecycle_with_task<T: Send + 'static>(
    workers: usize,
    close: NodeClose,
    task_geometry: ReservationResources,
    start_task_ports: impl FnOnce(
        &mut ProcessControlOwner,
    ) -> Result<(TaskIoPorts, T), Box<dyn std::any::Any + Send>>,
    exercise_task: impl FnOnce(
        &Scenario<T>,
        NodeExecutionRef,
        &mut T,
    ) -> Result<Option<HeldTaskDelivery>, Box<dyn std::any::Any + Send>>,
    shutdown_task_ports: impl FnOnce(T) -> Result<(), Box<dyn std::any::Any + Send>>,
) {
    let close_kind = match &close {
        NodeClose::Release => "Release",
        NodeClose::AlreadyReleased => "AlreadyReleased",
        NodeClose::Abort => "AbortQueryFailed",
        NodeClose::AbortWithAbandonedCause => "AbortAbandoned",
        NodeClose::ClientTimeout => "LocalAbandonment",
    };
    eprintln!(
        "actual Node branch begin: workers={workers}, close={close_kind}, task_enabled={}",
        !task_geometry.is_empty(),
    );
    let empty = task_geometry.is_empty();
    let StartedScenario {
        mut scene,
        raw,
        getters,
        source_drops,
        node_execution,
    } = start_scenario(workers, 2, task_geometry, start_task_ports, |calls| {
        Arc::new(Factory(calls))
    });
    let info_max_age = Duration::from_secs(60);
    let deadline = MonotonicInstant::from_origin(Duration::from_secs(100));
    let mut establish = match scene.node.submit_establish(
        ActorId::new(2).unwrap(),
        operation(),
        deadline,
        raw,
        PayloadId(1),
    ) {
        Ok(handle) => handle,
        Err(original) => scene.fail("Establish submission", original),
    };
    let Some(delivery) = wait_delivery(&mut establish) else {
        scene.fail("Establish delivery timeout", establish);
    };
    if !matches!(
        delivery.body(),
        DirectoryDecision::Reply(ControlReplyBody::NodeExecution(ack))
            if ack.outcome == OperationOutcome::Accepted
                && ack.receipt.node_execution() == node_execution

    ) || delivery.request() != establish.request()
    {
        scene.fail("Establish original accepted reply", (delivery, establish));
    }
    drop(delivery);
    drop(establish);
    if !wait_until(|| {
        scene
            .node
            .route(node_execution)
            .is_some_and(|route| route.read().state == NodeExecutionState::Active)
    }) {
        scene.fail("actual Active route publication timeout", ());
    }
    if !wait_until(|| scene.node.registered_requests_for_test() as u64 == 0) {
        scene.fail("original Root RPC retirement timeout", ());
    }
    let mut task_resources = scene
        .task_resources
        .take()
        .expect("same original Task pools");
    let held_task_delivery = match exercise_task(&scene, node_execution, &mut task_resources) {
        Ok(original) => original,
        Err(original) => scene.fail("actual Task lifecycle", (task_resources, original)),
    };
    // This count follows the real retained delivery, never a synthetic switch.
    let held_requests = u64::from(held_task_delivery.is_some());
    if let Some((delivery, request)) = &held_task_delivery {
        assert_eq!(delivery.request().operation, request.operation);
        assert_eq!(delivery.request().deadline, request.deadline);
    }
    scene.task_resources = Some(task_resources);
    match close {
        NodeClose::AlreadyReleased => {}
        NodeClose::Release => {
            if empty {
                // The FE may still wait for a different BE. A local
                // termination deadline starts only when Release is accepted.
                let activity = scene.node.local_activity();
                assert_eq!(activity.waiting_deadlines(), 0);
                scene.advance_past_local_timeout();
                assert_eq!(activity.waiting_deadlines(), 0);
                assert_eq!(
                    activity.detached_count(
                        novarocks_execution::runtime::termination::WorkKind::NodeExecution
                    ),
                    0
                );
            }
            let release_operation = operation_number(14);
            let mut release = match scene.node.submit_node_execution(
                node_execution,
                ActorId::new(3).unwrap(),
                release_operation,
                deadline,
                NodeExecutionCommand::Release,
            ) {
                Ok(handle) => handle,
                Err(original) => scene.fail("Release submission", original),
            };
            let Some(delivery) = wait_delivery(&mut release) else {
                scene.fail("Release delivery timeout", release)
            };
            if delivery.request() != release.request() {
                scene.fail("Release original request identity", (delivery, release));
            }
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
                _ => {
                    eprintln!("actual Release refusal: {:?}", delivery.body());
                    scene.fail("actual released reply", (delivery, release));
                }
            };
            drop(delivery);
            drop(release);
            if !wait_until(|| scene.node.registered_requests_for_test() as u64 == held_requests) {
                scene.fail("Release original R retirement timeout", ());
            }
        }
        NodeClose::Abort | NodeClose::AbortWithAbandonedCause => {
            // An unread Root cannot be released as if it were acknowledged.
            // The client explicitly cancels this NodeExecution through its real RPC.
            let cause = if matches!(close, NodeClose::AbortWithAbandonedCause) {
                novarocks_execution_types::AbortCause::Abandoned
            } else {
                novarocks_execution_types::AbortCause::QueryFailed
            };
            let mut abort = match scene.node.submit_node_execution(
                node_execution,
                ActorId::new(3).unwrap(),
                operation_number(15),
                deadline,
                NodeExecutionCommand::Abort { cause },
            ) {
                Ok(handle) => handle,
                Err(original) => scene.fail("Abort submission", original),
            };
            let Some(delivery) = wait_delivery(&mut abort) else {
                scene.fail("Abort delivery timeout", abort);
            };
            if !matches!(
                delivery.body(),
                NodeExecutionReplyBody::NodeExecution(ack) if ack.outcome == OperationOutcome::Accepted
            ) || delivery.request() != abort.request()
            {
                eprintln!("actual Abort refusal: {:?}", delivery.body());
                scene.fail("actual Abort reply", (delivery, abort));
            }
            drop(delivery);
            drop(abort);
            if !wait_until(|| scene.node.registered_requests_for_test() as u64 == held_requests) {
                scene.fail("Abort original R retirement timeout", ());
            }
        }
        NodeClose::ClientTimeout => {
            let timeout = scene.node.local_activity().termination().timeout();
            assert_eq!(
                scene.clock.now(),
                Tick(CLIENT_TIMEOUT_AT.0 + u64::try_from(timeout.as_nanos()).unwrap() + 1)
            );
        }
    }
    let retirement_tick = scene.clock.now();
    // Observe the retained route independently from the first-close horizon.
    if !wait_until(|| {
        scene
            .node
            .route(node_execution)
            .is_some_and(|route| route.read().state == NodeExecutionState::TerminalRetained)
    }) {
        scene.fail("actual retained route publication timeout", ());
    }
    if !wait_until(|| {
        scene
            .node
            .try_execution_quiescence_snapshot()
            .is_some_and(|snapshot| {
                snapshot.active_tasks == 0
                    && snapshot.preparing_tasks == 0
                    && snapshot.preparing_bytes == 0
                    && snapshot.requests == held_requests
            })
    }) {
        scene.fail(
            "actual execution custody did not retire before advancing the original clock",
            held_task_delivery,
        );
    }
    if let Some((delivery, request)) = held_task_delivery {
        let mut held_snapshot = None;
        if !wait_until(|| {
            scene
                .node
                .original_task_request_for_test(node_execution, request.author)
                .is_some_and(|(actual, task, attached, scope_present)| {
                    actual == request
                        && Some((node_execution, task)) == *scene.diagnostic_task.lock().unwrap()
                        && !attached
                        && !scope_present
                })
                && scene
                    .node
                    .try_execution_quiescence_snapshot()
                    .is_some_and(|snapshot| {
                        if snapshot.active_tasks == 0
                            && snapshot.preparing_tasks == 0
                            && snapshot.preparing_bytes == 0
                            && snapshot.requests == 1
                        {
                            held_snapshot = Some(snapshot);
                            true
                        } else {
                            false
                        }
                    })
        }) {
            scene.fail(
                "same held Task R outlives actual Task/NodeExecution execution custody",
                (delivery, request),
            );
        }
        assert_eq!(delivery.request().operation, request.operation);
        assert_eq!(delivery.request().deadline, request.deadline);
        assert_eq!(scene.node.registered_requests_for_test() as u64, 1);
        // Keep the actual successful nonblocking observation from this wait.
        // A later try-lock miss supplies no different lifecycle fact.
        let held_snapshot = held_snapshot.expect("the same retained R inventory is observable");
        assert!(
            held_snapshot.node_executions_with_execution_custody >= 1,
            "this diagnostic inventory still counts the actual live R"
        );
        eprintln!(
            "same original GetFinalInfo delivery held after actual Scope removal: request={request:?}, inventory={held_snapshot:?}"
        );
        drop(delivery);
        if !wait_until(|| {
            scene.node.registered_requests_for_test() as u64 == 0
                && scene
                    .node
                    .try_execution_quiescence_snapshot()
                    .is_some_and(|snapshot| {
                        snapshot.node_executions_with_execution_custody == 0
                            && snapshot.requests == 0
                    })
                && scene
                    .node
                    .original_task_request_for_test(node_execution, request.author)
                    .is_none()
        }) {
            scene.fail(
                "the same held GetFinalInfo R did not actually retire",
                request,
            );
        }
    }
    let activity = scene.node.local_activity();
    assert!(wait_until(|| !activity.has_active_local_work()));
    assert_eq!(
        activity.detached_count(novarocks_execution::runtime::termination::WorkKind::Task),
        0
    );
    assert_eq!(
        activity.detached_count(novarocks_execution::runtime::termination::WorkKind::NodeExecution),
        0
    );
    // Production captured retired_at while the deterministic clock held the
    // closing tick, after actual Scope and parent-link removal.
    assert_eq!(scene.clock.now(), retirement_tick);
    let horizon_nanos = u64::try_from(info_max_age.as_nanos())
        .expect("the frozen original request horizon fits the clock");
    let expiry = retirement_tick
        .0
        .checked_add(horizon_nanos)
        .and_then(|deadline| deadline.checked_add(1))
        .expect("the original request horizon has a representable due tick");
    scene.clock.0.store(expiry, Ordering::SeqCst);
    scene.runtime.notify_pollers();
    if !wait_until(|| {
        scene.node.route(node_execution).is_none()
            && scene.node.registered_requests_for_test() as u64 == 0
    }) {
        scene.fail("H/child/parent actual retirement timeout", ());
    }
    if scene.calls.factories.load(Ordering::SeqCst) != 1
        || scene.calls.materializations.load(Ordering::SeqCst) != 1
        || scene.calls.releases.load(Ordering::SeqCst) != 1
        || scene.calls.instance_drops.load(Ordering::SeqCst) != 1
        || scene.calls.on_host.load(Ordering::SeqCst) != 4
        || getters.load(Ordering::SeqCst) != 3
        || source_drops.load(Ordering::SeqCst) != 4
    {
        scene.fail(
            "actual I/O and original source destructor counts",
            (getters, source_drops),
        );
    }
    if let Err(original) = scene.node.begin_drain() {
        scene.fail("Node begin_drain", original);
    }
    // This fixture exposes no RPC listener. Match the production role's
    // explicit ingress-close confirmation before waiting for Root retirement.
    if let Err(original) = scene.node.confirm_ingress_closed() {
        scene.fail("Node actual ingress close", original);
    }
    if !wait_until(|| scene.runtime.is_empty() && scene.ledger.is_empty()) {
        scene.fail("Root actual metadata and Scope drain timeout", ());
    }
    // A repeated physical-close observation must stay idempotent after the
    // same Root has retired; it cannot enqueue another wake to that old actor.
    if let Err(original) = scene.node.confirm_ingress_closed() {
        scene.fail(
            "Node repeated ingress close after actual Root retirement",
            original,
        );
    }
    assert!(scene.runtime.is_empty());
    assert!(scene.ledger.is_empty());
    finish_scene(scene, workers, close_kind, shutdown_task_ports);
}

fn finish_scene<T: Send + 'static>(
    scene: Scenario<T>,
    workers: usize,
    close_kind: &str,
    shutdown_task_ports: impl FnOnce(T) -> Result<(), Box<dyn std::any::Any + Send>>,
) {
    let completed_task = *scene.diagnostic_task.lock().unwrap();
    let Scenario {
        node,
        pollers,
        sources,
        node_executions,
        runtime,
        ledger,
        task_resources,
        ..
    } = scene;
    let task_resources = task_resources.expect("same original Task pools");
    if let Err(original) = pollers.shutdown() {
        retain_failure(
            "Common physical joins",
            (
                node,
                original,
                sources,
                node_executions,
                runtime,
                ledger,
                task_resources,
            ),
        );
    }
    if let Err(original) = node_executions.shutdown() {
        retain_failure(
            "NodeExecution physical joins",
            (node, original, sources, runtime, ledger, task_resources),
        );
    }
    if let Err(original) = sources.shutdown() {
        retain_failure(
            "source physical joins",
            (node, original, runtime, ledger, task_resources),
        );
    }
    if let Err(original) = shutdown_task_ports(task_resources) {
        retain_failure("Task physical shutdown", (node, original, runtime, ledger));
    }
    drop(node);
    assert!(runtime.is_empty());
    assert!(ledger.is_empty());
    eprintln!(
        "actual Node branch joined: workers={workers}, close={close_kind}, had_task={}, task={:?}, runtime_empty=true, ledger_empty=true",
        completed_task.is_some(),
        completed_task.map(|(_, task)| task),
    );
}

// An empty NodeExecution still requires the actual execution-host close boundary.
// Reuse the existing compiled host and joined pools; no Task is submitted.
type ColdNotificationPool = super::node_task_flow::TaskResources;
fn start_cold_notifications(
    root: &mut ProcessControlOwner,
) -> Result<(TaskIoPorts, ColdNotificationPool), Box<dyn std::any::Any + Send>> {
    super::node_task_flow::start_tasks(root)
}
fn shutdown_cold_notifications(
    original: ColdNotificationPool,
) -> Result<(), Box<dyn std::any::Any + Send>> {
    super::node_task_flow::shutdown(original)
}

#[test]
fn real_node_execution_lifecycle_runs_on_one_and_two_common_pollers() {
    for workers in [1, 2] {
        run_node_lifecycle_with_task(
            workers,
            NodeClose::Release,
            ReservationResources::default(),
            start_cold_notifications,
            |_, _, _| Ok(None),
            shutdown_cold_notifications,
        );
    }
}

use crate::control_runtime::request_endpoint::RequestBinding;
