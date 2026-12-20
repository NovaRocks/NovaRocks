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

// Inspect original host registrations and actual handoff and exit custody.
use super::*;
use crate::control_runtime::actor::{CoordinatorClock, CoordinatorInput, TestActor};
use novarocks_control_runtime::{actor::ActorStep, actor_turn::PollerPool};
use novarocks_control_runtime_core::{
    capacity::ResourceVector,
    identity::{ActorId, Generation},
    mailbox::{InputClass, InputEnvelope},
};
use novarocks_coordination_types::{MonotonicClock, MonotonicInstant};
use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};
use tokio::sync::oneshot;

#[test]
fn local_fences_wait_for_their_own_handoffs_even_when_publications_complete_out_of_order() {
    use novarocks_attempt::effect::{AttemptEffect, EffectBody, EffectClass, Publication};
    use novarocks_coordination_types::{AttemptActionId, CounterObservation};
    let effect = |id, body| {
        super::super::transport_withdrawal::AttemptEffectEnvelope::new(AttemptEffect {
            id: AttemptActionId::new(std::num::NonZeroU64::new(id).unwrap()),
            class: if matches!(body, EffectBody::Publish(_)) {
                EffectClass::Publication
            } else {
                EffectClass::Cleanup
            },
            body,
        })
    };
    let counter = |id| {
        effect(
            id,
            EffectBody::Publish(Publication::Counter(CounterObservation::Expected(
                Arc::from([]),
            ))),
        )
    };
    let first = counter(1);
    let prepare = effect(2, EffectBody::PrepareLocalConvergence);
    let stopped = counter(3);
    let close = effect(4, EffectBody::CloseObservations);
    let late = counter(5);
    let mut handoffs = LocalSourceHandoffs::default();
    for item in [&first, &prepare, &stopped, &close, &late] {
        handoffs.index(item);
    }
    handoffs.handed_off(&CoordinatorEffect::Attempt(late));
    assert!(!handoffs.ready(false));
    assert!(!handoffs.ready(true));
    handoffs.handed_off(&CoordinatorEffect::Attempt(first));
    assert!(handoffs.ready(false));
    assert!(!handoffs.ready(true));
    handoffs.handed_off(&CoordinatorEffect::Attempt(stopped));
    assert!(handoffs.ready(true));
}

#[test]
fn attempt_lane_keeps_withdrawal_and_unrelated_sends_independent() {
    use novarocks_attempt::{
        config::DispatchLane,
        effect::{AttemptEffect, DispatchBatch, EffectBody, EffectClass},
    };
    use novarocks_coordination_types::AttemptActionId;
    use std::num::NonZeroU64;

    let policy = CoordinatorLanePolicy::attempt();
    let id = NonZeroU64::new(1).unwrap();
    let effect = |body| {
        CoordinatorEffect::Attempt(
            super::super::transport_withdrawal::AttemptEffectEnvelope::new(AttemptEffect {
                id: AttemptActionId::new(id),
                class: EffectClass::Business,
                body,
            }),
        )
    };
    let send = |backend, lane, control_progress| {
        effect(EffectBody::SendBatch {
            batch: DispatchBatch {
                backend,
                lane,
                control_progress,
                operations: Box::new([]),
                deadline: MonotonicInstant::from_origin(std::time::Duration::from_secs(2)),
            },
        })
    };
    let first = novarocks_cluster_types::testkit::worker_process_id();
    let other = novarocks_cluster_types::testkit::worker_process_id();
    let classify = |target, lane, control| policy.classify(&send(target, lane, control));
    let create = classify(first, DispatchLane::Ordinary, false);
    assert!(matches!(create, Some((_, EffectRelease::Completed))));
    assert_eq!(create, classify(first, DispatchLane::Ordinary, false));
    assert_ne!(create, classify(other, DispatchLane::Ordinary, false));
    assert_ne!(create, classify(first, DispatchLane::Control, true));
    assert!(
        policy
            .classify(&effect(EffectBody::Withdraw {
                effect: AttemptActionId::new(id),
            }))
            .is_none()
    );
}

#[derive(Debug)]
struct TestClock(Instant);
impl MonotonicClock for TestClock {
    fn now(&self) -> MonotonicInstant {
        MonotonicInstant::from_origin(self.0.elapsed())
    }
}
struct CounterActor {
    inside: Arc<AtomicUsize>,
    calls: Arc<AtomicUsize>,
    expected: usize,
    finished: Option<oneshot::Sender<()>>,
}
impl TestActor for CounterActor {
    fn handle(
        &mut self,
        _: Tick,
        _: InputEnvelope,
        input: CoordinatorInput,
        _: &mut ActorStep<'_, CoordinatorEffect>,
    ) {
        if !matches!(input, CoordinatorInput::Test(_)) {
            return;
        }
        assert_eq!(
            self.inside.fetch_add(1, Ordering::SeqCst),
            0,
            "the original actor has only one active poller"
        );
        std::thread::yield_now();
        let complete = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        assert_eq!(self.inside.fetch_sub(1, Ordering::SeqCst), 1);
        if complete == self.expected
            && let Some(finished) = self.finished.take()
        {
            let _ = finished.send(());
        }
    }
}
/// This actor emits no effects and owns no external work. Its Source only
/// retires actual committed metadata inputs and the actual actor slot.
struct MetadataSource {
    scope: ScopeHandle,
    closing: bool,
    retire_batches: bool,
    local_exited: Option<Arc<AtomicBool>>,
}
impl EffectSource for MetadataSource {
    fn prepay_result(
        &mut self,
        _: &CoordinatorEffect,
    ) -> Option<CausalInputObligation<CoordinatorActor>> {
        unreachable!("this metadata actor has no effect bodies")
    }
    fn bind_job(
        &mut self,
        _: &ActorRuntime<CoordinatorActor>,
        _: &ActorHostTurn<CoordinatorActor>,
        _: &EffectTicket<CoordinatorEffect>,
        _: CausalInputObligation<CoordinatorActor>,
    ) -> PreparedEffectJob {
        unreachable!("this metadata actor has no executor Work")
    }
    fn return_unclaimed_result(&mut self, _: CausalInputObligation<CoordinatorActor>) {
        unreachable!("no result role was issued")
    }
    fn core_consumed(&mut self, _: &[InputId]) {}
    fn owner_failed_pending(&mut self, _: PendingHandoff) {
        unreachable!("no handoff was prepared")
    }
    fn close_external(&mut self) {
        self.closing = true;
        self.scope.close_external().unwrap();
    }
    fn result_admission_closed(&self) -> bool {
        self.closing
    }
    fn local_convergence_exited(&self) -> bool {
        self.local_exited
            .as_ref()
            .is_some_and(|exited| exited.load(Ordering::Acquire))
    }
    fn progress_retirement(
        &mut self,
        runtime: &ActorRuntime<CoordinatorActor>,
        turn: &ActorHostTurn<CoordinatorActor>,
        _: Tick,
        budget: usize,
    ) -> SourceProgress {
        let actor = turn.registration().actor();
        let batches = if self.retire_batches {
            runtime.committed_batches(actor, None, budget).unwrap()
        } else {
            Vec::new()
        };
        for (_, input) in &batches {
            runtime.retire_input(actor, *input).unwrap();
        }
        let more = self.retire_batches
            && !runtime
                .committed_batches(actor, None, 1)
                .unwrap()
                .is_empty();
        let retired = self.closing
            && runtime.snapshot(actor).unwrap().inputs == 0
            && self.scope.join_ready().unwrap();
        SourceProgress {
            units: batches.len(),
            progressed: !batches.is_empty(),
            more,
            retired,
        }
    }
}
struct NoExecutor;
impl EffectExecutor for NoExecutor {
    fn handoff(&self, _: PreparedEffectJob) -> Result<(), PreparedEffectJob> {
        unreachable!("no effect ticket exists")
    }
}

#[tokio::test]
async fn registered_exit_reaches_original_slot_before_notification_and_survives_refusal() {
    use std::{
        future::Future,
        panic::{AssertUnwindSafe, catch_unwind},
        task::{Context, Wake, Waker},
    };
    struct Idle;
    impl TestActor for Idle {
        fn handle(
            &mut self,
            _: Tick,
            _: InputEnvelope,
            _: CoordinatorInput,
            _: &mut ActorStep<'_, CoordinatorEffect>,
        ) {
            unreachable!("the original metadata actor has no inputs");
        }
    }
    struct NotificationPanic;
    impl Wake for NotificationPanic {
        fn wake(self: Arc<Self>) {
            panic!("original registration notification panic");
        }
        fn wake_by_ref(self: &Arc<Self>) {
            panic!("original registration notification panic");
        }
    }
    let ledger = RuntimeLedger::new(ResourceVector::default());
    let scope = ledger
        .open_scope_next(None, Generation::new(1).unwrap())
        .unwrap();
    let runtime = ActorRuntime::new();
    let config = ActorConfig {
        mailbox: [1; 4],
        max_batches: 1,
        max_effects_per_step: 1,
        max_dependencies_per_effect: 0,
        turn_budget: 8,
        max_step_work: 1,
    };
    let registration = runtime
        .register_bound(
            ActorId::new(1).unwrap(),
            scope.clone(),
            CoordinatorActor::Test(Box::new(Idle)),
            config,
        )
        .unwrap_or_else(|_| panic!("same original metadata actor"));
    let host = HostRegistry::new(
        runtime.clone(),
        ledger.clone(),
        Arc::new(CoordinatorHostObservations::new(Arc::new(
            novarocks_control_runtime::actor_turn::ProcessClock::default(),
        ))),
    );
    let binding = || HostBinding {
        scope: scope.clone(),
        registration: registration.clone(),
        kind: CoordinatorActorKind::Test,
        config,
        policy: CoordinatorLanePolicy { lane: |_| None },
        source: Box::new(MetadataSource {
            scope: scope.clone(),
            closing: false,
            retire_batches: false,
            local_exited: None,
        }),
        executor: Arc::new(NoExecutor),
        transport: None,
        ordered_observations: None,
        startup: None,
        membership: None,
        local_exit: None,
    };
    let mut notification = Box::pin(host.changed.notified());
    let wake = Waker::from(Arc::new(NotificationPanic));
    assert!(
        notification
            .as_mut()
            .poll(&mut Context::from_waker(&wake))
            .is_pending()
    );
    let mut original = None;
    let mut funding = None;
    // Only this test catches the injected observer panic. Production keeps
    // its original notification/fatal boundaries; no recovery catch is added.
    let result = catch_unwind(AssertUnwindSafe(|| {
        host.register_with_funding_in(binding(), &mut funding, &mut original)
    }));
    let payload = match result {
        Err(payload) => payload,
        Ok(_) => panic!("the original wake must panic"),
    };
    assert_eq!(
        payload.downcast_ref::<&str>(),
        Some(&"original registration notification panic")
    );
    drop(payload);
    drop(notification);
    assert!(original.as_ref().unwrap().matches(&registration));
    assert!(!host.is_empty() && runtime.snapshot(registration.actor()).is_ok());
    let refused_binding = binding();
    let address = refused_binding.source.as_ref() as *const dyn EffectSource as *const () as usize;
    let refusal = match host.register_with_funding_in(refused_binding, &mut funding, &mut original)
    {
        Err(refusal) => refusal,
        Ok(()) => panic!("an occupied original slot must refuse"),
    };
    assert_eq!(
        refusal.reason,
        "original HostExit receiving slot is already occupied"
    );
    assert_eq!(
        refusal.binding.source.as_ref() as *const dyn EffectSource as *const () as usize,
        address
    );
    assert!(original.as_ref().unwrap().matches(&registration));
    drop(refusal);
    let mut exit = original.take().unwrap();
    exit.request_close().unwrap();
    while let Some(turn) = runtime.claim_host_actor() {
        host.drive(Tick(1), turn);
    }
    exit.wait().await.unwrap();
    assert!(host.is_empty() && runtime.is_empty() && ledger.is_empty());
}

#[tokio::test]
async fn attempt_host_returns_its_builtin_timer_credit_after_each_committed_tick() {
    struct TimerProbe(u64);
    impl TestActor for TimerProbe {
        fn handle(
            &mut self,
            now: Tick,
            envelope: InputEnvelope,
            input: CoordinatorInput,
            _: &mut ActorStep<'_, CoordinatorEffect>,
        ) {
            self.0 += 1;
            assert_eq!(now, Tick(self.0));
            assert_eq!(envelope.class, InputClass::Timer);
            assert!(matches!(input, CoordinatorInput::Timer));
        }

        fn next_deadline(&self) -> Option<Tick> {
            Some(Tick(self.0 + 1))
        }
    }

    let ledger = RuntimeLedger::new(ResourceVector::default());
    let scope = ledger
        .open_scope_next(None, Generation::new(1).unwrap())
        .unwrap();
    let runtime = ActorRuntime::new();
    let actor = ActorId::new(1).unwrap();
    let config = ActorConfig {
        mailbox: [1; 4],
        max_batches: 1,
        max_effects_per_step: 1,
        max_dependencies_per_effect: 0,
        turn_budget: 8,
        max_step_work: 1,
    };
    let registration = runtime
        .register_bound(
            actor,
            scope.clone(),
            CoordinatorActor::Test(Box::new(TimerProbe(0))),
            config,
        )
        .unwrap_or_else(|(error, _)| panic!("original timer actor: {error:?}"));
    let host = HostRegistry::new(
        runtime.clone(),
        ledger.clone(),
        Arc::new(CoordinatorHostObservations::new(Arc::new(
            novarocks_control_runtime::actor_turn::ProcessClock::default(),
        ))),
    );
    let mut exit = host
        .register(HostBinding {
            scope: scope.clone(),
            registration,
            kind: CoordinatorActorKind::Attempt,
            config,
            policy: CoordinatorLanePolicy::attempt(),
            source: Box::new(MetadataSource {
                scope,
                closing: false,
                retire_batches: false,
                local_exited: None,
            }),
            executor: Arc::new(NoExecutor),
            transport: None,
            ordered_observations: None,
            startup: None,
            membership: None,
            local_exit: None,
        })
        .unwrap_or_else(|_| panic!("install original timer host"));
    let drive = |now| {
        while let Some(turn) = runtime.claim_host_actor() {
            host.drive(now, turn);
        }
    };
    for now in [Tick(1), Tick(2)] {
        assert_eq!(runtime.advance_time(now, 1).unwrap(), 1);
        assert!(runtime.poll_one(now).unwrap());
        assert!(runtime.pending_timer_input(actor).unwrap().is_some());
        drive(now);
        assert!(runtime.pending_timer_input(actor).unwrap().is_none());
    }
    exit.request_close().unwrap();
    drive(Tick(2));
    exit.wait().await.unwrap();
    assert_eq!(runtime.advance_time(Tick(3), 1).unwrap(), 0);
    assert!(host.is_empty() && runtime.is_empty() && ledger.is_empty());
}

#[tokio::test]
async fn installed_host_drives_startup_through_original_input_retirement() {
    drive_startup(false).await;
}

#[tokio::test]
async fn startup_close_notifies_the_caller_while_retaining_its_queued_input() {
    drive_startup(true).await;
}

async fn drive_startup(close_before_bootstrap: bool) {
    use crate::task_execution::host::startup::{AttemptStartupSource, StartupInput};

    struct StartupProbe(Arc<Mutex<Vec<StartupInput>>>);
    impl TestActor for StartupProbe {
        fn handle(
            &mut self,
            _: Tick,
            envelope: InputEnvelope,
            input: CoordinatorInput,
            _: &mut ActorStep<'_, CoordinatorEffect>,
        ) {
            let CoordinatorInput::AttemptStartup(input) = input else {
                panic!("the installed host supplies only its original startup inputs");
            };
            assert_eq!(envelope.class, InputClass::Lifecycle);
            self.0.lock().unwrap().push(input);
        }
    }

    let clock = Arc::new(CoordinatorClock(Arc::new(TestClock(Instant::now()))));
    let ledger = RuntimeLedger::new(ResourceVector::default());
    let scope = ledger
        .open_scope_next(None, Generation::new(1).unwrap())
        .unwrap();
    let runtime = ActorRuntime::new();
    let host = HostRegistry::new(
        runtime.clone(),
        ledger.clone(),
        Arc::new(CoordinatorHostObservations::new(clock)),
    );
    let actor = ActorId::new(1).unwrap();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let config = ActorConfig {
        mailbox: [1; 4],
        max_batches: 1,
        max_effects_per_step: 1,
        max_dependencies_per_effect: 0,
        turn_budget: 8,
        max_step_work: 1,
    };
    let registration = runtime
        .register_bound(
            actor,
            scope.clone(),
            CoordinatorActor::Test(Box::new(StartupProbe(observed.clone()))),
            config,
        )
        .unwrap_or_else(|(error, _)| panic!("original runtime actor registration: {error:?}"));
    let position = runtime
        .reserve_input(actor, actor, InputClass::Lifecycle)
        .unwrap()
        .into_standing_input()
        .unwrap();
    let (source, mut startup) = AttemptStartupSource::new(registration.clone(), position);
    assert!(runtime.claim_host_actor().is_none());
    assert!(!startup.ready_for(&registration));

    // Publication belongs to the final port pair; the old route publisher
    // and capacity epoch no longer exist. This startup witness cannot
    // claim protocol readiness before the same paid inputs are consumed
    // and actually retired.
    let assert_not_ready = |startup: &crate::task_execution::host::startup::AttemptStartup| {
        assert!(startup.matches_registration(&registration));
        assert!(!startup.ready_for(&registration));
    };
    assert_not_ready(&startup);

    let mut exit = host
        .register(HostBinding {
            scope: scope.clone(),
            registration: registration.clone(),
            kind: CoordinatorActorKind::Test,
            config,
            policy: CoordinatorLanePolicy { lane: |_| None },
            source: Box::new(MetadataSource {
                scope,
                closing: false,
                retire_batches: false,
                local_exited: None,
            }),
            executor: Arc::new(NoExecutor),
            transport: None,
            ordered_observations: None,
            startup: Some(source),
            membership: None,
            local_exit: None,
        })
        .unwrap_or_else(|_| panic!("install original host startup"));
    for _ in 0..32 {
        runtime.notify_host_actor(&registration).unwrap();
        while let Some(turn) = runtime.claim_host_actor() {
            host.drive(Tick(1), turn);
        }
        assert!(!runtime.poll_one(Tick(1)).unwrap());
        assert!(observed.lock().unwrap().is_empty());
    }
    assert_eq!(runtime.snapshot(actor).unwrap().inputs, 0);
    assert!(startup.release_protocol(&runtime).is_err());
    startup.release_initialization(&runtime).unwrap();
    let drive_host = || {
        host.drive(
            Tick(1),
            runtime.claim_host_actor().expect("original host wake"),
        )
    };
    drive_host();
    if close_before_bootstrap {
        exit.request_close().unwrap();
        drive_host();
        assert_eq!(startup.wait_ready().await, Err(ActorTurnError::Closed));
        assert_eq!(runtime.snapshot(actor).unwrap().inputs, 1);
        assert!(!startup.ready_for(&registration));
        assert_not_ready(&startup);
        assert!(runtime.poll_one(Tick(1)).unwrap());
        drive_host(); // Index the already queued Bootstrap.
        drive_host(); // Retire its actual occurrence.
        drive_host(); // Close the role and retire the original host.
        exit.wait().await.unwrap();
        assert_eq!(*observed.lock().unwrap(), [StartupInput::Bootstrap]);
        assert!(host.is_empty() && runtime.is_empty() && ledger.is_empty());
        return;
    }
    assert!(runtime.poll_one(Tick(1)).unwrap());
    assert_eq!(*observed.lock().unwrap(), [StartupInput::Bootstrap]);
    assert!(!startup.ready_for(&registration));
    assert!(!runtime.poll_one(Tick(1)).unwrap());

    drive_host(); // Index Bootstrap.
    drive_host(); // Retire Bootstrap.
    startup.wait_initialized().await.unwrap();
    assert!(startup.initialized_for(&registration));
    drive_host(); // Initialization cannot release protocol business.
    for _ in 0..32 {
        runtime.notify_host_actor(&registration).unwrap();
        drive_host();
        assert!(!runtime.poll_one(Tick(1)).unwrap());
        assert_eq!(*observed.lock().unwrap(), [StartupInput::Bootstrap]);
    }
    assert!(runtime.claim_host_actor().is_none());
    startup.release_protocol(&runtime).unwrap();
    drive_host(); // Fill StartProtocol in the same paid position.
    assert!(runtime.poll_one(Tick(1)).unwrap());
    assert_eq!(
        *observed.lock().unwrap(),
        [StartupInput::Bootstrap, StartupInput::StartProtocol]
    );
    assert!(!startup.ready_for(&registration));
    assert_not_ready(&startup);
    {
        let wait = startup.wait_ready();
        tokio::pin!(wait);
        assert!(
            std::future::poll_fn(|cx| std::task::Poll::Ready(wait.as_mut().poll(cx).is_pending()))
                .await
        );
    }
    drive_host(); // Index StartProtocol.
    drive_host(); // Retire StartProtocol.
    assert_not_ready(&startup);
    drive_host(); // Return the original standing position.
    startup.wait_ready().await.unwrap();
    assert!(startup.ready_for(&registration));
    assert!(startup.matches_registration(&registration));
    assert!(
        runtime
            .standing_input_inventory(actor, None, 1)
            .unwrap()
            .is_empty()
    );

    exit.request_close().unwrap();
    drive_host();
    exit.wait().await.unwrap();
    assert!(host.is_empty() && runtime.is_empty() && ledger.is_empty());
}

#[tokio::test]
async fn installed_host_retires_owner_control_occurrences_before_reuse_or_close() {
    use crate::control_runtime::logical::adapter::{LogicalEffectEnvelope, LogicalHostEffect};
    use crate::task_execution::host::port::{
        control::{
            ControlBinding, ControlPositions, ControlReaderObligation, PortControlError,
            SourcePublishedSlot,
        },
        local_exit::LocalExitInputObligation,
        root_control::{RootControlBinding, RootControlRequests},
    };
    use novarocks_attempt::input::{AttemptInput, ExecutorFact};
    use novarocks_control_runtime::{
        completion::ReportSlot,
        header_readiness::HeaderReadyRegistration,
        obligation::{ReservationObligation, WorkObligation},
        reported_work::ReportedWork,
    };
    use novarocks_control_runtime_core::{
        capacity::ReservationResources,
        completion::ConsumerKind,
        effect::{EffectDescriptor, EffectKind, EffectState},
        identity::{ActionId, ConsumerId, ScopedWorkRef},
        owned_storage::OwnedSlotNeed,
        scope::{WorkAdmission, WorkKind},
    };
    use novarocks_coordination_types::{
        AttemptActivationIdentity, AttemptConvergenceMode, AttemptStopReason, ExecutionFailure,
        ExecutionFailureInput, ExecutionFailureSite, LogicalToAttempt, LogicalToAttemptBody,
        QueryFailureReason,
    };
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_execution_types::{SafeDetail, TaskIdentity, failure::FailureProjection};
    use novarocks_logical_execution::{
        LogicalActionId,
        effect::{LogicalEffect, LogicalEffectBody},
    };
    use std::{mem::ManuallyDrop, num::NonZeroU64};

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum Seen {
        Convergence(InputId, MonotonicInstant),
        Stop(InputId),
        Local(InputId),
    }
    struct Probe {
        lp: ActorId,
        ap: ActorId,
        activation: AttemptActivationIdentity,
        seen: Arc<Mutex<Vec<Seen>>>,
        stop: ExecutionFailure,
    }
    impl TestActor for Probe {
        fn handle(
            &mut self,
            _: Tick,
            envelope: InputEnvelope,
            input: CoordinatorInput,
            step: &mut ActorStep<'_, CoordinatorEffect>,
        ) {
            assert!(step.charge(1));
            let CoordinatorInput::Attempt(input) = input else {
                panic!("unexpected input to the original owner-control host");
            };
            if matches!(
                *input,
                AttemptInput::Executor(ExecutorFact::LocalConvergenceExited)
            ) {
                assert_eq!(envelope.class, InputClass::Lifecycle);
                assert_eq!(envelope.source, self.ap);
                self.seen.lock().unwrap().push(Seen::Local(envelope.input));
                return;
            }
            let AttemptInput::Port(input) = *input else {
                panic!("expected the same original passive owner command");
            };
            assert_eq!(envelope.class, InputClass::Control);
            assert_eq!(envelope.source, self.lp);
            assert_eq!(input.activation, self.activation);
            let observed = match input.body {
                LogicalToAttemptBody::BeginConvergence {
                    mode: AttemptConvergenceMode::Cleanup,
                    remote_deadline,
                    computation_ready: None,
                    retain_diagnostics: false,
                } => Seen::Convergence(envelope.input, remote_deadline),
                LogicalToAttemptBody::Stop {
                    reason: AttemptStopReason::Client,
                    failure,
                } => {
                    assert_eq!(failure, self.stop);
                    Seen::Stop(envelope.input)
                }
                other => panic!("unexpected original owner-control payload: {other:?}"),
            };
            self.seen.lock().unwrap().push(observed);
        }
    }
    struct Emitter {
        work: ScopedWorkRef,
        payer: novarocks_control_runtime_core::identity::ReservationId,
        messages: Arc<[LogicalToAttempt]>,
    }
    impl TestActor for Emitter {
        fn handle(
            &mut self,
            _: Tick,
            envelope: InputEnvelope,
            input: CoordinatorInput,
            step: &mut ActorStep<'_, CoordinatorEffect>,
        ) {
            assert!(step.charge(1));
            assert_eq!(envelope.class, InputClass::Control);
            let CoordinatorInput::Test(index) = input else {
                panic!("original LP trigger")
            };
            let message = self.messages[index as usize].clone();
            step.effect(
                EffectDescriptor {
                    id: ActionId::new(1).unwrap(),
                    work: self.work,
                    kind: EffectKind::Cleanup,
                    dependencies: vec![],
                },
                CoordinatorEffect::Logical(Arc::new(LogicalEffectEnvelope {
                    body: LogicalHostEffect::Protocol(Box::new(LogicalEffect {
                        action: LogicalActionId::new(NonZeroU64::new(index + 1).unwrap()),
                        body: LogicalEffectBody::AttemptPort(Box::new(message)),
                    })),
                    reservation: self.payer,
                })),
            )
            .unwrap();
        }
    }
    /// The same metadata-only AP Source owns the actual paid reader and
    /// the original AP role author. Neither flag supplies physical exit.
    struct ControlSource {
        runtime: ActorRuntime<CoordinatorActor>,
        registration: ActorRegistration,
        scope: ScopeHandle,
        publisher: SourcePublishedSlot,
        reader: Option<ControlReaderObligation>,
        pass_active: bool,
        more_observation: Arc<AtomicBool>,
        closing: bool,
        local_exited: Arc<AtomicBool>,
        work: Option<WorkObligation>,
        payer: Option<ReservationObligation>,
        body_returned: bool,
        readiness: HeaderReadyRegistration,
    }
    impl EffectSource for ControlSource {
        fn prepay_result(
            &mut self,
            _: &CoordinatorEffect,
        ) -> Option<CausalInputObligation<CoordinatorActor>> {
            unreachable!("metadata-only AP emits no executor work")
        }
        fn bind_job(
            &mut self,
            _: &ActorRuntime<CoordinatorActor>,
            _: &ActorHostTurn<CoordinatorActor>,
            _: &EffectTicket<CoordinatorEffect>,
            _: CausalInputObligation<CoordinatorActor>,
        ) -> PreparedEffectJob {
            unreachable!("no AP business job was issued")
        }
        fn return_unclaimed_result(&mut self, _: CausalInputObligation<CoordinatorActor>) {
            unreachable!("no original result role was borrowed")
        }
        fn owner_failed_pending(&mut self, _: PendingHandoff) {
            unreachable!("no original executor handoff was prepared")
        }
        fn core_consumed(&mut self, inputs: &[InputId]) {
            if !inputs.is_empty()
                && let Some(reader) = &mut self.reader
            {
                reader.index_committed(&self.runtime, inputs).unwrap();
                self.pass_active = true;
            }
        }
        fn close_external(&mut self) {
            if !self.closing {
                self.publisher.close_publication();
                self.scope.close_external().unwrap();
                self.closing = true;
            }
        }
        fn result_admission_closed(&self) -> bool {
            self.closing
        }
        fn local_convergence_exited(&self) -> bool {
            // This actor/Source has no foreign I/O, body or rich captures.
            // The test releases this existing no-issued-job observation.
            self.local_exited.load(Ordering::Acquire)
        }
        fn progress_retirement(
            &mut self,
            runtime: &ActorRuntime<CoordinatorActor>,
            turn: &ActorHostTurn<CoordinatorActor>,
            _: Tick,
            budget: usize,
        ) -> SourceProgress {
            let mut units = 0;
            let mut progressed = false;
            let mut close_visited = false;
            let mut author_visited = false;
            if let Some(reader) = &mut self.reader {
                if turn.was_notified() && !self.pass_active {
                    reader.begin_pass();
                    self.pass_active = true;
                }
                let progress = reader.progress_ordered(budget.min(5)).unwrap();
                units += progress.units;
                progressed |= progress.progressed;
                self.pass_active = progress.more;
            }
            self.more_observation
                .store(self.pass_active, Ordering::Release);
            if self.closing && self.reader.is_some() && units < budget {
                units += 1;
                close_visited = true;
                if self
                    .reader
                    .as_mut()
                    .unwrap()
                    .close_after_exit(runtime)
                    .unwrap()
                {
                    self.reader.take();
                    self.pass_active = false;
                    progressed = true;
                }
            }
            if self.closing && self.reader.is_none() && self.work.is_some() && units < budget {
                units += 1;
                author_visited = true;
                let work = self.work.as_mut().unwrap();
                if !self.body_returned {
                    work.body_exited().unwrap();
                    work.captures_exited().unwrap();
                    self.payer.as_mut().unwrap().finish().unwrap();
                    self.body_returned = true;
                    progressed = true;
                }
                let header = work.retirement_observer();
                if self.scope.reap_observed_header(&header).unwrap() {
                    self.readiness.cancel();
                    self.work.take();
                    self.payer.take();
                    progressed = true;
                } else {
                    self.readiness
                        .arm(runtime, &self.registration, &header)
                        .unwrap();
                }
            }
            let retired = self.closing
                && self.reader.is_none()
                && self.work.is_none()
                && runtime.snapshot(self.registration.actor()).unwrap().inputs == 0
                && self.scope.join_ready().unwrap();
            SourceProgress {
                units,
                progressed,
                more: self.pass_active
                    || (self.closing && self.reader.is_some() && !close_visited)
                    || (self.closing
                        && self.reader.is_none()
                        && self.work.is_some()
                        && !author_visited),
                retired,
            }
        }
    }
    fn reserve_author(
        scope: &ScopeHandle,
        inputs: usize,
    ) -> (WorkObligation, ReservationObligation) {
        let (mut work, payer) = scope
            .reserve_next(
                Generation::new(1).unwrap(),
                ReservationResources::new(
                    ResourceVector::default(),
                    OwnedSlotNeed {
                        work_headers: 1,
                        inputs,
                        ..Default::default()
                    },
                ),
                WorkKind::Settlement,
                WorkAdmission::External,
            )
            .unwrap()
            .bind(WorkKind::Settlement)
            .unwrap();
        work.start().unwrap();
        (work, payer)
    }
    let epoch = Generation::new(1).unwrap();
    let ledger = RuntimeLedger::new(ResourceVector::default());
    let scope = ledger.open_scope_next(None, epoch).unwrap();
    let lp_scope = ledger.open_scope_next(None, epoch).unwrap();
    let runtime = ActorRuntime::new();
    let host = ManuallyDrop::new(HostRegistry::new(
        runtime.clone(),
        ledger.clone(),
        Arc::new(CoordinatorHostObservations::new(Arc::new(
            CoordinatorClock(Arc::new(TestClock(Instant::now()))),
        ))),
    ));
    let actor = ActorId::new(1).unwrap();
    let lp_id = ActorId::new(11).unwrap();
    let activation = AttemptActivationIdentity::from_parts(
        1,
        QueryExecutionId::new(QueryId::new(1, 1), AttemptId::new(1).unwrap()).unwrap(),
        1,
    );
    let at = |seconds| MonotonicInstant::from_origin(Duration::from_secs(seconds));
    let begin = |deadline| LogicalToAttempt {
        activation,
        body: LogicalToAttemptBody::BeginConvergence {
            mode: AttemptConvergenceMode::Cleanup,
            remote_deadline: deadline,
            computation_ready: None,
            retain_diagnostics: false,
        },
    };
    let original_stop = ExecutionFailure::from_input(ExecutionFailureInput::new(
        QueryFailureReason::Cancelled.failure_fact(),
        SafeDetail::truncating("same original client cancellation"),
        ExecutionFailureSite::Coordinator,
    ));
    let stop = LogicalToAttempt {
        activation,
        body: LogicalToAttemptBody::Stop {
            reason: AttemptStopReason::Client,
            failure: original_stop.clone(),
        },
    };
    // Quote the actual fixed test script: six independent original LP
    // inputs/tickets, all emitted before the AP has a control occurrence.
    // Later commits need not poll an unrelated AP to mint another ticket.
    let messages: Arc<[LogicalToAttempt]> = vec![
        begin(at(20)),
        begin(at(20)),
        begin(at(10)),
        begin(at(8)),
        stop.clone(),
        stop.clone(),
    ]
    .into();
    let mut lp_original = ManuallyDrop::new(reserve_author(&lp_scope, messages.len()));
    let (mut ap_work, ap_payer) = reserve_author(&scope, 4);
    let ap_header = ap_work.retirement_observer();
    let ap_readiness = ap_work.header_readiness_registration().unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let config = ActorConfig {
        mailbox: [2; 4],
        max_batches: 2,
        max_effects_per_step: 1,
        max_dependencies_per_effect: 0,
        turn_budget: 16,
        max_step_work: 1,
    };
    let registration = runtime
        .register_bound(
            actor,
            scope.clone(),
            CoordinatorActor::Test(Box::new(Probe {
                lp: lp_id,
                ap: actor,
                activation,
                seen: seen.clone(),
                stop: original_stop,
            })),
            config,
        )
        .unwrap_or_else(|(error, _)| panic!("actual AP registration: {error:?}"));
    let lp = runtime
        .register_bound(
            lp_id,
            lp_scope.clone(),
            CoordinatorActor::Test(Box::new(Emitter {
                work: lp_original.0.reference(),
                payer: lp_original.1.id(),
                messages: messages.clone(),
            })),
            ActorConfig {
                mailbox: [messages.len(); 4],
                max_batches: messages.len(),
                max_step_work: 2,
                ..config
            },
        )
        .unwrap_or_else(|(error, _)| panic!("actual LP registration: {error:?}"));
    let reserve = |class| {
        runtime
            .reserve_admitted_input_for(&registration, lp_id, class, &ap_work)
            .unwrap()
            .into_standing_input()
            .unwrap_or_else(|_| panic!("same admitted AP position"))
    };
    let positions = ControlPositions {
        stop: reserve(InputClass::Control),
        convergence: reserve(InputClass::Control),
    };
    let convergence_role = positions.convergence.id();
    let stop_role = positions.stop.id();
    let local_position = runtime
        .reserve_admitted_input_for(&registration, actor, InputClass::Lifecycle, &ap_work)
        .unwrap()
        .into_standing_input()
        .unwrap_or_else(|_| panic!("same paid local-exit position"));
    let mut local_exit = LocalExitInputObligation::new(registration.clone(), local_position);
    local_exit.request_local_exit();
    let (work, mut payer) = lp_scope
        .reserve_child_next(
            epoch,
            lp_original.1.id(),
            ReservationResources::new(
                ResourceVector::default(),
                OwnedSlotNeed {
                    work_headers: 1,
                    completions: 1,
                    captures: 1,
                    ..Default::default()
                },
            ),
            WorkKind::Settlement,
        )
        .unwrap()
        .bind(WorkKind::Settlement)
        .unwrap();
    let storage_header = work.retirement_observer();
    let observer = ConsumerId::new(1).unwrap();
    let report =
        ReportSlot::reserve_next(&mut payer, epoch, 1, [(observer, ConsumerKind::Observer)])
            .unwrap();
    let root = TaskIdentity::new(
        activation.execution(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let roots = RootControlRequests::new(
        RootControlBinding::for_registered_source(registration.clone(), activation, root).unwrap(),
    );
    let (publisher, reader) = SourcePublishedSlot::bind(
        &runtime,
        ControlBinding {
            lp: lp.clone(),
            ap: registration.clone(),
            activation,
            positions,
            storage: ReportedWork::try_new(work, payer, report).unwrap(),
            observer,
            roots,
        },
    )
    .unwrap_or_else(|refusal| {
        let error = refusal.error;
        std::mem::forget(refusal._original);
        panic!("actual paid control binding: {error:?}")
    });
    let local_exited = Arc::new(AtomicBool::new(false));
    let control_more = Arc::new(AtomicBool::new(true));
    let mut exit = host
        .register(HostBinding {
            scope: scope.clone(),
            registration: registration.clone(),
            kind: CoordinatorActorKind::Test,
            config,
            policy: CoordinatorLanePolicy { lane: |_| None },
            source: Box::new(ControlSource {
                runtime: runtime.clone(),
                registration: registration.clone(),
                scope: scope.clone(),
                publisher: publisher.clone(),
                reader: Some(reader),
                pass_active: true,
                more_observation: control_more.clone(),
                closing: false,
                local_exited: local_exited.clone(),
                work: Some(ap_work),
                payer: Some(ap_payer),
                body_returned: false,
                readiness: ap_readiness,
            }),
            executor: Arc::new(NoExecutor),
            transport: None,
            ordered_observations: None,
            startup: None,
            membership: None,
            local_exit: Some(local_exit),
        })
        .unwrap_or_else(|refusal| {
            let reason = refusal.reason;
            let error = refusal.runtime_error;
            std::mem::forget(refusal.binding);
            panic!("actual original control Host registration: {reason}, {error:?}")
        });
    // This probe starts with local exit already requested and has no
    // observation producer. Model its matching CloseObservations handoff.
    host.state.lock().unwrap().entries[&scope.id()]
        .machine
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .local_sources_closing = true;
    let mut triggers = (0..messages.len())
        .map(|_| {
            runtime
                .reserve_admitted_input_for(
                    &lp,
                    ActorId::new(901).unwrap(),
                    InputClass::Control,
                    &lp_original.0,
                )
                .unwrap()
                .into_standing_input()
                .unwrap_or_else(|_| panic!("actual LP trigger"))
        })
        .collect::<Vec<_>>();
    let inputs = triggers
        .iter()
        .enumerate()
        .map(|(n, input)| {
            input
                .fill(CoordinatorInput::Test(n as u64))
                .unwrap_or_else(|(e, _)| panic!("LP trigger fill: {e:?}"))
        })
        .collect::<Vec<_>>();
    for _ in 0..messages.len() {
        if inputs.iter().all(|&input| {
            runtime
                .effect_inventory(lp_id, input, None, 1)
                .is_ok_and(|rows| !rows.is_empty())
        }) {
            break;
        }
        assert!(runtime.poll_one(Tick(1)).unwrap());
    }
    assert!(inputs.iter().all(|&input| {
        runtime
            .effect_inventory(lp_id, input, None, 1)
            .is_ok_and(|rows| !rows.is_empty())
    }));
    assert!(seen.lock().unwrap().is_empty());
    let mut tickets = inputs
        .iter()
        .map(|&input| {
            Some(
                runtime
                    .take_effect(lp_id, input, ActionId::new(1).unwrap())
                    .unwrap(),
            )
        })
        .collect::<Vec<_>>();
    let complete = |index: usize, tickets: &mut Vec<Option<EffectTicket<CoordinatorEffect>>>| {
        let input = tickets[index].as_ref().unwrap().input;
        runtime
            .effect_completed(tickets[index].take().unwrap())
            .unwrap();
        assert_eq!(
            runtime.effect_inventory(lp_id, input, None, 1).unwrap()[0].1,
            EffectState::Completed
        );
        assert!(triggers[index].retire_ready_after_exit().unwrap());
    };
    let publish = |index: usize, tickets: &mut Vec<Option<EffectTicket<CoordinatorEffect>>>| {
        let ticket = tickets[index].as_ref().unwrap();
        publisher
            .commit(&runtime, ticket, &messages[index])
            .unwrap();
        assert_eq!(
            runtime
                .effect_inventory(lp_id, ticket.input, None, 1)
                .unwrap()[0]
                .1,
            EffectState::Published
        );
        complete(index, tickets);
    };
    let claim_ap = || {
        while let Some(turn) = runtime.claim_host_actor() {
            if turn.registration().same_registration(&registration) {
                return Some(turn);
            }
            // This bare LP is driven by its original test tickets, not
            // by an unregistered Host. Releasing a scheduling claim does
            // not consume its outstanding ticket, input or Work.
            assert!(turn.registration().same_registration(&lp));
            turn.release(false).unwrap();
        }
        None
    };
    let drive = || host.drive(Tick(1), claim_ap().expect("original AP Host continuation"));
    let occurrence = |role| {
        runtime
            .standing_input_inventory(actor, None, 4)
            .unwrap()
            .into_iter()
            .find(|row| row.standing_input_id == role)
            .unwrap()
            .in_flight
    };
    publish(0, &mut tickets);
    publish(1, &mut tickets); // Same accepted metadata coalesces before materialization.
    drive();
    let first = occurrence(convergence_role).unwrap();
    assert!(seen.lock().unwrap().is_empty());
    publish(2, &mut tickets); // An occupied original role does not block acceptance.
    drive();
    assert_eq!(occurrence(convergence_role), Some(first));
    assert_eq!(runtime.snapshot(actor).unwrap().inputs, 1);
    assert!(runtime.poll_one(Tick(1)).unwrap());
    drive(); // Index the SAME consumed occurrence; it is not yet reusable.
    assert_eq!(occurrence(convergence_role), Some(first));
    assert!(runtime.input_custody(actor, first).unwrap().is_some());
    drive(); // Actually retire first, then materialize the tighter pending value.
    let second = occurrence(convergence_role).unwrap();
    assert_ne!(first, second);
    assert!(runtime.input_custody(actor, first).unwrap().is_none());
    assert!(runtime.poll_one(Tick(1)).unwrap());
    drive(); // Index second before its separate retirement visit.
    assert_eq!(occurrence(convergence_role), Some(second));
    local_exited.store(true, Ordering::Release);
    drive(); // Retire second; the local-exit check ran before this transition.
    assert_eq!(occurrence(convergence_role), None);
    assert!(
        !control_more.load(Ordering::Acquire),
        "no finite control scan remains owed"
    );
    assert_eq!(
        *seen.lock().unwrap(),
        [
            Seen::Convergence(first, at(20)),
            Seen::Convergence(second, at(10))
        ]
    );
    assert!(!runtime.poll_one(Tick(1)).unwrap());
    let retirement_wake = claim_ap();
    let local_exit_reachable = retirement_wake.is_some();
    if let Some(turn) = retirement_wake {
        host.drive(Tick(1), turn);
    } else {
        // Rescue only after preserving the original missing-wake oracle.
        runtime.notify_host_actor(&registration).unwrap();
        drive();
    }
    assert!(runtime.poll_one(Tick(1)).unwrap());
    let Seen::Local(local) = seen.lock().unwrap()[2] else {
        panic!("same Lifecycle local exit")
    };
    drive(); // Index LocalConvergenceExited.
    drive(); // Actually return its original Lifecycle role.
    for _ in 0..16 {
        let Some(turn) = claim_ap() else { break };
        host.drive(Tick(1), turn);
    }
    assert!(
        claim_ap().is_none(),
        "an idle reader must not keep waking itself"
    );
    publish(3, &mut tickets);
    drive();
    let third = occurrence(convergence_role).unwrap();
    assert_ne!(second, third);
    publisher
        .deliver_stop(&runtime, tickets[4].as_ref().unwrap(), messages[4].clone())
        .unwrap();
    let stop_input = occurrence(stop_role).unwrap();
    let actual_stop = runtime.input_custody(actor, stop_input).unwrap().unwrap();
    assert_eq!(actual_stop.source, lp_id);
    assert_eq!(actual_stop.class, InputClass::Control);
    assert_eq!(actual_stop.standing_input_id, Some(stop_role));
    assert_eq!(
        actual_stop.phase,
        novarocks_control_runtime::actor_turn::InputPhase::Filled
    );
    runtime
        .validate_effect_ticket(tickets[4].as_ref().unwrap())
        .unwrap();
    assert_eq!(
        runtime
            .effect_inventory(lp_id, tickets[4].as_ref().unwrap().input, None, 1)
            .unwrap()[0]
            .1,
        EffectState::Started
    );
    complete(4, &mut tickets);
    assert!(matches!(
        publisher.deliver_stop(&runtime, tickets[5].as_ref().unwrap(), stop.clone()),
        Err(PortControlError::Runtime(ActorTurnError::StandingInputBusy))
    ));
    runtime
        .validate_effect_ticket(tickets[5].as_ref().unwrap())
        .unwrap();
    assert!(triggers[5].in_flight().unwrap().is_some());
    assert_eq!(occurrence(stop_role), Some(stop_input));
    exit.request_close().unwrap();
    drive();
    assert!(!host.is_empty());
    assert_eq!(runtime.snapshot(actor).unwrap().inputs, 2);
    assert_eq!(
        runtime
            .standing_input_inventory(actor, None, 4)
            .unwrap()
            .len(),
        2
    );
    assert!(!ap_header.is_retired());
    assert!(!storage_header.is_retired());
    for _ in 0..2 {
        if seen.lock().unwrap().len() == 5 {
            break;
        }
        assert!(runtime.poll_one(Tick(1)).unwrap());
    }
    assert_eq!(
        *seen.lock().unwrap(),
        [
            Seen::Convergence(first, at(20)),
            Seen::Convergence(second, at(10)),
            Seen::Local(local),
            Seen::Convergence(third, at(8)),
            Seen::Stop(stop_input)
        ]
    );
    for _ in 0..32 {
        let Some(turn) = claim_ap() else { break };
        host.drive(Tick(1), turn);
    }
    tokio::time::timeout(Duration::from_secs(1), exit.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(host.is_empty());
    assert!(ap_header.is_retired());
    assert!(matches!(
        publisher.deliver_stop(&runtime, tickets[5].as_ref().unwrap(), messages[5].clone()),
        Err(PortControlError::Closed)
    ));
    complete(5, &mut tickets); // Typed closed target, never a second Stop fill.
    assert!(tickets.iter().all(Option::is_none));
    for trigger in &mut triggers {
        trigger.close_after_exit().unwrap();
    }
    assert!(storage_header.is_retired());
    let (work, payer) = &mut *lp_original;
    let header = work.retirement_observer();
    lp_scope.close_external().unwrap();
    work.body_exited().unwrap();
    work.captures_exited().unwrap();
    payer.finish().unwrap();
    assert!(lp_scope.reap_observed_header(&header).unwrap());
    while let Some(turn) = runtime.claim_host_actor() {
        turn.release(false).unwrap();
    }
    runtime.remove_actor(lp_id).unwrap();
    ledger.remove_scope(lp_scope.id()).unwrap();
    drop(ManuallyDrop::into_inner(lp_original));
    assert!(host.is_empty() && runtime.is_empty() && ledger.is_empty());
    drop(ManuallyDrop::into_inner(host));
    assert!(
        local_exit_reachable,
        "last owner control retirement lost the local exit wake"
    );
}

#[tokio::test]
async fn installed_host_opens_membership_only_after_start_and_retires_each_indexed_view() {
    use crate::{
        control_runtime::membership::{
            FrozenMember, MembershipRegistry, MembershipTarget, membership_input,
        },
        task_execution::host::startup::{AttemptStartupSource, StartupInput},
    };
    use novarocks_attempt::input::{MembershipObservation, MembershipView};
    use novarocks_cluster_types::WorkerProcessId;
    use novarocks_control_runtime::coalescing_input::CoalescingInput;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
    use novarocks_execution_types::{NodeExecutionRef, RuntimeEndpoint};
    use novarocks_query::api::{
        WorkerProcessObservation, WorkerProcessObservationPort, WorkerTopologyError,
    };

    struct Probe(Arc<Mutex<Vec<MembershipView>>>);
    impl TestActor for Probe {
        fn handle(
            &mut self,
            _: Tick,
            envelope: InputEnvelope,
            input: CoordinatorInput,
            _: &mut ActorStep<'_, CoordinatorEffect>,
        ) {
            match input {
                CoordinatorInput::AttemptStartup(
                    StartupInput::Bootstrap | StartupInput::StartProtocol,
                ) => {
                    assert_eq!(envelope.class, InputClass::Lifecycle);
                }
                CoordinatorInput::Membership(update) => {
                    assert_eq!(envelope.class, InputClass::Ordinary);
                    self.0.lock().unwrap().push(update.0);
                }
                _ => panic!("unexpected input to the installed membership host"),
            }
        }
    }

    struct Port(Result<WorkerProcessObservation, WorkerTopologyError>);
    impl WorkerProcessObservationPort for Port {
        fn observe_process_at_endpoint(
            &self,
            _: WorkerProcessId,
            _: &RuntimeEndpoint,
        ) -> Result<WorkerProcessObservation, WorkerTopologyError> {
            self.0.clone()
        }
    }

    let ledger = RuntimeLedger::new(ResourceVector::default());
    let scope = ledger
        .open_scope_next(None, Generation::new(1).unwrap())
        .unwrap();
    let runtime = ActorRuntime::new();
    let clock = Arc::new(CoordinatorClock(Arc::new(TestClock(Instant::now()))));
    let host = HostRegistry::new(
        runtime.clone(),
        ledger.clone(),
        Arc::new(CoordinatorHostObservations::new(clock)),
    );
    let actor = ActorId::new(1).unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let config = ActorConfig {
        mailbox: [1; 4],
        max_batches: 1,
        max_effects_per_step: 1,
        max_dependencies_per_effect: 0,
        turn_budget: 8,
        max_step_work: 1,
    };
    let registration = runtime
        .register_bound(
            actor,
            scope.clone(),
            CoordinatorActor::Test(Box::new(Probe(seen.clone()))),
            config,
        )
        .unwrap_or_else(|(error, _)| panic!("original actor registration: {error:?}"));
    let standing = |source, class| {
        runtime
            .reserve_input(actor, source, class)
            .unwrap()
            .into_standing_input()
            .unwrap()
    };
    let (startup, mut ready) =
        AttemptStartupSource::new(registration.clone(), standing(actor, InputClass::Lifecycle));
    let participant = NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(1, 1), AttemptId::new(1).unwrap()).unwrap(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let membership = MembershipTarget::register(
        registration.clone(),
        Arc::from([FrozenMember {
            node_execution: participant,
            endpoint: RuntimeEndpoint::new("127.0.0.1", 19091).unwrap(),
            observation: None,
        }]),
        CoalescingInput::new(
            standing(ActorId::new(2).unwrap(), InputClass::Ordinary),
            membership_input,
        ),
    );
    let registry = Arc::new(MembershipRegistry::new());
    let mut exit = host
        .register(HostBinding {
            scope: scope.clone(),
            registration,
            kind: CoordinatorActorKind::Test,
            config,
            policy: CoordinatorLanePolicy { lane: |_| None },
            source: Box::new(MetadataSource {
                scope,
                closing: false,
                retire_batches: false,
                local_exited: None,
            }),
            executor: Arc::new(NoExecutor),
            transport: None,
            ordered_observations: None,
            startup: Some(startup),
            membership: Some(AttemptMembershipSource::new(
                registry.clone(),
                membership.target.clone(),
            )),
            local_exit: None,
        })
        .unwrap_or_else(|_| panic!("install original membership host"));
    ready.release_legacy_run(&runtime);
    let drive = || {
        host.drive(
            Tick(1),
            runtime.claim_host_actor().expect("original host wake"),
        );
    };
    let poll = || assert!(runtime.poll_one(Tick(1)).unwrap());
    let current = Port(Ok(WorkerProcessObservation::Current));
    registry.publish(0, &current);
    assert!(registry.is_empty());
    drive(); // Fill Bootstrap.
    poll();
    drive(); // Index Bootstrap.
    drive(); // Retire Bootstrap.
    drive(); // Fill StartProtocol.
    poll();
    drive(); // Index StartProtocol.
    drive(); // Retire StartProtocol.
    assert!(registry.is_empty());
    drive(); // Return the startup position and open delivery.
    ready.wait_ready().await.unwrap();
    assert!(!registry.is_empty());

    registry.publish(1, &current);
    let first = membership.target.input.in_flight().unwrap().unwrap();
    let original = WorkerTopologyError::Unavailable {
        message: "original observer refusal".into(),
    };
    registry.publish(2, &Port(Err(original.clone())));
    assert_eq!(membership.errors.take(), [(participant, original)]);
    assert_eq!(membership.target.input.in_flight().unwrap(), Some(first));
    poll();
    drive();
    assert_eq!(membership.target.input.in_flight().unwrap(), Some(first));
    drive();
    let second = membership.target.input.in_flight().unwrap().unwrap();
    assert_ne!(second, first);

    exit.request_close().unwrap();
    drive();
    assert!(registry.is_empty());
    assert_eq!(membership.target.input.in_flight().unwrap(), Some(second));
    registry.publish(3, &current);
    poll();
    {
        let views = seen.lock().unwrap();
        assert_eq!(views.len(), 2);
        assert_eq!(views[0].revision, 1);
        assert_eq!(
            views[0].processes[&participant],
            MembershipObservation::ExactOriginal
        );
        assert_eq!(views[1].revision, 2);
        assert_eq!(
            views[1].processes[&participant],
            MembershipObservation::Unobserved
        );
    }

    for _ in 0..8 {
        let Some(turn) = runtime.claim_host_actor() else {
            break;
        };
        host.drive(Tick(1), turn);
    }
    assert!(registry.is_empty() && host.is_empty() && runtime.is_empty() && ledger.is_empty());
    exit.wait().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_actual_pollers_exclude_each_other_on_one_actor_and_drain_real_metadata() {
    const INPUTS: usize = 64;
    let clock: Arc<dyn novarocks_control_runtime::actor_turn::Clock> =
        Arc::new(CoordinatorClock(Arc::new(TestClock(Instant::now()))));
    let ledger = RuntimeLedger::new(ResourceVector::default());
    let scope = ledger
        .open_scope_next(None, Generation::new(1).unwrap())
        .unwrap();
    let runtime = ActorRuntime::new();
    let observations = Arc::new(CoordinatorHostObservations::new(clock.clone()));
    let host = Arc::new(HostRegistry::new(
        runtime.clone(),
        ledger.clone(),
        observations,
    ));
    let actor = ActorId::new(1).unwrap();
    let inside = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let (finished, complete) = oneshot::channel();
    let config = ActorConfig {
        mailbox: [INPUTS; 4],
        max_batches: INPUTS,
        max_effects_per_step: 1,
        max_dependencies_per_effect: 0,
        turn_budget: 8,
        max_step_work: 1,
    };
    let core = CoordinatorActor::Test(Box::new(CounterActor {
        inside: inside.clone(),
        calls: calls.clone(),
        expected: INPUTS,
        finished: Some(finished),
    }));
    let kind = core.kind();
    let registration = runtime
        .register_bound(actor, scope.clone(), core, config)
        .unwrap_or_else(|_| panic!("one admitted test actor"));
    let source_scope = scope.clone();
    assert!(
        host.register(HostBinding {
            scope,
            registration: registration.clone(),
            kind,
            config,
            policy: CoordinatorLanePolicy { lane: |_| None },
            source: Box::new(MetadataSource {
                scope: source_scope,
                closing: false,
                retire_batches: true,
                local_exited: None,
            }),
            executor: Arc::new(NoExecutor),
            transport: None,
            startup: None,
            membership: None,
            local_exit: None,
            ordered_observations: None,
        })
        .is_ok()
    );
    let owner = host.clone();
    let pollers = PollerPool::start_with_host(runtime.clone(), clock, 3, move |now, turn| {
        owner.drive(now, turn)
    })
    .unwrap();
    for _ in 0..INPUTS {
        runtime
            .reserve_input(actor, actor, InputClass::Ordinary)
            .unwrap()
            .fill(CoordinatorInput::Test(1))
            .unwrap();
    }
    let observed = tokio::time::timeout(Duration::from_secs(5), complete).await;
    host.close_registration();
    runtime.close_admission();
    ledger.close_admission();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let changed = host.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        if host.is_empty() && runtime.is_empty() && ledger.is_empty() {
            break;
        }
        tokio::time::timeout_at(deadline, changed)
            .await
            .expect("actual actor/Scope drain");
    }
    assert!(pollers.shutdown().is_ok());
    assert!(observed.is_ok());
    assert_eq!(calls.load(Ordering::SeqCst), INPUTS);
    assert_eq!(inside.load(Ordering::SeqCst), 0);
}
use novarocks_control_runtime::{
    actor_turn::InputAuthor,
    completion::ReportSlot,
    exit_custody::{ExitCustody, ExitCustodyPhase},
    exit_work::{PanicSink, run_future},
    reported_work::ReportedWork,
};
use novarocks_control_runtime_core::{
    capacity::ReservationResources,
    completion::ConsumerKind,
    effect::{EffectDescriptor, EffectKind},
    identity::{ActionId, ConsumerId, ScopedWorkRef},
    owned_storage::OwnedSlotNeed,
    scope::{WorkAdmission, WorkKind},
};
struct EffectActor {
    work: ScopedWorkRef,
    results: Arc<AtomicUsize>,
}
impl TestActor for EffectActor {
    fn handle(
        &mut self,
        _: Tick,
        _: InputEnvelope,
        input: CoordinatorInput,
        step: &mut ActorStep<'_, CoordinatorEffect>,
    ) {
        match input {
            CoordinatorInput::Test(1) => step
                .effect(
                    EffectDescriptor {
                        id: ActionId::new(1).unwrap(),
                        work: self.work,
                        kind: EffectKind::Business,
                        dependencies: vec![],
                    },
                    CoordinatorEffect::Test { value: 7 },
                )
                .unwrap(),
            CoordinatorInput::Test(2) => {
                self.results.fetch_add(1, Ordering::SeqCst);
            }
            _ => {}
        }
    }
}
struct CaptureProbe(Arc<AtomicUsize>);
impl Drop for CaptureProbe {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
struct ReturnedResult {
    role: Mutex<Option<CausalInputObligation<CoordinatorActor>>>,
    indexed: Mutex<Vec<InputId>>,
}
struct RealSource {
    scope: ScopeHandle,
    ledger: RuntimeLedger,
    runtime: ActorRuntime<CoordinatorActor>,
    registration: ActorRegistration,
    result: Option<CausalInputObligation<CoordinatorActor>>,
    exit: Option<ExitObligation>,
    captures: Option<Box<dyn Any + Send>>,
    custody: ExitCustody,
    report: ReportSlot,
    returned: Arc<ReturnedResult>,
    binds: Arc<AtomicUsize>,
    closing: bool,
    report_consumed: bool,
}
impl EffectSource for RealSource {
    fn prepay_result(
        &mut self,
        _: &CoordinatorEffect,
    ) -> Option<CausalInputObligation<CoordinatorActor>> {
        self.result.take()
    }
    fn bind_job(
        &mut self,
        _: &ActorRuntime<CoordinatorActor>,
        _: &ActorHostTurn<CoordinatorActor>,
        ticket: &EffectTicket<CoordinatorEffect>,
        result: CausalInputObligation<CoordinatorActor>,
    ) -> PreparedEffectJob {
        self.binds.fetch_add(1, Ordering::SeqCst);
        assert_eq!(
            ticket.descriptor.work,
            result.event_author().unwrap().work()
        );
        PreparedEffectJob {
            effect: ticket.effect.clone(),
            exit: self.exit.take().unwrap(),
            result,
            captures: self.captures.take().unwrap(),
            transport: None,
        }
    }
    fn return_unclaimed_result(&mut self, result: CausalInputObligation<CoordinatorActor>) {
        assert!(self.result.replace(result).is_none());
    }
    fn core_consumed(&mut self, inputs: &[InputId]) {
        self.returned
            .indexed
            .lock()
            .unwrap()
            .extend_from_slice(inputs);
        if !inputs.is_empty() {
            self.runtime.notify_host_actor(&self.registration).unwrap();
        }
    }
    fn owner_failed_pending(&mut self, _: PendingHandoff) {
        panic!("the controlled actor does not fail");
    }
    fn close_external(&mut self) {
        self.closing = true;
        self.scope.close_external().unwrap();
    }
    fn result_admission_closed(&self) -> bool {
        self.closing
    }
    fn progress_retirement(
        &mut self,
        runtime: &ActorRuntime<CoordinatorActor>,
        _: &ActorHostTurn<CoordinatorActor>,
        _: Tick,
        budget: usize,
    ) -> SourceProgress {
        let mut indexed = self.returned.indexed.lock().unwrap();
        let mut units = 0;
        while units < budget && !indexed.is_empty() {
            let input = indexed[0];
            if runtime
                    .effect_inventory(self.registration.actor(), input, None, 1)
                    .unwrap()
                    .iter()
                    .any(|(_, state)| {
                        !matches!(
                            state,
                            novarocks_control_runtime_core::effect::EffectState::Completed
                                | novarocks_control_runtime_core::effect::EffectState::AbandonedByOwnerFailure
                        )
                    })
                {
                    break;
                }
            indexed.remove(0);
            runtime
                .retire_input(self.registration.actor(), input)
                .unwrap();
            units += 1;
        }
        drop(indexed);
        if self.result.is_none() {
            self.result = self.returned.role.lock().unwrap().take();
        }
        if self.custody.actual_exit_ready().unwrap() {
            if let Some(role) = self.result.as_mut()
                && role.in_flight().unwrap() == [None, None]
            {
                role.close_after_exit().unwrap();
                self.result.take();
                if !self.report_consumed {
                    self.report.consume(ConsumerId::new(1).unwrap()).unwrap();
                    self.report_consumed = true;
                }
            }
            if self.report_consumed {
                self.custody.try_retire().unwrap();
                units += self
                    .ledger
                    .reap_scope_ready(self.scope.id(), budget.saturating_sub(units))
                    .unwrap();
            }
        }
        let retired = self.closing && self.report_consumed && self.scope.join_ready().unwrap();
        SourceProgress {
            units,
            progressed: units != 0,
            more: units == budget && budget != 0,
            retired,
        }
    }
}
struct RefusingExecutor {
    accepting: AtomicBool,
    accepted: Mutex<Option<PreparedEffectJob>>,
    original: InputAuthor,
    captured: Arc<AtomicUsize>,
    attempts: AtomicUsize,
    changed: Notify,
}
impl EffectExecutor for RefusingExecutor {
    fn handoff(&self, job: PreparedEffectJob) -> Result<(), PreparedEffectJob> {
        assert!(
            job.result
                .event_author()
                .unwrap()
                .same_binding(&self.original)
        );
        assert!(Arc::ptr_eq(
            &job.captures.downcast_ref::<CaptureProbe>().unwrap().0,
            &self.captured
        ));
        assert!(matches!(job.effect, CoordinatorEffect::Test { value: 7 }));
        self.attempts.fetch_add(1, Ordering::SeqCst);
        if !self.accepting.load(Ordering::SeqCst) {
            self.changed.notify_waiters();
            return Err(job);
        }
        assert!(self.accepted.lock().unwrap().replace(job).is_none());
        self.changed.notify_waiters();
        Ok(())
    }
}
async fn await_attempts(executor: &RefusingExecutor, expected: usize) {
    loop {
        let changed = executor.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        if executor.attempts.load(Ordering::SeqCst) >= expected {
            return;
        }
        tokio::time::timeout(Duration::from_secs(5), changed)
            .await
            .expect("actual executor handoff attempt");
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn executor_refusal_preserves_the_same_paid_job_until_real_result_and_capture_exit() {
    use novarocks_control_runtime::history::HistoryCapture;
    use novarocks_control_runtime_core::history::{EffectHistoryPhase, HistoryFact};

    let history = HistoryCapture::new(128);
    let ledger = RuntimeLedger::with_history(ResourceVector::default(), history.clone());
    let scope = ledger
        .open_scope_next(None, Generation::new(1).unwrap())
        .unwrap();
    let (work, mut capacity) = scope
        .reserve_next(
            Generation::new(1).unwrap(),
            ReservationResources::new(
                ResourceVector::default(),
                OwnedSlotNeed {
                    work_headers: 1,
                    completions: 1,
                    captures: 1,
                    ..Default::default()
                },
            ),
            WorkKind::Business,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Business)
        .unwrap();
    let reference = work.reference();
    let runtime = ActorRuntime::with_history(history.clone());
    let config = ActorConfig {
        mailbox: [4; 4],
        max_batches: 4,
        max_effects_per_step: 1,
        max_dependencies_per_effect: 0,
        turn_budget: 8,
        max_step_work: 1,
    };
    let results = Arc::new(AtomicUsize::new(0));
    let registration = runtime
        .register_bound(
            ActorId::new(1).unwrap(),
            scope.clone(),
            CoordinatorActor::Test(Box::new(EffectActor {
                work: reference,
                results: results.clone(),
            })),
            config,
        )
        .unwrap_or_else(|_| panic!("the actual admitted actor"));
    let role = CausalInputObligation::reserve_admitted(
        &runtime,
        &registration,
        registration.actor(),
        InputClass::Ordinary,
        &work,
    )
    .unwrap();
    let original = role.event_author().unwrap();
    let report = ReportSlot::reserve_next(
        &mut capacity,
        Generation::new(1).unwrap(),
        1,
        [(ConsumerId::new(1).unwrap(), ConsumerKind::Observer)],
    )
    .unwrap();
    let (custody, exit) =
        ExitCustody::from_admitted(ReportedWork::try_new(work, capacity, report.clone()).unwrap());
    let captures = Arc::new(AtomicUsize::new(0));
    let binds = Arc::new(AtomicUsize::new(0));
    let returned = Arc::new(ReturnedResult {
        role: Mutex::new(None),
        indexed: Mutex::new(vec![]),
    });
    let executor = Arc::new(RefusingExecutor {
        accepting: AtomicBool::new(false),
        accepted: Mutex::new(None),
        original,
        captured: captures.clone(),
        attempts: AtomicUsize::new(0),
        changed: Notify::new(),
    });
    let clock: Arc<dyn novarocks_control_runtime::actor_turn::Clock> =
        Arc::new(CoordinatorClock(Arc::new(TestClock(Instant::now()))));
    let host = Arc::new(HostRegistry::new(
        runtime.clone(),
        ledger.clone(),
        Arc::new(CoordinatorHostObservations::new(clock.clone())),
    ));
    assert!(
        host.register(HostBinding {
            scope: scope.clone(),
            registration: registration.clone(),
            kind: CoordinatorActorKind::Test,
            config,
            policy: CoordinatorLanePolicy {
                lane: |_| Some(CoordinatorLaneKey::Test(1)),
            },
            source: Box::new(RealSource {
                scope: scope.clone(),
                ledger: ledger.clone(),
                runtime: runtime.clone(),
                registration: registration.clone(),
                result: Some(role),
                exit: Some(exit),
                captures: Some(Box::new(CaptureProbe(captures.clone()))),
                custody: custody.clone(),
                report: report.clone(),
                returned: returned.clone(),
                binds: binds.clone(),
                closing: false,
                report_consumed: false
            }),
            executor: executor.clone(),
            transport: None,
            startup: None,
            membership: None,
            local_exit: None,
            ordered_observations: None,
        })
        .is_ok()
    );
    let driver = host.clone();
    let pollers = PollerPool::start_with_host(runtime.clone(), clock, 3, move |now, turn| {
        driver.drive(now, turn)
    })
    .unwrap();
    runtime
        .reserve_input(
            registration.actor(),
            registration.actor(),
            InputClass::Ordinary,
        )
        .unwrap()
        .fill(CoordinatorInput::Test(1))
        .unwrap();
    await_attempts(&executor, 1).await;
    let sample = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(sample) = host.try_effect_observation().unwrap() {
                break sample;
            }
            // Busy can come from a runtime lock after the host released
            // its machine. That lock's release need not run another turn.
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("original host observation became readable");
    assert_eq!(sample.claimed_not_handed_off, 1);
    assert_eq!(binds.load(Ordering::SeqCst), 1);
    assert_eq!(captures.load(Ordering::SeqCst), 0);
    assert_eq!(custody.phase(), ExitCustodyPhase::Admitted);
    runtime.notify_host_actor(&registration).unwrap();
    await_attempts(&executor, 2).await;
    assert_eq!(binds.load(Ordering::SeqCst), 1);
    executor.accepting.store(true, Ordering::SeqCst);
    runtime.notify_host_actor(&registration).unwrap();
    let job = loop {
        let changed = executor.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        if let Some(job) = executor.accepted.lock().unwrap().take() {
            break job;
        }
        tokio::time::timeout(Duration::from_secs(5), changed)
            .await
            .expect("accepted original job");
    };
    let PreparedEffectJob {
        exit,
        mut result,
        captures: original_captures,
        ..
    } = job;
    run_future(
        exit,
        async move {
            drop(original_captures);
        },
        PanicSink::new(),
    )
    .await
    .unwrap();
    assert_eq!(captures.load(Ordering::SeqCst), 1);
    assert_eq!(custody.phase(), ExitCustodyPhase::Exited);
    assert!(!custody.try_retire().unwrap());
    let (_, result_input) = result
        .fill_with_receipt(None, CoordinatorInput::Test(2))
        .unwrap_or_else(|_| panic!("original prepaid result input"));
    *returned.role.lock().unwrap() = Some(result);
    runtime.notify_host_actor(&registration).unwrap();
    loop {
        let changed = host.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        if results.load(Ordering::SeqCst) == 1 {
            break;
        }
        tokio::time::timeout(Duration::from_secs(5), changed)
            .await
            .expect("prepaid result woke a real poller");
    }
    host.close_registration();
    runtime.close_admission();
    ledger.close_admission();
    loop {
        let changed = host.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        if host.is_empty() && runtime.is_empty() && ledger.is_empty() {
            break;
        }
        tokio::time::timeout(Duration::from_secs(5), changed)
            .await
            .expect("actual original Source drain");
    }
    assert!(pollers.shutdown().is_ok());
    assert!(host.is_empty());
    assert!(runtime.is_empty());
    assert!(ledger.is_empty());
    assert_eq!(custody.phase(), ExitCustodyPhase::Retired);

    let trace = history.drain(128);
    assert!(trace.complete && trace.remaining == 0, "{trace:?}");
    assert_eq!(
        trace
            .entries
            .iter()
            .filter(|entry| matches!(
                entry.fact,
                HistoryFact::Effect {
                    financial_work,
                    phase: EffectHistoryPhase::Dispatched,
                    ..
                } if financial_work == reference
            ))
            .count(),
        1,
        "refused handoffs cannot dispatch or mint another effect"
    );
    let exact_ordinal = |fact| {
        let mut entries = trace.entries.iter().filter(|entry| entry.fact == fact);
        let ordinal = entries
            .next()
            .expect("original Work lifecycle fact")
            .ordinal;
        assert!(entries.next().is_none(), "duplicate history fact: {fact:?}");
        ordinal
    };
    let ScopedWorkRef { scope, work } = reference;
    let started = exact_ordinal(HistoryFact::Started { scope, work });
    let body_exited = exact_ordinal(HistoryFact::BodyExited { scope, work });
    let captures_exited = exact_ordinal(HistoryFact::CapturesExited { scope, work });
    let retired = exact_ordinal(HistoryFact::WorkRetired { scope, work });
    let mut consumed = trace.entries.iter().filter(|entry| {
        matches!(
            entry.fact,
            HistoryFact::InputConsumed { target, input }
                if target.actor == registration.actor() && input == result_input
        )
    });
    let consumed_at = consumed
        .next()
        .expect("original Tokio result consumed")
        .ordinal;
    assert!(consumed.next().is_none(), "duplicate Tokio result");
    assert!(started < body_exited && body_exited < captures_exited);
    assert!(captures_exited < consumed_at && captures_exited < retired);
}
struct MemberServicePort(Option<tokio::sync::watch::Sender<u64>>);
impl novarocks_query::api::WorkerProcessObservationPort for MemberServicePort {
    fn subscribe_process_changes(&self) -> tokio::sync::watch::Receiver<u64> {
        self.0.as_ref().map_or_else(
            || tokio::sync::watch::channel(0).1,
            |source| source.subscribe(),
        )
    }
    fn observe_process_at_endpoint(
        &self,
        _: novarocks_cluster_types::WorkerProcessId,
        _: &novarocks_execution_types::RuntimeEndpoint,
    ) -> Result<
        novarocks_query::api::WorkerProcessObservation,
        novarocks_query::api::WorkerTopologyError,
    > {
        Ok(novarocks_query::api::WorkerProcessObservation::Current)
    }
}

#[tokio::test]
async fn unexpected_membership_exit_remains_the_original_shutdown_failure() {
    use crate::control_runtime::{
        CoordinatorControlRuntime, CoordinatorControlRuntimeConfig, CoordinatorShutdownError,
        membership::MembershipShutdownError,
    };
    let handle = tokio::runtime::Handle::current();
    let mut data = crate::rpc::data_runtime::CoordinatorDataRuntime::new(handle.clone());
    let mut owner = CoordinatorControlRuntime::start(
        CoordinatorControlRuntimeConfig {
            termination: novarocks_execution::runtime::termination::Termination::coordinator(
                novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
            ),
            pollers: std::num::NonZeroUsize::new(handle.metrics().num_workers()).unwrap(),
            clock: Arc::new(TestClock(Instant::now())),
            history: None,
        },
        &data,
        &novarocks_coordination_runtime::CoordinationExecutor::for_test(
            tokio::runtime::Handle::current(),
        ),
        Arc::new(MemberServicePort(None)),
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let detected = tokio::time::timeout_at(deadline.into(), async {
        while !owner.membership_has_exited() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let shutdown = owner
        .shutdown_until(Instant::now() + Duration::from_secs(5))
        .await;
    assert!(detected.is_ok());
    assert!(matches!(
        shutdown,
        Err(CoordinatorShutdownError::Membership(
            MembershipShutdownError::SourceClosed
        ))
    ));
    let snapshot = owner.shutdown_snapshot();
    assert!(snapshot.pollers_joined && snapshot.membership_joined);
    let deadline = Instant::now() + Duration::from_secs(5);
    data.drain_rpc_outgoing_until(deadline).await.unwrap();
    data.drain_original_apply_until(deadline).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_timeout_keeps_original_roles_captures_and_joins_until_actual_exit() {
    use crate::control_runtime::{
        CoordinatorControlRuntime, CoordinatorControlRuntimeConfig, CoordinatorShutdownError,
    };
    let handle = tokio::runtime::Handle::current();
    let mut data = crate::rpc::data_runtime::CoordinatorDataRuntime::new(handle.clone());
    let clock: Arc<dyn MonotonicClock> = Arc::new(TestClock(Instant::now()));
    let mut owner = CoordinatorControlRuntime::start(
        CoordinatorControlRuntimeConfig {
            termination: novarocks_execution::runtime::termination::Termination::coordinator(
                novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
            ),
            pollers: std::num::NonZeroUsize::new(handle.metrics().num_workers()).unwrap(),
            clock,
            history: None,
        },
        &data,
        &novarocks_coordination_runtime::CoordinationExecutor::for_test(
            tokio::runtime::Handle::current(),
        ),
        Arc::new(MemberServicePort(Some(tokio::sync::watch::channel(0).0))),
    )
    .unwrap_or_else(|e| panic!("actual FE runtime start: {e:?}"));
    let attempts = owner.attempts();
    let runtime = attempts.actor_runtime().clone();
    let ledger = attempts.ledger().clone();
    let scope = ledger
        .open_scope_next(None, Generation::new(1).unwrap())
        .unwrap();
    let mut resources = ReservationResources::for_work(ResourceVector::default());
    resources.owned_slots = OwnedSlotNeed {
        work_headers: 1,
        completions: 1,
        captures: 1,
        ..Default::default()
    };
    let (work, mut capacity) = scope
        .reserve_next(
            Generation::new(1).unwrap(),
            resources,
            WorkKind::Business,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Business)
        .unwrap();
    let config = ActorConfig {
        mailbox: [4; 4],
        max_batches: 4,
        max_effects_per_step: 1,
        max_dependencies_per_effect: 0,
        turn_budget: 8,
        max_step_work: 1,
    };
    let registration = runtime
        .register_bound(
            ActorId::new(1).unwrap(),
            scope.clone(),
            CoordinatorActor::Test(Box::new(EffectActor {
                work: work.reference(),
                results: Arc::new(AtomicUsize::new(0)),
            })),
            config,
        )
        .unwrap_or_else(|_| panic!("original runtime admission"));
    let role = CausalInputObligation::reserve_admitted(
        &runtime,
        &registration,
        registration.actor(),
        InputClass::Ordinary,
        &work,
    )
    .unwrap();
    let report = ReportSlot::reserve_next(
        &mut capacity,
        Generation::new(1).unwrap(),
        1,
        [(ConsumerId::new(1).unwrap(), ConsumerKind::Observer)],
    )
    .unwrap();
    let (custody, exit) =
        ExitCustody::from_admitted(ReportedWork::try_new(work, capacity, report.clone()).unwrap());
    let captures = Arc::new(AtomicUsize::new(0));
    let held_captures = CaptureProbe(captures.clone());
    assert!(
        attempts
            .begin_attempt_registration()
            .unwrap()
            .register_binding(
                HostBinding {
                    scope: scope.clone(),
                    registration: registration.clone(),
                    kind: CoordinatorActorKind::Test,
                    config,
                    policy: CoordinatorLanePolicy { lane: |_| None },
                    source: Box::new(RealSource {
                        scope: scope.clone(),
                        ledger: ledger.clone(),
                        runtime: runtime.clone(),
                        registration: registration.clone(),
                        result: Some(role),
                        exit: None,
                        captures: None,
                        custody: custody.clone(),
                        report: report.clone(),
                        returned: Arc::new(ReturnedResult {
                            role: Mutex::new(None),
                            indexed: Mutex::new(vec![])
                        }),
                        binds: Arc::new(AtomicUsize::new(0)),
                        closing: false,
                        report_consumed: false
                    }),
                    executor: Arc::new(NoExecutor),
                    transport: None,
                    startup: None,
                    membership: None,
                    local_exit: None,
                    ordered_observations: None,
                },
                &mut None
            )
            .is_ok()
    );
    let metric_registry = prometheus::Registry::new();
    let metrics = attempts.metrics(&metric_registry).unwrap();
    metrics.sample();
    let gathered = metric_registry.gather();
    assert!(
        gathered
            .iter()
            .any(|f| f.get_name() == "novarocks_control_runtime_pending_effects")
    );
    let pending = owner
        .shutdown_until(Instant::now() + Duration::from_millis(20))
        .await;
    let Err(CoordinatorShutdownError::Pending(snapshot)) = pending else {
        panic!("physical holders must block shutdown");
    };
    assert!(!snapshot.actors_drained && !snapshot.ledger_drained && !snapshot.host_routes_drained);
    assert!(!snapshot.pollers_joined && !snapshot.membership_joined);
    assert_eq!(captures.load(Ordering::SeqCst), 0);
    assert_eq!(custody.phase(), ExitCustodyPhase::Admitted);
    assert_eq!(scope.snapshot().unwrap().unresolved, 0);
    assert_eq!(
        runtime
            .snapshot(registration.actor())
            .unwrap()
            .standing_inputs,
        2
    );
    run_future(
        exit,
        async move {
            drop(held_captures);
        },
        PanicSink::new(),
    )
    .await
    .unwrap();
    assert_eq!(captures.load(Ordering::SeqCst), 1);
    assert_eq!(custody.phase(), ExitCustodyPhase::Exited);
    runtime.notify_host_actor(&registration).unwrap();
    owner
        .shutdown_until(Instant::now() + Duration::from_secs(5))
        .await
        .unwrap();
    let snapshot = owner.shutdown_snapshot();
    assert!(
        snapshot.actors_drained
            && snapshot.ledger_drained
            && snapshot.host_routes_drained
            && snapshot.membership_routes_drained
            && snapshot.pollers_joined
            && snapshot.membership_joined
    );
    assert_eq!(custody.phase(), ExitCustodyPhase::Retired);
    assert!(ledger.is_empty());
    let deadline = Instant::now() + Duration::from_secs(5);
    data.drain_rpc_outgoing_until(deadline).await.unwrap();
    data.drain_original_apply_until(deadline).await.unwrap();
}
