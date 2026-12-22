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
use novarocks_control_runtime::{
    exit_work::run_future,
    transaction::{RuntimeLedger, ScopeHandle},
};
use novarocks_control_runtime_core::{
    capacity::{ReservationResources, ResourceVector},
    completion::{Consumption, SlotState},
    identity::{Generation, WorkId},
    owned_storage::OwnedSlotNeed,
    scope::{WorkAdmission, WorkKind},
};
use std::{
    collections::VecDeque,
    future::{Ready, poll_fn, ready},
    sync::atomic::{AtomicUsize, Ordering},
};
struct Fixture {
    ledger: RuntimeLedger,
    scope: ScopeHandle,
}
impl Fixture {
    fn new() -> Self {
        let ledger = RuntimeLedger::new(ResourceVector::default());
        let scope = ledger
            .open_scope_next(None, Generation::new(1).unwrap())
            .unwrap();
        Self { ledger, scope }
    }
    fn reported(&self, parent: Option<WorkId>) -> ReportedWork {
        let (work, mut capacity) = self
            .scope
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
                WorkKind::Cleanup,
                parent.map_or(WorkAdmission::External, WorkAdmission::Derived),
            )
            .unwrap()
            .bind(WorkKind::Cleanup)
            .unwrap();
        let report = ReportSlot::reserve_next(
            &mut capacity,
            Generation::new(1).unwrap(),
            1,
            [(observer(), ConsumerKind::Observer)],
        )
        .unwrap();
        ReportedWork::try_new(work, capacity, report).unwrap()
    }
    fn finish(self) {
        self.ledger.reap_scope_ready(self.scope.id(), 128).unwrap();
        self.scope.close_external().unwrap();
        self.ledger.remove_scope(self.scope.id()).unwrap();
        assert!(self.ledger.is_empty());
    }
}
fn observer() -> ConsumerId {
    ConsumerId::new(1).unwrap()
}

#[tokio::test]
async fn prepared_transport_handoff_wakes_source_and_waits_for_actual_join() {
    use std::task::Wake;
    struct WakeCount(AtomicUsize);
    impl Wake for WakeCount {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let fixture = Fixture::new();
    let original = fixture.reported(None);
    let report = original.report().clone();
    let panic = PanicSink::new();
    let (mut role, exit, handoff) =
        OriginalTransportJoinObligation::prepare(original, observer(), panic.clone())
            .unwrap_or_else(|e| panic!("{}", e.error));
    let (foreign, foreign_exit) = ExitCustody::from_admitted(fixture.reported(None));
    assert!(handoff.owns_exit(&exit));
    assert!(!handoff.owns_exit(&foreign_exit));
    foreign_exit.revoke_unused_and_exit().unwrap();
    assert!(foreign.try_retire().unwrap());

    let counter = Arc::new(WakeCount(AtomicUsize::new(0)));
    let waker = Waker::from(counter.clone());
    let mut cx = Context::from_waker(&waker);
    assert!(role.poll_shared_completion(&mut cx).is_pending());
    assert!(!role.try_retire().unwrap());
    let (ready, wait) = tokio::sync::oneshot::channel();
    let original_registration = role.registration();
    handoff
        .spawn(&Handle::current(), exit, |exit, registration| {
            assert!(Weak::ptr_eq(
                &original_registration.original,
                &registration.original
            ));
            let future = run_future(exit, async { wait.await.unwrap() }, panic);
            async { future.await.unwrap() }
        })
        .unwrap();
    assert_eq!(counter.0.load(Ordering::SeqCst), 1);
    assert!(role.poll_shared_completion(&mut cx).is_pending());
    assert_eq!(report.publication_state().unwrap(), SlotState::Reserved);
    assert!(!role.try_retire().unwrap());
    ready.send(()).unwrap();
    poll_fn(|cx| role.poll_shared_completion(cx)).await.unwrap();
    assert_eq!(
        report.consumption(observer()).unwrap(),
        Consumption::Consumed
    );
    assert!(role.try_retire().unwrap());
    fixture.finish();
}

#[tokio::test]
async fn transport_local_join_precedes_full_child_tree_retirement() {
    let fixture = Fixture::new();
    let parent = fixture.reported(None);
    let report = parent.report().clone();
    let child = fixture.reported(Some(parent.work().id()));
    let child_report = child.report().clone();
    let (child_custody, child_exit) = ExitCustody::from_admitted(child);
    let panic = PanicSink::new();
    let inner = panic.clone();
    let mut parent = OriginalTransportJoinObligation::spawn(
        &Handle::current(),
        parent,
        observer(),
        panic,
        move |exit, _| {
            let original = run_future(exit, async {}, inner);
            async move {
                original.await.unwrap();
            }
        },
    )
    .unwrap_or_else(|e| panic!("{}", e.error));
    poll_fn(|cx| parent.poll_shared_completion(cx))
        .await
        .unwrap();
    let local = parent.role.custody.body_exited() && parent.role.custody.captures_exited();
    let parent_waited = !parent.try_retire().unwrap();
    let before = report.publication_state().unwrap();
    let consumed = report.consumption(observer()).unwrap();
    child_exit.revoke_unused_and_exit().unwrap();
    let unused = child_report.publication_state().unwrap();
    assert!(child_custody.try_retire().unwrap());
    // ExitCustody returns the child's capacity; the original bounded runtime
    // reaper separately retires its header and removes the parent child link.
    let parent_waited_for_reaper = !parent.try_retire().unwrap();
    let reaped = fixture
        .ledger
        .reap_scope_ready(fixture.scope.id(), 1)
        .unwrap();
    assert!(parent.try_retire().unwrap());
    fixture.finish();
    assert!(local && parent_waited && parent_waited_for_reaper);
    assert_eq!(reaped, 1);
    assert_eq!(before, SlotState::Filled);
    assert_eq!(consumed, Consumption::Consumed);
    assert_eq!(unused, SlotState::RevokedUnused);
}

#[tokio::test]
async fn unused_transport_report_is_revoked_without_fabricated_consumer_ack() {
    let fixture = Fixture::new();
    let original = fixture.reported(None);
    let report = original.report().clone();
    let panic = PanicSink::new();
    let inner = panic.clone();
    let mut role = OriginalTransportJoinObligation::spawn(
        &Handle::current(),
        original,
        observer(),
        panic,
        move |exit, _| {
            drop(run_future(exit, std::future::pending::<()>(), inner));
            ready(())
        },
    )
    .unwrap_or_else(|e| panic!("{}", e.error));
    poll_fn(|cx| role.poll_shared_completion(cx)).await.unwrap();
    let publication = report.publication_state().unwrap();
    let consumption = report.consumption(observer()).unwrap();
    assert!(role.try_retire().unwrap());
    fixture.finish();

    assert_eq!(publication, SlotState::RevokedUnused);
    assert_eq!(consumption, Consumption::Pending);
}

struct OriginalPanic(Arc<AtomicUsize>);
impl Drop for OriginalPanic {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
#[tokio::test]
async fn factory_panic_returns_owned_failed_role_and_same_raw_cause_without_join_proof() {
    let fixture = Fixture::new();
    let original = fixture.reported(None);
    let dropped = Arc::new(AtomicUsize::new(0));
    let captured = dropped.clone();
    let panic = PanicSink::new();
    let inner = panic.clone();
    let mut role = OriginalTransportJoinObligation::spawn(
        &Handle::current(),
        original,
        observer(),
        panic,
        move |exit, _| -> Ready<()> {
            drop(run_future(exit, std::future::pending::<()>(), inner));
            std::panic::panic_any(OriginalPanic(captured));
        },
    )
    .unwrap_or_else(|e| panic!("{}", e.error));
    let observed = poll_fn(|cx| role.poll_shared_completion(cx)).await;
    let retained = dropped.load(Ordering::SeqCst) == 0;
    let cause = role.take_handoff_failure().unwrap();
    let same = cause.is::<OriginalPanic>();
    let no_duplicate = role.take_handoff_failure().is_none();
    drop(cause);
    assert!(role.retire_unused_without_join().unwrap());
    fixture.finish();
    assert!(matches!(observed, Err(CustodyError::OriginalHandoffFailed)));
    assert!(retained && same && no_duplicate);
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn invalid_observer_returns_original_reported_work_before_factory_runs() {
    let fixture = Fixture::new();
    let original = fixture.reported(None);
    let report = original.report().clone();
    let ran = Arc::new(AtomicUsize::new(0));
    let actual = ran.clone();
    let result = OriginalTransportJoinObligation::spawn(
        &Handle::current(),
        original,
        ConsumerId::new(99).unwrap(),
        PanicSink::new(),
        move |_, _| {
            actual.fetch_add(1, Ordering::SeqCst);
            ready(())
        },
    );
    let refused = match result {
        Err(refused) => refused,
        Ok(_) => panic!("foreign observer cannot own this role"),
    };
    let same = refused.original.report().same_slot(&report);
    let (custody, exit) = ExitCustody::from_admitted(refused.original);
    exit.revoke_unused_and_exit().unwrap();
    assert!(custody.try_retire().unwrap());
    fixture.finish();
    assert!(same);
    assert_eq!(ran.load(Ordering::SeqCst), 0);
}

use crate::control_runtime::actor::{
    CoordinatorActor, CoordinatorEffect, CoordinatorInput, TestActor,
};
use novarocks_attempt::input::{AttemptInput, ExecutorFact};
use novarocks_control_runtime::{
    actor::{ActorConfig, ActorStep},
    actor_turn::{ActorRegistration, ActorRuntime},
    causal_input::CausalInputObligation,
};
use novarocks_control_runtime_core::{
    identity::{ActorId, InputId, Tick},
    mailbox::{InputClass, InputEnvelope},
};

type ObservedWithdrawals = Arc<Mutex<Vec<(InputEnvelope, AttemptInput)>>>;
type TransportCommand = (
    Arc<crate::control_runtime::transport_withdrawal::AttemptEffectEnvelope>,
    Option<novarocks_control_runtime::obligation::StepRegistration>,
);
struct WithdrawalTarget {
    observed: ObservedWithdrawals,
    commands: Arc<Mutex<VecDeque<TransportCommand>>>,
    handle_attempt_hints: bool,
}
impl WithdrawalTarget {
    const SELECT_COMMAND_SOURCE: u64 = 2;
    const REOPEN_SOURCES: u64 = 3;
}

impl TestActor for WithdrawalTarget {
    fn handle(
        &mut self,
        _: Tick,
        envelope: InputEnvelope,
        value: CoordinatorInput,
        step: &mut ActorStep<'_, CoordinatorEffect>,
    ) {
        if self.handle_attempt_hints {
            match &value {
                CoordinatorInput::AttemptStartup(_) => {
                    assert_eq!(envelope.class, InputClass::Lifecycle);
                    return;
                }
                CoordinatorInput::Membership(_) => {
                    assert_eq!(envelope.class, InputClass::Ordinary);
                    return;
                }
                CoordinatorInput::Attempt(value)
                    if matches!(
                        value.as_ref(),
                        AttemptInput::Executor(ExecutorFact::ReadProgress(_))
                    ) =>
                {
                    assert_eq!(envelope.class, InputClass::Ordinary);
                    assert_eq!(
                        crate::task_execution::host::adapter::input_class(value),
                        envelope.class
                    );
                    return;
                }
                _ => {}
            }
        }
        if let CoordinatorInput::Test(value) = value {
            assert_ne!(value, u64::MAX, "transport fixture Core failure");
            match value {
                Self::SELECT_COMMAND_SOURCE => {
                    step.select_input_source(Some(envelope.source));
                    return;
                }
                Self::REOPEN_SOURCES => {
                    step.select_input_source(None);
                    return;
                }
                _ => {}
            }
            let (effect, guard) = self
                .commands
                .lock()
                .unwrap()
                .pop_front()
                .expect("one original transport command");
            let work = match guard {
                Some(guard) => {
                    let work = novarocks_control_runtime_core::identity::ScopedWorkRef {
                        scope: guard.scope().id(),
                        work: guard.work_id(),
                    };
                    assert!(step.reservation(guard).is_ok());
                    work
                }
                None => step.input_work().expect("original admission author"),
            };
            let kind = match effect.protocol.class {
                novarocks_attempt::effect::EffectClass::Business => {
                    novarocks_control_runtime_core::effect::EffectKind::Business
                }
                novarocks_attempt::effect::EffectClass::Settlement => {
                    novarocks_control_runtime_core::effect::EffectKind::Settlement
                }
                novarocks_attempt::effect::EffectClass::Publication => {
                    novarocks_control_runtime_core::effect::EffectKind::Publication
                }
                novarocks_attempt::effect::EffectClass::Reply => {
                    novarocks_control_runtime_core::effect::EffectKind::Reply
                }
                novarocks_attempt::effect::EffectClass::Cleanup => {
                    novarocks_control_runtime_core::effect::EffectKind::Cleanup
                }
            };
            step.effect(
                crate::task_execution::host::adapter::descriptor(
                    effect.protocol.id.get(),
                    work,
                    kind,
                ),
                CoordinatorEffect::Attempt(effect),
            )
            .unwrap();
            return;
        }
        let CoordinatorInput::Attempt(value) = value else {
            panic!("expected an original attempt input");
        };
        self.observed.lock().unwrap().push((envelope, *value));
    }
}

pub(crate) struct WithdrawalInbox {
    runtime: ActorRuntime<CoordinatorActor>,
    registration: ActorRegistration,
    source: ActorId,
    observed: ObservedWithdrawals,
    commands: Arc<Mutex<VecDeque<TransportCommand>>>,
}
impl WithdrawalInbox {
    pub(crate) fn new(scope: &ScopeHandle) -> Self {
        Self::with_effect(scope, None)
    }
    const CONFIG: ActorConfig = ActorConfig {
        mailbox: [4; 4],
        max_batches: 4,
        max_effects_per_step: 1,
        max_dependencies_per_effect: 0,
        turn_budget: 8,
        max_step_work: 1,
    };

    fn with_effect(
        scope: &ScopeHandle,
        effects: impl IntoIterator<
            Item = Arc<crate::control_runtime::transport_withdrawal::AttemptEffectEnvelope>,
        >,
    ) -> Self {
        Self::with_commands(
            scope,
            effects.into_iter().map(|effect| (effect, None)),
            Self::CONFIG.mailbox,
        )
    }

    pub(crate) fn with_commands(
        scope: &ScopeHandle,
        commands: impl IntoIterator<Item = TransportCommand>,
        mailbox: [usize; 4],
    ) -> Self {
        Self::with_failure_work(scope, commands, mailbox, None)
    }

    pub(crate) fn with_failure_work(
        scope: &ScopeHandle,
        commands: impl IntoIterator<Item = TransportCommand>,
        mailbox: [usize; 4],
        failure: Option<&novarocks_control_runtime::obligation::WorkObligation>,
    ) -> Self {
        Self::register(
            scope,
            commands,
            ActorConfig {
                mailbox,
                ..Self::CONFIG
            },
            failure,
            None,
        )
    }

    pub(crate) fn with_attempt_geometry_and_history(
        scope: &ScopeHandle,
        commands: impl IntoIterator<Item = TransportCommand>,
        config: ActorConfig,
        sources: novarocks_attempt::start::AttemptSources,
        history: novarocks_control_runtime::history::HistoryCapture,
    ) -> Self {
        assert_eq!(config.mailbox, sources.mailbox);
        Self::register(scope, commands, config, None, Some((sources, history)))
    }

    fn register(
        scope: &ScopeHandle,
        commands: impl IntoIterator<Item = TransportCommand>,
        config: ActorConfig,
        failure: Option<&novarocks_control_runtime::obligation::WorkObligation>,
        geometry: Option<(
            novarocks_attempt::start::AttemptSources,
            novarocks_control_runtime::history::HistoryCapture,
        )>,
    ) -> Self {
        let handle_attempt_hints = geometry.is_some();
        let (runtime, actor, source) = match geometry {
            Some((sources, history)) => (
                ActorRuntime::with_history(history),
                ActorId::new(sources.actor.0.get()).unwrap(),
                ActorId::new(sources.subscription.0.get()).unwrap(),
            ),
            None => (
                ActorRuntime::new(),
                ActorId::new(1).unwrap(),
                ActorId::new(2).unwrap(),
            ),
        };
        let observed: ObservedWithdrawals = Arc::default();
        let commands = Arc::new(Mutex::new(commands.into_iter().collect()));
        let target = CoordinatorActor::Test(Box::new(WithdrawalTarget {
            observed: observed.clone(),
            commands: commands.clone(),
            handle_attempt_hints,
        }));
        let registration = match failure {
            Some(work) => runtime.register_supervised_bound_with_source_cut(
                actor,
                scope.clone(),
                target,
                config,
                work,
                source,
            ),
            None => {
                runtime.register_bound_with_source_cut(actor, scope.clone(), target, config, source)
            }
        }
        .unwrap_or_else(|(error, _)| panic!("{error}"));
        Self {
            runtime,
            registration,
            source,
            observed,
            commands,
        }
    }
    pub(crate) fn push_transport_command(
        &self,
        effect: Arc<crate::control_runtime::transport_withdrawal::AttemptEffectEnvelope>,
        guard: Option<novarocks_control_runtime::obligation::StepRegistration>,
    ) {
        self.commands.lock().unwrap().push_back((effect, guard));
    }

    pub(crate) fn reserve(&self, work: &ReportedWork) -> CausalInputObligation<CoordinatorActor> {
        self.reserve_result(work.work())
    }

    pub(crate) fn reserve_result(
        &self,
        work: &novarocks_control_runtime::obligation::WorkObligation,
    ) -> CausalInputObligation<CoordinatorActor> {
        CausalInputObligation::reserve_admitted(
            &self.runtime,
            &self.registration,
            self.source,
            InputClass::Lifecycle,
            work,
        )
        .unwrap()
    }

    pub(crate) fn registration(&self) -> &ActorRegistration {
        &self.registration
    }
    pub(crate) fn source(&self) -> ActorId {
        self.source
    }

    pub(crate) fn runtime(&self) -> &ActorRuntime<CoordinatorActor> {
        &self.runtime
    }

    pub(crate) fn command(
        &self,
        work: &novarocks_control_runtime::obligation::WorkObligation,
        action: novarocks_coordination_types::AttemptActionId,
    ) -> novarocks_control_runtime::actor_turn::EffectTicket<CoordinatorEffect> {
        let input = self.submit_command(work);
        assert!(self.runtime.poll_one(Tick(1)).unwrap());
        self.runtime
            .take_effect(
                self.registration.actor(),
                input,
                novarocks_control_runtime_core::identity::ActionId::new(action.get()).unwrap(),
            )
            .unwrap()
    }

    pub(crate) fn submit_command(
        &self,
        work: &novarocks_control_runtime::obligation::WorkObligation,
    ) -> InputId {
        self.reserve_command(work)
            .fill(CoordinatorInput::Test(1))
            .unwrap()
    }
    pub(crate) fn select_command_source_for_test(
        &self,
        work: &novarocks_control_runtime::obligation::WorkObligation,
        selected: bool,
    ) {
        let command = if selected {
            WithdrawalTarget::SELECT_COMMAND_SOURCE
        } else {
            WithdrawalTarget::REOPEN_SOURCES
        };
        let input = self
            .reserve_command(work)
            .fill(CoordinatorInput::Test(command))
            .unwrap();
        assert!(self.runtime.poll_one(Tick(1)).unwrap());
        self.runtime
            .retire_input(self.registration.actor(), input)
            .unwrap();
    }

    pub(crate) fn reserve_command(
        &self,
        work: &novarocks_control_runtime::obligation::WorkObligation,
    ) -> novarocks_control_runtime::actor_turn::ReservedInputObligation<CoordinatorActor> {
        self.runtime
            .reserve_admitted_input_for(
                &self.registration,
                self.source,
                InputClass::Lifecycle,
                work,
            )
            .unwrap()
    }
    pub(crate) fn reserve_standing(
        &self,
        work: &novarocks_control_runtime::obligation::WorkObligation,
    ) -> novarocks_control_runtime::actor_turn::StandingInputObligation<CoordinatorActor> {
        self.runtime
            .reserve_admitted_input_for(
                &self.registration,
                self.source,
                InputClass::Lifecycle,
                work,
            )
            .unwrap()
            .into_standing_input()
            .unwrap()
    }
    pub(crate) fn reserve_backend_receipt(
        &self,
        work: &novarocks_control_runtime::obligation::WorkObligation,
        key: crate::task_execution::host::transport::SendKey,
        kind: novarocks_execution_types::OperationKind,
    ) -> crate::task_execution::host::transport::BackendReceiptInput {
        crate::task_execution::host::transport::BackendReceiptInput::new(
            key,
            kind,
            self.reserve_standing(work),
        )
    }

    pub(crate) fn assert_no_result(&self) {
        assert_eq!(
            self.runtime
                .snapshot(self.registration.actor())
                .unwrap()
                .inputs,
            0
        );
    }
    pub(crate) fn consume(&self, input: InputId) -> ExecutorFact {
        let fact = self.commit(input);
        self.runtime
            .retire_input(self.registration.actor(), input)
            .unwrap();
        fact
    }
    pub(crate) fn commit(&self, input: InputId) -> ExecutorFact {
        let (actual, fact) = self.try_commit_next().expect("same original input");
        assert_eq!(actual, input);
        fact
    }

    pub(crate) fn try_commit_next(&self) -> Option<(InputId, ExecutorFact)> {
        let (input, value) = self.try_commit_attempt()?;
        let AttemptInput::Executor(fact) = value else {
            panic!("expected an original executor fact");
        };
        Some((input, fact))
    }

    pub(crate) fn try_commit_local_convergence_exit(&self) -> Option<InputId> {
        let (input, value) = self.try_commit_attempt_from(self.registration.actor())?;
        assert!(matches!(
            value,
            AttemptInput::Executor(ExecutorFact::LocalConvergenceExited)
        ));
        Some(input)
    }

    fn try_commit_attempt(&self) -> Option<(InputId, AttemptInput)> {
        self.try_commit_attempt_from(self.source)
    }

    fn try_commit_attempt_from(&self, source: ActorId) -> Option<(InputId, AttemptInput)> {
        self.try_commit_from(source, InputClass::Lifecycle)
    }

    fn try_commit_from(
        &self,
        source: ActorId,
        class: InputClass,
    ) -> Option<(InputId, AttemptInput)> {
        let (envelope, fact) = self.try_commit_envelope()?;
        assert_eq!(envelope.source, source);
        assert_eq!(envelope.class, class);
        Some((envelope.input, fact))
    }

    pub(in crate::task_execution::host) fn try_commit_envelope(
        &self,
    ) -> Option<(
        novarocks_control_runtime_core::mailbox::InputEnvelope,
        AttemptInput,
    )> {
        if self.observed.lock().unwrap().is_empty() {
            self.runtime.poll_one(Tick(1)).unwrap();
        }
        let mut observed = self.observed.lock().unwrap();
        if observed.is_empty() {
            return None;
        }
        Some(observed.remove(0))
    }
    pub(crate) fn finish(self) {
        while let Some(turn) = self.runtime.claim_host_actor() {
            turn.release(false).unwrap();
        }
        self.runtime
            .remove_actor(self.registration.actor())
            .unwrap();
        assert!(self.runtime.is_empty());
    }
}

#[tokio::test]
async fn withdrawn_send_publishes_the_original_generation_after_join() {
    assert_withdrawn_send_result(false).await;
    assert_withdrawn_send_result(true).await;
}

async fn assert_withdrawn_send_result(fail_scope: bool) {
    use crate::{
        control_runtime::transport_withdrawal::AttemptEffectEnvelope,
        task_execution::host::transport::BodyOutcome,
    };
    use novarocks_attempt::effect::{
        AttemptEffect, DispatchBatch, EffectBody, EffectClass, OperationIntent,
    };
    use novarocks_control_runtime::exit_work::{GatedNotStarted, GatedOutcome, GatedWork};
    use novarocks_coordination_types::AttemptActionId;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_execution_types::{CancelReason, CancelTask, TaskIdentity};
    use std::num::NonZeroU64;

    let fixture = Fixture::new();
    let inbox = WithdrawalInbox::new(&fixture.scope);
    let original = fixture.reported(None);
    let result = inbox.reserve(&original);
    let author = result.event_author().unwrap();
    let foreign_result = inbox.reserve(&original);
    let foreign_author = foreign_result.event_author().unwrap();
    let id = AttemptActionId::new(NonZeroU64::MIN);

    let operation_id = novarocks_execution_types::testkit::task_operation_id();
    let operation = OperationIntent::CancelTask(CancelTask::new(
        operation_id,
        TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(0x7a5c, 6), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        ),
        CancelReason::UpstreamNoLongerNeeded,
    ));
    let effect = AttemptEffectEnvelope::new(AttemptEffect {
        id,
        class: EffectClass::Settlement,
        body: EffectBody::SendBatch {
            batch: DispatchBatch {
                lane: operation.lane(),
                backend: operation.worker_process_id(),
                control_progress: true,
                operations: Box::new([operation]),
                deadline: novarocks_coordination_types::MonotonicInstant::from_origin(
                    std::time::Duration::from_secs(10),
                ),
            },
        },
    });
    let arbitration = effect.handoff().unwrap().clone();
    arbitration.withdraw();
    let panic = PanicSink::new();
    let (mut owner, exit, handoff) =
        OriginalTransportJoinObligation::prepare(original, observer(), panic.clone())
            .unwrap_or_else(|e| panic!("{}", e.error));
    let mut foreign_result = handoff
        .bind_actor_result(effect.clone(), &author, foreign_result, None)
        .expect_err("another position of the same Work cannot substitute");
    assert!(
        foreign_result
            .event_author()
            .unwrap()
            .same_binding(&foreign_author)
    );
    assert!(
        handoff
            .bind_actor_result(effect.clone(), &author, result, None)
            .is_ok()
    );
    let (staged, observe) = tokio::sync::oneshot::channel();
    let (release, wait) = tokio::sync::oneshot::channel();
    handoff
        .spawn(&Handle::current(), exit, |exit, port| async move {
            let outcome = GatedWork::new(exit, (), arbitration, panic)
                .run(
                    Generation::new(1).unwrap(),
                    ready(()),
                    |(), ()| -> Ready<()> {
                        panic!("withdrawn send must not start");
                    },
                )
                .await
                .unwrap();
            let GatedOutcome::NotStarted(reason) = outcome else {
                panic!("original send gate must report unused");
            };
            assert!(
                port.stage_actor_outcome(BodyOutcome::Unused(reason))
                    .is_ok()
            );
            assert!(
                port.stage_actor_outcome(BodyOutcome::ReceiptsRecorded)
                    .is_err()
            );
            staged.send(()).unwrap();
            wait.await.unwrap();
        })
        .unwrap();
    observe.await.unwrap();
    assert!(owner.take_actor_result().is_none());
    inbox.assert_no_result();
    assert!(!owner.try_retire().unwrap());
    release.send(()).unwrap();
    poll_fn(|cx| owner.poll_shared_completion(cx))
        .await
        .unwrap();
    assert!(!owner.try_retire().unwrap());
    if fail_scope {
        fixture.scope.fail().unwrap();
    }
    let mut returned = owner.take_actor_result().expect("actual original result");
    assert!(Arc::ptr_eq(&returned.effect, &effect));
    assert!(
        returned
            .original
            .event_author()
            .unwrap()
            .same_binding(&author)
    );
    assert!(matches!(
        returned.outcome,
        Some(BodyOutcome::Unused(GatedNotStarted::Withdrawn))
    ));
    assert!(owner.take_actor_result().is_none());
    let fact = match returned.withdrawal.take().unwrap() {
        Ok(input) if !fail_scope => inbox.consume(input),
        Err(failure) if fail_scope => {
            assert_eq!(
                failure.error,
                novarocks_control_runtime::actor_turn::ActorTurnError::ActorFailed
            );
            assert!(failure.predecessor.is_none() && failure.predecessor_input.is_none());
            inbox.assert_no_result();
            let CoordinatorInput::Attempt(value) = failure.event else {
                panic!("refusal returns the exact original attempt event");
            };
            let AttemptInput::Executor(fact) = *value else {
                panic!("refusal returns the exact original executor fact");
            };
            fact
        }
        Ok(_) => panic!("failed Scope must refuse the original event"),
        Err(failure) => panic!("{}", failure.error),
    };
    assert!(matches!(
        fact,
        ExecutorFact::Withdrawn {effect,outcome:novarocks_attempt::input::WithdrawalOutcome::DefinitelyUnsent} if effect==id
    ));
    returned.original.close_after_exit().unwrap();
    foreign_result.close_after_exit().unwrap();
    assert!(owner.try_retire().unwrap());
    fixture.scope.close_external().unwrap();
    fixture
        .ledger
        .reap_scope_ready(fixture.scope.id(), 128)
        .unwrap();
    inbox.finish();
    fixture.finish();
}

use crate::{
    control_runtime::host::{EffectSource, PendingHandoff, PreparedEffectJob, SourceProgress},
    task_execution::host::transport::AttemptCallSource,
};
use novarocks_control_runtime::actor_turn::{ActorHostTurn, EffectTicket};
use novarocks_coordination_types::AttemptActionId;

struct CallFixtureSource {
    source: Arc<Mutex<AttemptCallSource>>,
    process: Option<Arc<Mutex<AttemptCallSource>>>,
    process_pending: bool,
    scope: ScopeHandle,
    published: Arc<AtomicUsize>,
    closed: bool,
}
impl EffectSource for CallFixtureSource {
    fn prepay_result(
        &mut self,
        effect: &CoordinatorEffect,
    ) -> Option<CausalInputObligation<CoordinatorActor>> {
        let CoordinatorEffect::Attempt(effect) = effect else {
            unreachable!()
        };
        self.process_pending = effect.is_process_call();
        let source = if self.process_pending {
            self.process.as_ref().expect("original Process test source")
        } else {
            &self.source
        };
        source.lock().unwrap().prepay(effect).unwrap()
    }
    fn bind_job(
        &mut self,
        _: &ActorRuntime<CoordinatorActor>,
        _: &ActorHostTurn<CoordinatorActor>,
        ticket: &EffectTicket<CoordinatorEffect>,
        result: CausalInputObligation<CoordinatorActor>,
    ) -> PreparedEffectJob {
        let source = if self.process_pending {
            self.process.as_ref().expect("original Process test source")
        } else {
            &self.source
        };
        source.lock().unwrap().bind(ticket, result)
    }
    fn return_unclaimed_result(&mut self, result: CausalInputObligation<CoordinatorActor>) {
        let source = if self.process_pending {
            self.process.as_ref().expect("original Process test source")
        } else {
            &self.source
        };
        source.lock().unwrap().return_unclaimed(result);
    }
    fn core_consumed(&mut self, _: &[InputId]) {}
    fn transport_event(&mut self, effect: AttemptActionId, event: TransportSourceEvent) {
        let source = if effect.get() == 6 {
            self.process.as_ref().expect("original Process test source")
        } else {
            &self.source
        };
        let mut source = source.lock().unwrap();
        match event {
            TransportSourceEvent::Result(original) => {
                source
                    .accept(original)
                    .unwrap_or_else(|refused| std::panic::resume_unwind(Box::new(refused)));
                self.published.fetch_add(1, Ordering::SeqCst);
            }
            TransportSourceEvent::Retired => source.transport_retired(effect),
            original => std::panic::resume_unwind(Box::new(original)),
        }
    }
    fn owner_failed_pending(&mut self, pending: PendingHandoff) {
        std::panic::resume_unwind(Box::new(pending));
    }
    fn close_external(&mut self) {
        self.closed = true;
        self.scope.close_external().unwrap();
    }
    fn result_admission_closed(&self) -> bool {
        self.closed
    }
    fn progress_retirement(
        &mut self,
        _: &ActorRuntime<CoordinatorActor>,
        _: &ActorHostTurn<CoordinatorActor>,
        _: Tick,
        budget: usize,
    ) -> SourceProgress {
        let mut progressed = false;
        let mut units = 0;
        for source in std::iter::once(&self.source)
            .chain(self.process.iter())
            .take(budget)
        {
            units += 1;
            progressed |= source.lock().unwrap().retire_result().unwrap();
        }
        SourceProgress {
            units,
            progressed,
            more: false,
            retired: self.closed && self.scope.join_ready().unwrap(),
        }
    }
}

#[tokio::test]
async fn publication_host_returns_original_result_and_typed_failure() {
    use crate::{
        control_runtime::{
            actor::CoordinatorActorKind,
            host::{CoordinatorLanePolicy, HostBinding, HostRegistry},
            metrics::CoordinatorHostObservations,
            transport_withdrawal::AttemptEffectEnvelope,
        },
        task_execution::host::{
            publication::{AttemptPublicationOwner, OriginalHostFailure, PublicationError, tests},
            transport::{ActorTransportExecutor, AttemptCallOwner},
        },
    };
    use novarocks_attempt::{
        effect::{AttemptEffect, EffectBody, EffectClass, Publication},
        failure::AttemptFailure,
        input::{FinalTaskInfoRef, PublicationApplied},
    };
    use novarocks_control_runtime::actor_turn::ProcessClock;
    use novarocks_coordination_types::AttemptRequestToken;
    use std::{num::NonZeroU64, time::Duration};

    let fixture = Fixture::new();
    let generation = Generation::new(1).unwrap();
    let (mut parent, mut payer) = fixture
        .scope
        .reserve_next(
            generation,
            ReservationResources::work_only(),
            WorkKind::Cleanup,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Cleanup)
        .unwrap();
    let (record, mut receiver, root, plan) = tests::fixture();
    let owner = AttemptPublicationOwner::new(record, None);
    let activation = owner.activation();
    let id = |n| AttemptActionId::new(NonZeroU64::new(n).unwrap());
    let first = id(1);
    let second = id(2);
    let command = |id, publication| {
        AttemptEffectEnvelope::new(AttemptEffect {
            id,
            class: EffectClass::Publication,
            body: EffectBody::Publish(publication),
        })
    };
    let reference = FinalTaskInfoRef::new(AttemptRequestToken::new(NonZeroU64::MIN), root);
    let inbox = WithdrawalInbox::with_effect(
        &fixture.scope,
        [
            command(first, tests::batch(0, Vec::new())),
            command(second, Publication::FinalTaskInfo(reference)),
        ],
    );
    let source = Arc::new(Mutex::new(AttemptCallSource::new(
        &parent,
        &payer,
        generation,
        observer(),
        AttemptCallOwner::Publication(owner),
        inbox.reserve_result(&parent),
    )));
    let published = Arc::new(AtomicUsize::new(0));
    let host = HostRegistry::new(
        inbox.runtime.clone(),
        fixture.ledger.clone(),
        Arc::new(CoordinatorHostObservations::new(Arc::new(
            ProcessClock::default(),
        ))),
    );
    let handle = Handle::current();
    let mut exit = host
        .register(HostBinding {
            scope: fixture.scope.clone(),
            registration: inbox.registration.clone(),
            kind: CoordinatorActorKind::Test,
            config: WithdrawalInbox::CONFIG,
            policy: CoordinatorLanePolicy::attempt(),
            executor: Arc::new(ActorTransportExecutor::for_test(handle.clone())),
            source: Box::new(CallFixtureSource {
                source: source.clone(),
                process: None,
                process_pending: false,
                scope: fixture.scope.clone(),
                published: published.clone(),
                closed: false,
            }),
            transport: Some(TransportRetirements::new(
                inbox.runtime.clone(),
                inbox.registration.clone(),
                handle,
                1,
            )),
            startup: None,
            membership: None,
            local_exit: None,
            ordered_observations: None,
        })
        .unwrap_or_else(|_| panic!("original publication host"));
    let drive_host = || {
        while let Some(turn) = inbox.runtime.claim_host_actor() {
            host.drive(Tick(1), turn);
        }
    };
    let commands = [inbox.submit_command(&parent), inbox.submit_command(&parent)];
    assert!(inbox.runtime.poll_one(Tick(1)).unwrap());
    for (index, expected) in [first, second].into_iter().enumerate() {
        tokio::time::timeout(Duration::from_secs(2), async {
            while published.load(Ordering::SeqCst) <= index {
                drive_host();
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(published.load(Ordering::SeqCst), index + 1);
        assert!(!source.lock().unwrap().retire_result().unwrap());
        let (_, ExecutorFact::PublicationApplied { effect, result }) =
            inbox.try_commit_next().unwrap()
        else {
            panic!("same original publication result");
        };
        assert_eq!(effect, expected);
        if expected == first {
            assert_eq!(
                result.unwrap(),
                PublicationApplied::ProtocolBatch { published: true }
            );
            assert!(
                receiver
                    .take_changes(activation, root, plan)
                    .unwrap()
                    .unwrap()
                    .is_initial()
            );
        } else {
            let Err(AttemptFailure::Host(failure)) = result else {
                panic!("original typed publication failure");
            };
            assert_eq!(failure.original.0.get(), effect.get());
            assert!(matches!(
                source.lock().unwrap().take_failure(failure.original),
                Some(OriginalHostFailure::Publication(
                    PublicationError::MissingProfileObserver
                ))
            ));
        }
        inbox
            .runtime
            .retire_input(inbox.registration.actor(), commands[index])
            .unwrap();
        drive_host();
    }
    let publisher = {
        let mut original = source.lock().unwrap();
        assert!(original.close_idle().unwrap());
        original
            .take_drained_owner()
            .expect("original publication role retired")
    };
    drop(publisher);
    parent.body_exited().unwrap();
    parent.captures_exited().unwrap();
    payer.finish().unwrap();
    fixture.scope.reap_ready(128).unwrap();
    exit.request_close().unwrap();
    drive_host();
    tokio::time::timeout(Duration::from_secs(1), exit.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(host.is_empty() && inbox.runtime.is_empty() && fixture.ledger.is_empty());
}

#[tokio::test]
async fn read_confirmation_host_holds_the_exact_stream_through_executor_capture_exit() {
    use crate::{
        control_runtime::{
            actor::CoordinatorActorKind,
            host::{CoordinatorLanePolicy, HostBinding, HostRegistry},
            metrics::CoordinatorHostObservations,
            transport_withdrawal::AttemptEffectEnvelope,
        },
        task_execution::host::{
            observations::{
                ObservationBudget, ObservationError, OrderedObservationInput, RootControlBinding,
                StreamKey,
                tests::{Bank, ManualClock},
            },
            transport::{ActorTransportExecutor, AttemptCallOwner},
        },
    };
    use novarocks_attempt::{
        effect::{AttemptEffect, EffectBody, EffectClass},
        input::ReceptionCoverage,
    };
    use novarocks_control_runtime::actor_turn::ProcessClock;
    use novarocks_control_runtime_core::owned_storage::OwnedSlotKind;
    use novarocks_coordination_types::{
        AttemptActivationIdentity, AttemptRequestToken, MonotonicInstant,
    };
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_execution_types::{NodeExecutionRef, TaskIdentity};
    use std::{num::NonZeroU64, time::Duration};

    let fixture = Fixture::new();
    let generation = Generation::new(1).unwrap();
    let budget = ObservationBudget {
        queued_frames: 1,
        total_positions: 3,
        max_frame_bytes: 1024,
        total_bytes: 1536,
        control_bytes: 512,
    };
    let (mut parent, mut payer) = fixture
        .scope
        .reserve_next(
            generation,
            ReservationResources::new(
                ResourceVector::default(),
                OwnedSlotNeed {
                    work_headers: 1,
                    inputs: budget.total_positions,
                    ..Default::default()
                },
            ),
            WorkKind::Cleanup,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Cleanup)
        .unwrap();
    parent.start().unwrap();
    let positions = (0..budget.total_positions)
        .map(|_| {
            let mut original = payer.take_position(OwnedSlotKind::Input).unwrap();
            original.bind().unwrap();
            original
        })
        .collect();
    let execution = QueryExecutionId::new(QueryId::new(11, 1), AttemptId::new(1).unwrap()).unwrap();
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let node_execution = NodeExecutionRef::new(
        execution,
        novarocks_cluster_types::testkit::coordinator_process_id(),
        backend,
    );
    let key = StreamKey {
        node_execution,
        generation: NonZeroU64::MIN,
    };
    let token = AttemptRequestToken::new(NonZeroU64::MIN);
    let now = MonotonicInstant::from_origin(Duration::ZERO);
    let effect = AttemptEffectEnvelope::new(AttemptEffect {
        id: AttemptActionId::new(NonZeroU64::MIN),
        class: EffectClass::Settlement,
        body: EffectBody::ConfirmReadState {
            token,
            node_execution,
            generation: key.generation,
            requested_at: now,
        },
    });
    let inbox = WithdrawalInbox::with_effect(&fixture.scope, [effect]);
    let root = TaskIdentity::new(
        execution,
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        backend,
    );
    let binding = RootControlBinding::for_registered_source(
        inbox.registration.clone(),
        AttemptActivationIdentity::from_parts(1, execution, 1),
        root,
    )
    .unwrap();
    let bank = Bank::make(budget, positions, binding.clone());
    let observation_source = ActorId::new(4).unwrap();
    let standing = |class| {
        inbox
            .runtime
            .reserve_admitted_input_for(&inbox.registration, observation_source, class, &parent)
            .unwrap()
            .into_standing_input()
            .unwrap()
    };
    let ingress = OrderedObservationInput::new(
        standing(InputClass::Lifecycle),
        standing(InputClass::Control),
        bank.clone(),
        binding,
        Arc::new(ManualClock::default()),
        |input| CoordinatorInput::Attempt(Box::new(input)),
        Waker::noop().clone(),
    )
    .unwrap();
    ingress.register_stream(key).unwrap();
    let source = Arc::new(Mutex::new(AttemptCallSource::new(
        &parent,
        &payer,
        generation,
        observer(),
        AttemptCallOwner::ReadConfirmation(ingress.clone()),
        inbox.reserve_result(&parent),
    )));
    let published = Arc::new(AtomicUsize::new(0));
    let host = HostRegistry::new(
        inbox.runtime.clone(),
        fixture.ledger.clone(),
        Arc::new(CoordinatorHostObservations::new(Arc::new(
            ProcessClock::default(),
        ))),
    );
    let handle = Handle::current();
    let mut exit = host
        .register(HostBinding {
            scope: fixture.scope.clone(),
            registration: inbox.registration.clone(),
            kind: CoordinatorActorKind::Test,
            config: WithdrawalInbox::CONFIG,
            policy: CoordinatorLanePolicy::attempt(),
            executor: Arc::new(ActorTransportExecutor::for_test(handle.clone())),
            source: Box::new(CallFixtureSource {
                source: source.clone(),
                process: None,
                process_pending: false,
                scope: fixture.scope.clone(),
                published: published.clone(),
                closed: false,
            }),
            transport: Some(TransportRetirements::new(
                inbox.runtime.clone(),
                inbox.registration.clone(),
                handle,
                1,
            )),
            startup: None,
            membership: None,
            local_exit: None,
            ordered_observations: None,
        })
        .unwrap_or_else(|_| panic!("original confirmation host"));
    let drive = || {
        while let Some(turn) = inbox.runtime.claim_host_actor() {
            host.drive(Tick(1), turn);
        }
    };
    let command = inbox.submit_command(&parent);
    assert!(inbox.runtime.poll_one(Tick(1)).unwrap());
    drive();
    ingress.job_closed(key).unwrap();
    assert_eq!(ingress.retire_stream(key), Err(ObservationError::Busy));
    inbox
        .runtime
        .retire_input(inbox.registration.actor(), command)
        .unwrap();

    tokio::time::timeout(Duration::from_secs(2), async {
        while published.load(Ordering::SeqCst) == 0 {
            drive();
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let (_, ExecutorFact::ReadState(snapshot)) = inbox.try_commit_next().unwrap() else {
        panic!("same original confirmation");
    };
    assert_eq!(
        (
            snapshot.node_execution,
            snapshot.generation,
            snapshot.request
        ),
        (node_execution, key.generation, token)
    );
    assert_eq!(snapshot.snapshot_at, now);
    assert_eq!(
        snapshot.received_through_snapshot,
        ReceptionCoverage::Complete
    );
    assert!(snapshot.closed);

    tokio::time::timeout(Duration::from_secs(2), async {
        while !source.lock().unwrap().close_idle().unwrap() {
            drive();
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    ingress.retire_stream(key).unwrap();
    ingress.close_after_exit().unwrap();
    bank.retire_positions();
    let original = source.lock().unwrap().take_drained_owner().unwrap();
    drop(original);
    parent.body_exited().unwrap();
    parent.captures_exited().unwrap();
    payer.finish().unwrap();
    fixture.scope.reap_ready(128).unwrap();
    exit.request_close().unwrap();
    drive();
    tokio::time::timeout(Duration::from_secs(2), exit.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(host.is_empty() && inbox.runtime.is_empty() && fixture.ledger.is_empty());
}

#[tokio::test]
async fn original_header_dispatch_and_settlement_share_one_retained_fact_position() {
    use crate::{
        control_runtime::{
            actor::CoordinatorActorKind,
            host::{CoordinatorLanePolicy, HostBinding, HostRegistry},
            membership::FrozenMember,
            metrics::CoordinatorHostObservations,
            transport_withdrawal::AttemptEffectEnvelope,
        },
        task_execution::host::transport::{
            ActorTransportExecutor, AttemptCallOwner, AttemptCallSource, AttemptProcessObserver,
        },
    };
    use novarocks_attempt::effect::{AttemptEffect, EffectBody, EffectClass};
    use novarocks_attempt::port_output::{AttemptTerminal, AttemptToLogical, AttemptToLogicalBody};
    use novarocks_cluster_types::WorkerProcessId;
    use novarocks_control_runtime::actor_turn::{Clock, ProcessClock};
    use novarocks_coordination_types::{
        AttemptActionId, AttemptConvergenceClosure, AttemptIssueSettlement,
        AttemptNodeExecutionConvergence, AttemptRequestToken, MonotonicInstant,
    };
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
    use novarocks_execution_types::{
        NodeExecutionRef, OperationKind, OperationOutcome, RuntimeEndpoint,
    };
    use std::{num::NonZeroU64, time::Duration};

    use novarocks_query::api::{
        WorkerProcessObservation, WorkerProcessObservationPort, WorkerTopologyError,
    };

    struct FrozenProcess {
        original: NodeExecutionRef,
        endpoint: RuntimeEndpoint,
        replacement: WorkerProcessId,
    }
    impl WorkerProcessObservationPort for FrozenProcess {
        fn observe_process_at_endpoint(
            &self,
            expected: WorkerProcessId,
            endpoint: &RuntimeEndpoint,
        ) -> Result<WorkerProcessObservation, WorkerTopologyError> {
            assert_eq!(expected, self.original.worker_process_id());
            assert_eq!(endpoint, &self.endpoint);
            Ok(WorkerProcessObservation::Replaced {
                current_process: self.replacement,
            })
        }
    }
    struct SampleClock;
    impl Clock for SampleClock {
        fn now(&self) -> Tick {
            Tick(1)
        }
    }

    use crate::control_runtime::host::{EffectBindRefusal, EffectExecutor, PreparedEffectBinding};

    use crate::task_execution::host::port::facts::{
        AttemptFactBank, FactPositionLoanObligation, FactRole,
    };
    use novarocks_coordination_types::logical_port::{
        AttemptToLogical as CanonicalMessage, AttemptToLogicalBody as CanonicalBody,
    };
    use std::task::Wake;

    struct HostWake {
        runtime: ActorRuntime<CoordinatorActor>,
        registration: ActorRegistration,
    }
    impl Wake for HostWake {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            let _ = self.runtime.notify_host_actor(&self.registration);
        }
    }
    // The receiving actor is deliberately a scripted carrier, not a second
    // logical policy engine. Every reply uses an actual same-LP effect ticket.
    struct LogicalReceiver {
        attempt: ActorId,
        seen: Arc<Mutex<Vec<CanonicalMessage>>>,
    }
    impl TestActor for LogicalReceiver {
        fn handle(
            &mut self,
            _: Tick,
            envelope: InputEnvelope,
            input: CoordinatorInput,
            step: &mut ActorStep<'_, CoordinatorEffect>,
        ) {
            assert!(step.charge(1));
            assert_eq!(envelope.source, self.attempt);
            let CoordinatorInput::Logical(input) = input else {
                panic!("original final LP inlet")
            };
            let novarocks_logical_execution::input::LogicalInput::AttemptPort(message) = *input
            else {
                unreachable!()
            };
            assert_eq!(envelope.class, InputClass::Lifecycle);
            self.seen.lock().unwrap().push(*message);
        }
    }
    struct LogicalReceivingSource {
        scope: ScopeHandle,
        closing: bool,
    }
    impl EffectSource for LogicalReceivingSource {
        fn prepay_result(
            &mut self,
            _: &CoordinatorEffect,
        ) -> Option<CausalInputObligation<CoordinatorActor>> {
            unreachable!("the original script ticket is completed before Host indexing")
        }
        fn bind_job(
            &mut self,
            _: &ActorRuntime<CoordinatorActor>,
            _: &ActorHostTurn<CoordinatorActor>,
            _: &EffectTicket<CoordinatorEffect>,
            _: CausalInputObligation<CoordinatorActor>,
        ) -> PreparedEffectJob {
            unreachable!()
        }
        fn return_unclaimed_result(&mut self, _: CausalInputObligation<CoordinatorActor>) {
            unreachable!()
        }
        fn core_consumed(&mut self, _: &[InputId]) {}
        fn owner_failed_pending(&mut self, _: PendingHandoff) {
            unreachable!()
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
            turn: &ActorHostTurn<CoordinatorActor>,
            _: Tick,
            budget: usize,
        ) -> SourceProgress {
            SourceProgress {
                units: usize::from(budget != 0),
                progressed: false,
                more: budget == 0 && self.closing,
                retired: budget != 0
                    && self.closing
                    && runtime
                        .snapshot(turn.registration().actor())
                        .unwrap()
                        .inputs
                        == 0
                    && self.scope.join_ready().unwrap(),
            }
        }
    }
    struct Row {
        job: Option<PreparedEffectJob>,
    }
    struct PortCalls {
        scope: ScopeHandle,
        calls: [Arc<Mutex<AttemptCallSource>>; 1],
        process: Arc<Mutex<AttemptCallSource>>,

        bank: Arc<AttemptFactBank>,

        executor: ActorTransportExecutor,
        published: Arc<AtomicUsize>,
        loan: Option<FactPositionLoanObligation>,
        selected: Option<FactRole>,
        rows: [Option<Row>; 1],
        next: usize,
        closed: bool,
    }
    impl EffectSource for PortCalls {
        fn prepay_result(
            &mut self,
            effect: &CoordinatorEffect,
        ) -> Option<CausalInputObligation<CoordinatorActor>> {
            let CoordinatorEffect::Attempt(effect) = effect else {
                unreachable!()
            };
            self.selected = FactRole::for_protocol_effect(&effect.protocol.body);
            let Some(role) = self.selected else {
                return self.process.lock().unwrap().prepay(effect).unwrap();
            };
            if self.rows[role.index()].is_some() {
                return None;
            }
            let loan = self.bank.try_loan(role)?;
            let result = self.calls[role.index()]
                .lock()
                .unwrap()
                .prepay(effect)
                .unwrap()?;
            assert!(self.loan.replace(loan).is_none());
            Some(result)
        }
        fn bind_job(
            &mut self,
            _: &ActorRuntime<CoordinatorActor>,
            _: &ActorHostTurn<CoordinatorActor>,
            ticket: &EffectTicket<CoordinatorEffect>,
            result: CausalInputObligation<CoordinatorActor>,
        ) -> PreparedEffectJob {
            assert!(self.selected.is_none());
            self.process.lock().unwrap().bind(ticket, result)
        }
        fn try_bind_effect(
            &mut self,
            runtime: &ActorRuntime<CoordinatorActor>,
            turn: &ActorHostTurn<CoordinatorActor>,
            ticket: &EffectTicket<CoordinatorEffect>,
            result: CausalInputObligation<CoordinatorActor>,
        ) -> Result<PreparedEffectBinding, EffectBindRefusal> {
            let Some(role) = self.selected else {
                return Ok(PreparedEffectBinding::Job(
                    self.bind_job(runtime, turn, ticket, result),
                ));
            };
            let CoordinatorEffect::Attempt(effect) = &ticket.effect else {
                unreachable!()
            };
            let original = match &effect.protocol.body {
                EffectBody::Port(original) => original,
                _ => unreachable!(),
            };
            let message = novarocks_attempt::port_projection::project_attempt_message(
                original,
                &mut |_| None,
                &mut |_, _, _| None,
            )
            .unwrap();
            let mut job = self.calls[role.index()]
                .lock()
                .unwrap()
                .bind(ticket, result);
            let transport = job.transport.take();
            let row = Row { job: Some(job) };
            assert!(self.rows[role.index()].replace(row).is_none());
            self.loan
                .take()
                .unwrap()
                .publish_now(runtime, ticket, message)
                .unwrap();
            // The complete SAME job is retained before current-ticket commit.
            // The original Host tracks its Join before this Source can launch it.
            Ok(PreparedEffectBinding::Retained { transport })
        }
        fn return_unclaimed_result(&mut self, result: CausalInputObligation<CoordinatorActor>) {
            drop(self.loan.take());
            match self.selected {
                Some(role) => self.calls[role.index()]
                    .lock()
                    .unwrap()
                    .return_unclaimed(result),
                None => self.process.lock().unwrap().return_unclaimed(result),
            }
        }
        fn core_consumed(&mut self, _: &[InputId]) {}
        fn transport_event(&mut self, action: AttemptActionId, event: TransportSourceEvent) {
            let call = if action.get() == 6 {
                &self.process
            } else {
                &self.calls[FactRole::Lifecycle.index()]
            };
            let mut call = call.lock().unwrap();
            match event {
                TransportSourceEvent::Result(original) => {
                    call.accept(original)
                        .unwrap_or_else(|refused| std::panic::resume_unwind(Box::new(refused)));
                    {
                        self.published.fetch_add(1, Ordering::SeqCst);
                    }
                }
                TransportSourceEvent::Retired => call.transport_retired(action),
                original => std::panic::resume_unwind(Box::new(original)),
            }
        }
        fn owner_failed_pending(&mut self, original: PendingHandoff) {
            std::panic::resume_unwind(Box::new(original));
        }
        fn close_external(&mut self) {
            self.closed = true;
            self.scope.close_external().unwrap();
        }
        fn result_admission_closed(&self) -> bool {
            self.closed
        }
        fn progress_retirement(
            &mut self,
            _: &ActorRuntime<CoordinatorActor>,
            _: &ActorHostTurn<CoordinatorActor>,
            _: Tick,
            budget: usize,
        ) -> SourceProgress {
            let mut units = 0;
            let mut progressed = false;
            while units < budget.min(self.rows.len() + 1) {
                let index = self.next;
                self.next = (self.next + 1) % (self.rows.len() + 1);
                units += 1;
                if index < self.rows.len() {
                    if let Some(row) = &mut self.rows[index]
                        && let Some(job) = row.job.take()
                    {
                        match self.executor.handoff(job) {
                            Ok(()) => {
                                self.rows[index] = None;
                                progressed = true;
                            }
                            Err(job) => row.job = Some(job),
                        }
                    }
                    progressed |= self.calls[index].lock().unwrap().retire_result().unwrap();
                } else {
                    progressed |= self.process.lock().unwrap().retire_result().unwrap();
                }
            }
            SourceProgress {
                units,
                progressed,
                more: progressed,
                retired: self.closed && self.scope.join_ready().unwrap(),
            }
        }
    }

    let fixture = Fixture::new();
    let generation = Generation::new(1).unwrap();
    let (mut parent, mut payer) = fixture
        .scope
        .reserve_next(
            generation,
            ReservationResources::work_only(),
            WorkKind::Cleanup,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Cleanup)
        .unwrap();
    let node_execution = NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(9, 11), AttemptId::new(1).unwrap()).unwrap(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let operation_id = novarocks_execution_types::testkit::task_operation_id();

    let activation = novarocks_coordination_types::AttemptActivationIdentity::from_parts(
        1,
        node_execution.query_execution_id(),
        1,
    );
    let id = |number| NonZeroU64::new(number).unwrap();
    let port = |number, body| AttemptToLogical {
        activation,
        action: AttemptActionId::new(id(number)),
        body,
    };
    let token = |number| AttemptRequestToken::new(id(number));
    let dispatch = |number, settlement| {
        AttemptEffectEnvelope::new(AttemptEffect {
            id: AttemptActionId::new(id(number)),
            class: EffectClass::Settlement,
            body: EffectBody::Port(port(
                number,
                AttemptToLogicalBody::HeaderDispatch {
                    node_execution,
                    operation_id,
                    send: AttemptActionId::new(id(5)),
                    settlement,
                },
            )),
        })
    };
    let first = dispatch(1, AttemptIssueSettlement::TransportOwned);
    let second = dispatch(2, AttemptIssueSettlement::DefinitelyUnsent);
    let refusal = novarocks_attempt::failure::AttemptFailure::TaskProtocol(Box::new(
        novarocks_attempt::error::TaskExecutionError::PreReadyHeaderRejected {
            prior_unknown: false,
            node_execution,
            operation_id,
            rejection: novarocks_execution_types::operation::OperationResult::Verdict {
                outcome: OperationOutcome::IdentityMismatch,
                detail: None,
                acknowledgement: None,
            },
        },
    ));
    let sample = AttemptEffectEnvelope::new(AttemptEffect {
        id: AttemptActionId::new(id(6)),
        class: EffectClass::Settlement,
        body: EffectBody::ObserveProcess {
            request: token(6),
            node_execution,
        },
    });
    let terminal = AttemptEffectEnvelope::new(AttemptEffect {
        id: AttemptActionId::new(id(7)),
        class: EffectClass::Settlement,
        body: EffectBody::Port(port(
            7,
            AttemptToLogicalBody::AttemptTerminal(AttemptTerminal::Failed(refusal)),
        )),
    });
    let closure = Arc::new(AttemptConvergenceClosure::Evidence(vec![(
        node_execution,
        AttemptNodeExecutionConvergence::NeverEstablished,
    )]));
    let progress = |id, local_exited, closure, lifecycle_runtime_filters| {
        AttemptEffectEnvelope::new(AttemptEffect {
            id: AttemptActionId::new(NonZeroU64::new(id).unwrap()),
            class: EffectClass::Reply,
            body: EffectBody::Port(port(
                id,
                AttemptToLogicalBody::ConvergenceProgress {
                    local_exited,
                    closure,
                    lifecycle_runtime_filters,
                },
            )),
        })
    };
    let selection = Arc::new(novarocks_coordination_types::RuntimeFilterDiagnostic {
        complete: false,
        contributions: Vec::new(),
    });
    let remote = progress(8, false, Some(closure.clone()), None);
    let local = progress(9, true, None, Some(selection.clone()));
    let mailbox = [10, 8, 8, 8];
    let inbox = WithdrawalInbox::with_commands(
        &fixture.scope,
        [first, second, sample, terminal, remote, local].map(|effect| (effect, None)),
        mailbox,
    );
    let runtime = &inbox.runtime;
    let logical_scope = fixture.ledger.open_scope_next(None, generation).unwrap();
    let (mut logical_work, mut logical_payer) = logical_scope
        .reserve_next(
            generation,
            ReservationResources::work_only(),
            WorkKind::Settlement,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Settlement)
        .unwrap();
    logical_work.start().unwrap();
    let logical_seen = Arc::new(Mutex::new(Vec::new()));

    let config = ActorConfig {
        mailbox: [16; 4],
        max_batches: 16,
        max_effects_per_step: 1,
        max_dependencies_per_effect: 0,
        turn_budget: 12,
        max_step_work: 2,
    };
    let logical = runtime
        .register_bound(
            ActorId::new(31).unwrap(),
            logical_scope.clone(),
            CoordinatorActor::Test(Box::new(LogicalReceiver {
                attempt: inbox.registration.actor(),
                seen: logical_seen.clone(),
            })),
            config,
        )
        .unwrap_or_else(|(error, _)| panic!("same actual LP carrier actor: {error:?}"));
    let ap_wake = Waker::from(Arc::new(HostWake {
        runtime: runtime.clone(),
        registration: inbox.registration.clone(),
    }));
    let lp_wake = Waker::from(Arc::new(HostWake {
        runtime: runtime.clone(),
        registration: logical.clone(),
    }));
    let bank = AttemptFactBank::reserve(
        runtime,
        &logical,
        &inbox.registration,
        activation,
        &logical_work,
        ap_wake.clone(),
        lp_wake,
    )
    .unwrap();
    let calls = FactRole::ALL.map(|role| {
        Arc::new(Mutex::new(AttemptCallSource::new(
            &parent,
            &payer,
            generation,
            observer(),
            AttemptCallOwner::LogicalPort(role),
            CausalInputObligation::reserve_admitted(
                runtime,
                &inbox.registration,
                logical.actor(),
                InputClass::Lifecycle,
                &parent,
            )
            .unwrap(),
        )))
    });

    let endpoint = RuntimeEndpoint::new("127.0.0.1", 1701).unwrap();
    let replacement = novarocks_cluster_types::testkit::worker_process_id();
    let processes = Arc::new(FrozenProcess {
        original: node_execution,
        endpoint: endpoint.clone(),
        replacement,
    });
    let members: Arc<[FrozenMember]> = Arc::from([FrozenMember {
        node_execution,
        endpoint,
        observation: None,
    }]);
    let process_source = ActorId::new(3).unwrap();
    let process = Arc::new(Mutex::new(AttemptCallSource::new(
        &parent,
        &payer,
        generation,
        observer(),
        AttemptCallOwner::Process(Arc::new(AttemptProcessObserver::new(
            processes.clone(),
            members.clone(),
            Arc::new(SampleClock),
        ))),
        CausalInputObligation::reserve_admitted(
            &inbox.runtime,
            &inbox.registration,
            process_source,
            InputClass::Lifecycle,
            &parent,
        )
        .unwrap(),
    )));
    let published = Arc::new(AtomicUsize::new(0));
    let host = HostRegistry::new(
        inbox.runtime.clone(),
        fixture.ledger.clone(),
        Arc::new(CoordinatorHostObservations::new(Arc::new(
            ProcessClock::default(),
        ))),
    );
    let handle = Handle::current();
    let mut host_exit = host
        .register(HostBinding {
            scope: fixture.scope.clone(),
            registration: inbox.registration.clone(),
            kind: CoordinatorActorKind::Test,
            config: ActorConfig {
                mailbox,
                ..WithdrawalInbox::CONFIG
            },
            policy: CoordinatorLanePolicy::attempt(),
            executor: Arc::new(ActorTransportExecutor::for_test(handle.clone())),
            source: Box::new(PortCalls {
                scope: fixture.scope.clone(),
                calls: calls.clone(),
                process: process.clone(),

                bank: bank.clone(),

                executor: ActorTransportExecutor::for_test(handle.clone()),
                published: published.clone(),
                loan: None,
                selected: None,
                rows: std::array::from_fn(|_| None),
                next: 0,
                closed: false,
            }),
            transport: Some(TransportRetirements::new(
                inbox.runtime.clone(),
                inbox.registration.clone(),
                handle.clone(),
                1,
            )),
            startup: None,

            membership: None,
            local_exit: None,
            ordered_observations: None,
        })
        .unwrap_or_else(|_| panic!("original QA host registration"));
    let actual_ap_exit = host_exit.observe_actual_exit();
    let mut logical_exit = host
        .register(HostBinding {
            scope: logical_scope.clone(),
            registration: logical.clone(),
            kind: CoordinatorActorKind::Test,
            config,
            policy: CoordinatorLanePolicy::logical(),
            source: Box::new(LogicalReceivingSource {
                scope: logical_scope.clone(),
                closing: false,
            }),
            executor: Arc::new(ActorTransportExecutor::for_test(handle)),
            transport: None,
            startup: None,

            membership: None,
            local_exit: None,
            ordered_observations: None,
        })
        .unwrap_or_else(|_| panic!("actual LP receiving Host and Source"));
    let submit_pair = || {
        let commands = [inbox.submit_command(&parent), inbox.submit_command(&parent)];
        assert!(inbox.runtime.poll_one(Tick(1)).unwrap());
        commands
    };
    let retire_commands = |commands: &[InputId]| {
        for input in commands {
            inbox
                .runtime
                .retire_input(inbox.registration.actor(), *input)
                .unwrap();
        }
    };
    let drive_host = || {
        bank.progress(3, false, false).unwrap();
        while inbox.runtime.poll_one(Tick(1)).unwrap() {}
        while let Some(turn) = inbox.runtime.claim_host_actor() {
            host.drive(Tick(1), turn);
        }
    };
    let await_reply = |count| {
        let published = &published;
        let drive_host = &drive_host;
        async move {
            tokio::time::timeout(Duration::from_secs(2), async {
                while published.load(Ordering::SeqCst) < count {
                    drive_host();
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }
    };
    let await_fact = |number: u64| {
        let drive_host = &drive_host;
        let seen = &logical_seen;
        async move {
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    drive_host();
                    if let Some(original) = seen
                        .lock()
                        .unwrap()
                        .iter()
                        .find(|m| m.action.get() == number)
                        .cloned()
                    {
                        break original;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap()
        }
    };
    let commands = submit_pair();
    let first = await_fact(1).await;
    let second = await_fact(2).await;
    for (message, expected) in [
        (first, AttemptIssueSettlement::TransportOwned),
        (second, AttemptIssueSettlement::DefinitelyUnsent),
    ] {
        assert!(
            matches!(message.body,CanonicalBody::HeaderDispatch {node_execution:p,operation_id:o,send,settlement} if p==node_execution&&o==operation_id&&send.get()==5&&settlement==expected)
        );
    }
    assert_eq!(
        logical_seen
            .lock()
            .unwrap()
            .iter()
            .map(|message| message.action.get())
            .collect::<Vec<_>>(),
        vec![1, 2]
    );
    await_reply(2).await;
    retire_commands(&commands);
    drive_host();
    let sample_command = inbox.submit_command(&parent);
    assert!(inbox.runtime.poll_one(Tick(1)).unwrap());
    await_reply(3).await;
    assert!(matches!(inbox.try_commit_attempt_from(process_source),
        Some((_, AttemptInput::Executor(ExecutorFact::ProcessSnapshot {
            request, node_execution: exact, sampled_at,
            observation: novarocks_attempt::input::MembershipObservation::ExactReplacement(observed),
        }))) if request == token(6) && exact == node_execution && observed == replacement
            && sampled_at == MonotonicInstant::from_origin(Duration::from_nanos(1))));
    inbox
        .runtime
        .retire_input(inbox.registration.actor(), sample_command)
        .unwrap();
    drive_host();
    let terminal_command = inbox.submit_command(&parent);
    assert!(inbox.runtime.poll_one(Tick(1)).unwrap());
    await_reply(4).await;
    let terminal_fact = await_fact(7).await;
    let CanonicalBody::AttemptTerminal(
        novarocks_coordination_types::logical_port::AttemptTerminal::Failed(failure),
    ) = terminal_fact.body
    else {
        panic!("original typed refusal actual handoff")
    };
    assert_eq!(
        failure.input().site(),
        novarocks_query::execution_error::ExecutionFailureSite::Operation {
            node_execution,
            operation_id,
            kind: OperationKind::CreationHeader
        }
    );
    inbox
        .runtime
        .retire_input(inbox.registration.actor(), terminal_command)
        .unwrap();
    drive_host();
    inbox.assert_no_result();
    let remote_command = inbox.submit_command(&parent);
    assert!(inbox.runtime.poll_one(Tick(1)).unwrap());
    await_reply(5).await;
    let original_remote = await_fact(8).await;
    assert!(
        matches!(&original_remote.body, CanonicalBody::ConvergenceProgress {
        local_exited: false, closure: Some(original), lifecycle_runtime_filters: None,
    } if Arc::ptr_eq(original, &closure))
    );
    assert!(
        !*actual_ap_exit.borrow(),
        "positive remote metadata is not actual Source exit"
    );
    retire_commands(&[remote_command]);
    let local_command = inbox.submit_command(&parent);
    assert!(inbox.runtime.poll_one(Tick(1)).unwrap());
    await_reply(6).await;
    let original_local = await_fact(9).await;
    assert!(
        matches!(&original_local.body, CanonicalBody::ConvergenceProgress {
        local_exited: true, closure: None, lifecycle_runtime_filters: Some(original),
    } if Arc::ptr_eq(original, &selection))
    );
    assert!(
        !*actual_ap_exit.borrow(),
        "original parent/capture boundary remains independent"
    );
    retire_commands(&[local_command]);
    drive_host();
    inbox.assert_no_result();
    let process_owner = {
        let mut sample_owner = process.lock().unwrap();
        assert!(sample_owner.close_idle().unwrap());
        sample_owner
            .take_drained_owner()
            .expect("original Process owner retired")
    };
    drop(process_owner);
    for call in &calls {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                drive_host();
                if call.lock().unwrap().close_idle().unwrap() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let original = call
            .lock()
            .unwrap()
            .take_drained_owner()
            .expect("same final call owner after actual Join");
        drop(original);
    }

    host_exit.request_close().unwrap();
    drive_host();
    {
        let mut waiting = Box::pin(host_exit.wait());
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        drive_host();
        assert!(futures::poll!(waiting.as_mut()).is_pending());
    }
    assert!(!*actual_ap_exit.borrow());
    parent.body_exited().unwrap();
    parent.captures_exited().unwrap();
    payer.finish().unwrap();
    fixture.scope.reap_ready(128).unwrap();
    inbox
        .runtime
        .notify_host_actor(&inbox.registration)
        .unwrap();
    drive_host();
    tokio::time::timeout(Duration::from_secs(1), host_exit.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(*actual_ap_exit.borrow());
    assert!(
        matches!(&original_remote.body, CanonicalBody::ConvergenceProgress { closure: Some(original), .. } if Arc::ptr_eq(original, &closure))
    );
    assert!(
        matches!(&original_local.body, CanonicalBody::ConvergenceProgress { lifecycle_runtime_filters: Some(original), .. } if Arc::ptr_eq(original, &selection))
    );

    bank.original_producer_exited();
    let mut closed = false;
    for _ in 0..16 {
        while runtime.poll_one(Tick(1)).unwrap() {}
        while let Some(turn) = runtime.claim_host_actor() {
            host.drive(Tick(1), turn);
        }
        closed = bank.progress(3, true, false).unwrap().complete;
        if closed {
            break;
        }
    }
    assert!(closed && bank.is_closed());
    drop(bank);
    logical_work.body_exited().unwrap();
    logical_work.captures_exited().unwrap();
    logical_payer.finish().unwrap();
    logical_scope.close_external().unwrap();
    fixture
        .ledger
        .reap_scope_ready(logical_scope.id(), 128)
        .unwrap();
    logical_exit.request_close().unwrap();
    while let Some(turn) = runtime.claim_host_actor() {
        host.drive(Tick(1), turn);
    }
    tokio::time::timeout(Duration::from_secs(1), logical_exit.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(host.is_empty() && runtime.is_empty() && fixture.ledger.is_empty());
}

/// Passive test observation of the SAME retained Join, including its actual
/// completed fact. It grants no start, cancellation, result or exit authority.
pub(crate) fn original_transport_join_id(
    original: &OriginalTransportJoinObligation,
) -> Option<tokio::task::Id> {
    let state = original
        .role
        .joined
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    state
        .join
        .as_ref()
        .map(tokio::task::JoinHandle::id)
        .or_else(|| state.facts)
}
