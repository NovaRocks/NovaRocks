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

//! Task identity, registration notification and failure projection over the
//! shared runtime's single continuation-custody implementation.

use crate::{
    control_runtime::{
        actors::{WorkerAction, WorkerActor},
        failure::ScopePublicationsDrained,
    },
    task_port::TaskRuntimePort,
};
pub(crate) use novarocks_control_runtime::continuation::ContinuationPhase as SettlementPhase;
use novarocks_control_runtime::{
    actor_turn::{ActorRuntime, ActorTurnError, EffectTicket, FailurePublicationSession},
    completion::ReportSlot,
    continuation::{ContinuationDispatch, ContinuationSlot, InvocationResult, RegistrationToken},
    obligation::{ReservationObligation, WorkObligation},
    publication::PublishedReply,
    transaction::{RuntimeError, ScopeHandle},
};
use novarocks_control_runtime_core::{
    identity::{ActorId, ScopeId, ScopedWorkRef, WorkId},
    scope::ScopeError,
};
use novarocks_execution::{
    runtime::execution_health::{ExecutionExitOrigin, ExecutionHealth},
    runtime::task::ExecutionFailure,
};
use novarocks_execution_types::{
    AcceptedTaskConclusion, SettledContinuation, SettlementCapability, SettlementPermit,
    TaskFailurePhase, TaskIdentity,
    failure::{FailureClass, FailureFact},
};
use std::{
    mem::ManuallyDrop,
    sync::{Arc, Mutex, Weak},
};
type Snapshot = Option<Arc<AcceptedTaskConclusion<ExecutionFailure>>>;
// The original barrier projection is a real callback argument capture. Even
// after refinement it is disposed inside the supervised invocation, rather
// than on the routing executor before its work has started.
struct InvocationInput {
    snapshot: Snapshot,
    _committed: Arc<Snapshot>,
}

#[derive(Debug)]
pub(crate) enum SettlementDispatchError {
    WrongRole,
    ActorTurn(ActorTurnError),
    Runtime(RuntimeError),
    Continuation(novarocks_control_runtime::continuation::ContinuationError),
    FailureSnapshotMissing,
    Ordering(crate::control_runtime::effect_dispatch::DispatchError),
}
impl std::fmt::Display for SettlementDispatchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::WrongRole => f.write_str("Settlement dispatch has a different original role"),
            Self::ActorTurn(error) => write!(f, "Settlement dispatch driver failure: {error}"),
            Self::Runtime(error) => write!(f, "Settlement dispatch runtime failure: {error}"),
            Self::Continuation(error) => write!(f, "Settlement continuation failed: {error}"),
            Self::FailureSnapshotMissing => {
                f.write_str("Settlement dispatch has no published failure snapshot")
            }
            Self::Ordering(error) => write!(f, "Settlement dispatch ordering failed: {error}"),
        }
    }
}
impl std::error::Error for SettlementDispatchError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ActorTurn(error) => Some(error),
            Self::Runtime(error) => Some(error),
            Self::Continuation(error) => Some(error),
            Self::Ordering(error) => Some(error),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SettlementRun {
    Exited,
    Unresolved,
    Deferred,
}

/// One metadata-claimed invocation of the original prepaid continuation.
/// The physical queue retains this whole value on Busy; the claim spans
/// callback preparation, invocation and disposal of this original port loan.
#[must_use = "Retain the same original settlement dispatch on physical queue refusal"]
pub(crate) struct FailedSettlementDispatch {
    settlement_custody: SettlementCustody,
    dispatch: ContinuationDispatch<InvocationInput>,
    port: Arc<TaskRuntimePort>,
    pending: Arc<dyn crate::task_port::TaskPendingNotice>,
}
impl FailedSettlementDispatch {
    pub(crate) fn queue_key(&self) -> (ScopeId, WorkId) {
        (
            self.settlement_custody.work.scope,
            self.settlement_custody.work.work,
        )
    }
    /// Run only on the supervised physical lifecycle lane. No foreign
    /// callback, input refresh or port destructor runs on the metadata owner.
    pub(crate) fn run(self) -> Result<SettlementRun, SettlementDispatchError> {
        let Self {
            settlement_custody,
            mut dispatch,
            port,
            pending,
        } = self;
        let result = settlement_custody.run_claimed(&port, &mut dispatch);
        drop(port);
        if result
            .as_ref()
            .is_ok_and(|run| *run != SettlementRun::Deferred)
        {
            settlement_custody.complete_original_barrier()?;
            pending.pending();
        }
        // Keep the original execution claim through all port-capture cleanup
        // and original effect completion, including reentrant observers.
        drop(dispatch);
        result
    }
}

/// A role's already reserved neutral mailbox position. It cannot wait for its
/// actor or invoke the continuation; it only transfers the admitted role ID.
pub(crate) trait RegistrationNotice: Send {
    /// Binds metadata to the exact original admitted role before its permit
    /// can escape. This cannot allocate input positions or run host work.
    fn bind_work(&mut self, work: ScopedWorkRef);
    fn registered(self: Box<Self>);
    fn unused(self: Box<Self>);
}
struct Registration {
    token: RegistrationToken<InvocationInput>,
    notice: Box<dyn RegistrationNotice>,
}
impl SettlementCapability<ExecutionFailure> for Registration {
    fn register(self: Box<Self>, continuation: SettledContinuation<ExecutionFailure>) {
        if let Err((error, callback)) = self.token.register(Box::new(move |input| {
            continuation(input.snapshot);
        })) {
            let _callback = ManuallyDrop::new(callback);
            tracing::error!(
                ?error,
                "admitted Task settlement lost its unique registration"
            );
            std::process::abort();
        }
        self.notice.registered();
    }
    fn revoke_unused(self: Box<Self>) {
        drop(self.token);
        self.notice.unused();
    }
}

#[derive(Clone)]
pub(crate) struct SettlementCustody {
    identity: TaskIdentity,
    work: ScopedWorkRef,
    scope: ScopeHandle,
    barrier: PublishedReply<Snapshot>,
    // Weak metadata cannot keep a superseded rich source alive. Actual input
    // custody remains in the common continuation slot until invocation exit.
    committed_input: Arc<Mutex<Weak<Snapshot>>>,
    slot: ContinuationSlot<InvocationInput>,
    health: Arc<ExecutionHealth>,
    original_effect: Arc<Mutex<Option<EffectTicket<WorkerAction>>>>,
    effect_runtime: Arc<Mutex<Option<ActorRuntime<WorkerActor>>>>,
}
impl SettlementCustody {
    pub(crate) fn from_admitted(
        identity: TaskIdentity,
        work: WorkObligation,
        capacity: ReservationObligation,
        completion: ReportSlot,
        health: Arc<ExecutionHealth>,
        mut notice: Box<dyn RegistrationNotice>,
    ) -> (Self, SettlementPermit<ExecutionFailure>) {
        let scope = work.scope().clone();
        let work_id = work.reference();
        notice.bind_work(work_id);
        let barrier = PublishedReply::new(&scope);
        let (slot, token) = ContinuationSlot::from_admitted(
            crate::control_runtime::reported_work_admission::adopt_reported_work(
                work, capacity, completion,
            ),
        );
        let permit = SettlementPermit::from_admitted_reservation(
            identity,
            Box::new(Registration { token, notice }),
        );
        (
            Self {
                identity,
                work: work_id,
                scope,
                barrier,
                committed_input: Arc::new(Mutex::new(Weak::new())),
                slot,
                health,
                original_effect: Arc::new(Mutex::new(None)),
                effect_runtime: Arc::new(Mutex::new(None)),
            },
            permit,
        )
    }
    pub(crate) fn phase(&self) -> SettlementPhase {
        self.slot.phase()
    }
    /// The original one-shot barrier remains committed after its reader takes
    /// the value; observing it grants neither another callback nor any exit.
    /// The same admitted callback and its captures really returned. Report
    /// consumers and the finisher's child-header retirement are independent;
    /// waiting for them here would make execution-borrow closure cyclic.
    pub(crate) fn actual_call_exited(&self) -> bool {
        matches!(
            self.slot.phase(),
            SettlementPhase::Exited | SettlementPhase::Retired
        ) && self.slot.body_exited()
            && self.slot.captures_exited()
    }
    pub(crate) fn barrier_committed(&self) -> bool {
        self.barrier.is_committed()
    }
    pub(crate) fn work_id(&self) -> ScopedWorkRef {
        self.work
    }
    /// The original barrier is itself an actual runtime publication. Taking a
    /// started ticket or observing a Core effect is not publication authority.
    pub(crate) fn commit_barrier(
        &self,
        runtime: &ActorRuntime<WorkerActor>,
        ticket: &EffectTicket<WorkerAction>,
        port: &TaskRuntimePort,
    ) -> Result<(), SettlementDispatchError> {
        if port.identity() != self.identity
            || ticket.descriptor.work != self.work
            || !matches!(&ticket.effect,
                WorkerAction::NodeExecution(novarocks_worker_decisions::node_execution::NodeExecutionEffect::SettlementBarrier { task, work })
                    if *task == self.identity && work.get()==self.work.work.get() && ticket.descriptor.work==self.work)
        {
            return Err(SettlementDispatchError::WrongRole);
        }
        runtime
            .commit_reply(ticket, &self.barrier, Arc::new(port.accepted()))
            .map_err(|(error, _snapshot)| SettlementDispatchError::ActorTurn(error))
    }
    pub(crate) fn handoff_original_barrier(
        &self,
        runtime: &ActorRuntime<WorkerActor>,
        dispatch: &mut crate::control_runtime::effect_dispatch::EffectDispatch,
        ticket: EffectTicket<WorkerAction>,
        port: &TaskRuntimePort,
    ) -> Result<(), (SettlementDispatchError, EffectTicket<WorkerAction>)> {
        if let Err(error) = self.commit_barrier(runtime, &ticket, port) {
            return Err((error, ticket));
        }
        // The real barrier publication releases only Task ordering. Its
        // original ticket/report remain held through physical callback exit.
        if let Err(error) = dispatch.publication_committed(runtime, &ticket) {
            return Err((SettlementDispatchError::Ordering(error), ticket));
        }
        let mut effect = self
            .original_effect
            .lock()
            .expect("original settlement effect");
        assert!(effect.is_none(), "one original settlement barrier");
        *effect = Some(ticket);
        *self.effect_runtime.lock().expect("original effect runtime") = Some(runtime.clone());
        Ok(())
    }
    /// Called after the actual callback/input captures have returned. Panic
    /// and generation deferral retain the same original ticket in this role.
    pub(crate) fn complete_original_barrier(&self) -> Result<(), SettlementDispatchError> {
        if !self.actual_call_exited() {
            return Ok(());
        }
        let ticket = self
            .original_effect
            .lock()
            .expect("original settlement effect")
            .take();
        if let Some(ticket) = ticket {
            let runtime = self
                .effect_runtime
                .lock()
                .expect("original effect runtime")
                .as_ref()
                .expect("same original runtime")
                .clone();
            if let Err(refusal) = runtime.effect_completed(ticket) {
                *self
                    .original_effect
                    .lock()
                    .expect("refused original settlement effect") = Some(refusal.ticket);
                return Err(SettlementDispatchError::ActorTurn(refusal.error));
            }
        }
        Ok(())
    }
    /// The supervisor publishes OwnerFailed (or preserves an existing
    /// conclusion) before granting an uncommitted role's barrier. Its original
    /// running failure Work, rather than the failed Core, signs publication.
    pub(crate) fn commit_failure_barrier(
        &self,
        session: &mut FailurePublicationSession<WorkerActor>,
        port: &TaskRuntimePort,
    ) -> Result<(), SettlementDispatchError> {
        if port.identity() != self.identity {
            return Err(SettlementDispatchError::WrongRole);
        }
        let snapshot = port
            .accepted()
            .ok_or(SettlementDispatchError::FailureSnapshotMissing)?;
        session
            .commit_reply(&self.barrier, Arc::new(Some(snapshot)))
            .map_err(|(error, _snapshot)| SettlementDispatchError::ActorTurn(error))
    }
    /// Publication and callback start have separate generation gates. Failure
    /// between them preserves the admitted call and waits for actual failure
    /// projection; an empty old snapshot cannot fabricate successful exit.
    pub(crate) fn run(
        &self,
        port: &TaskRuntimePort,
    ) -> Result<SettlementRun, SettlementDispatchError> {
        if port.identity() != self.identity {
            return Err(SettlementDispatchError::WrongRole);
        }
        // This is an execution claim, not a mutex spanning foreign work. A
        // reentrant observer or another executor returns without waiting;
        // only this original role may prepare/refresh its invocation input.
        let Some(mut dispatch) = self.slot.try_claim_dispatch() else {
            return Ok(SettlementRun::Deferred);
        };
        self.run_claimed(port, &mut dispatch)
    }
    /// Metadata acquires the same slot claim before queueing. A later owner
    /// turn cannot enqueue another job while this original call is pending.
    pub(crate) fn take_failed_dispatch(
        &self,
        stage: &ScopePublicationsDrained<'_>,
        runtime: &ActorRuntime<WorkerActor>,
        actor: ActorId,
        port: Arc<TaskRuntimePort>,
        pending: Arc<dyn crate::task_port::TaskPendingNotice>,
    ) -> Result<Option<FailedSettlementDispatch>, SettlementDispatchError> {
        stage
            .validate_scope(runtime, actor, &self.scope)
            .map_err(SettlementDispatchError::ActorTurn)?;
        if port.identity() != self.identity {
            return Err(SettlementDispatchError::WrongRole);
        }
        if !self.barrier_committed()
            || !matches!(
                self.slot.phase(),
                SettlementPhase::Registered | SettlementPhase::Ready
            )
        {
            return Ok(None);
        }
        let Some(dispatch) = self.slot.try_claim_dispatch() else {
            return Ok(None);
        };
        Ok(Some(FailedSettlementDispatch {
            settlement_custody: self.clone(),
            dispatch,
            port,
            pending,
        }))
    }
    fn run_claimed(
        &self,
        port: &TaskRuntimePort,
        dispatch: &mut ContinuationDispatch<InvocationInput>,
    ) -> Result<SettlementRun, SettlementDispatchError> {
        if port.identity() != self.identity {
            return Err(SettlementDispatchError::WrongRole);
        }
        if self.slot.phase() == SettlementPhase::Registered {
            let Some(committed) = self.barrier.take_once() else {
                return Ok(SettlementRun::Deferred);
            };
            // The actual committed prefix supplies the normal barrier input.
            // An ambient read performed before taking it could race a new
            // publication and hand None to a barrier that committed Some.
            // Retirement still reads the current Task port at its own point.
            let snapshot = (*committed).clone();
            *self
                .committed_input
                .lock()
                .expect("settlement input metadata") = Arc::downgrade(&committed);
            self.slot
                .publish_barrier(InvocationInput {
                    snapshot,
                    _committed: committed,
                })
                .map_err(|(error, _snapshot)| SettlementDispatchError::Continuation(error))?;
        } else if self.slot.phase() != SettlementPhase::Ready {
            return Err(SettlementDispatchError::Continuation(
                novarocks_control_runtime::continuation::ContinuationError::InvalidPhase(
                    self.slot.phase(),
                ),
            ));
        }
        let gates = self
            .scope
            .gates()
            .map_err(SettlementDispatchError::Runtime)?;
        if gates.failed {
            let Some(snapshot) = port.accepted() else {
                return Ok(SettlementRun::Deferred);
            };
            let committed = self
                .committed_input
                .lock()
                .expect("settlement input metadata")
                .upgrade()
                .expect("ready continuation retains its original published input");
            drop(
                dispatch
                    .refresh_ready_value(InvocationInput {
                        snapshot: Some(snapshot),
                        _committed: committed,
                    })
                    .map_err(|(error, _input)| SettlementDispatchError::Continuation(error))?,
            );
        }
        match dispatch.invoke_in_generation(gates.generation) {
            Ok(InvocationResult::Exited) => Ok(SettlementRun::Exited),
            Ok(InvocationResult::Unresolved) => {
                self.report_call_panic();
                Ok(SettlementRun::Unresolved)
            }
            Err(novarocks_control_runtime::continuation::ContinuationError::Runtime(
                RuntimeError::Scope(ScopeError::GenerationMismatch),
            )) => Ok(SettlementRun::Deferred),
            Err(error) => Err(SettlementDispatchError::Continuation(error)),
        }
    }
    #[cfg(test)]
    pub(crate) fn publish_barrier(&self, snapshot: Snapshot) {
        if let Some(snapshot) = snapshot.as_ref() {
            assert_eq!(snapshot.neutral().identity(), self.identity);
        }
        let committed = Arc::new(snapshot.clone());
        if let Err((error, snapshot)) = self.slot.publish_barrier(InvocationInput {
            snapshot,
            _committed: committed,
        }) {
            drop(snapshot);
            panic!("Task settlement barrier failed: {error}");
        }
    }
    #[cfg(test)]
    pub(crate) fn invoke(&self) {
        match self
            .slot
            .invoke()
            .expect("admitted Task settlement invocation")
        {
            InvocationResult::Exited => {}
            InvocationResult::Unresolved => self.report_call_panic(),
        }
    }
    fn report_call_panic(&self) {
        self.health.report_unresolved(
            ExecutionExitOrigin::Task {
                identity: self.identity,
                phase: TaskFailurePhase::Execution,
            },
            FailureFact::new(
                FailureClass::Unexpected,
                crate::failure_reason::WorkerFailureReason::SettlementCall.reason(),
            ),
        );
    }
    pub(crate) fn unused_holder_exited(&self) {
        self.slot
            .unused_holder_exited()
            .expect("original unused Task settlement exits");
    }
    pub(crate) fn try_retire(&self) -> bool {
        self.slot
            .try_retire()
            .expect("Task settlement completion custody")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_control_runtime::transaction::{RuntimeLedger, ScopeHandle};
    use novarocks_control_runtime_core::{
        capacity::{ReservationRequest, ResourceVector},
        completion::ConsumerKind,
        identity::{ConsumerId, DimensionId, Generation, ReservationId, ScopeId, SlotId, WorkId},
        scope::{WorkAdmission, WorkKind},
    };
    use std::sync::{
        Barrier,
        atomic::{AtomicUsize, Ordering},
    };

    struct Fixture {
        ledger: RuntimeLedger,
        scope: ScopeHandle,
        report: ReportSlot,
        owner: ConsumerId,
        observer: ConsumerId,
        settlement_custody: SettlementCustody,
        permit: Option<SettlementPermit<ExecutionFailure>>,
        health: Arc<ExecutionHealth>,
        notifications: Arc<AtomicUsize>,
    }

    struct Notice(Arc<AtomicUsize>);
    impl RegistrationNotice for Notice {
        fn bind_work(&mut self, _: ScopedWorkRef) {}
        fn registered(self: Box<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
        fn unused(self: Box<Self>) {
            self.0.fetch_add(2, Ordering::SeqCst);
        }
    }

    fn fixture() -> Fixture {
        let dimension = DimensionId::new(1).unwrap();
        let resources = ResourceVector::new([(dimension, 1)]).unwrap();
        let ledger = RuntimeLedger::new(resources.clone());
        let scope = ledger
            .open_scope(ScopeId::new(1).unwrap(), None, Generation::new(1).unwrap())
            .unwrap();
        let mut guard = scope
            .reserve(ReservationRequest {
                id: ReservationId::new(1).unwrap(),
                generation: Generation::new(1).unwrap(),
                guard: WorkId::new(1).unwrap(),
                resources: novarocks_control_runtime_core::capacity::ReservationResources::new(
                    resources,
                    novarocks_control_runtime_core::owned_storage::OwnedSlotNeed {
                        work_headers: 1,
                        completions: 1,
                        captures: 1,
                        ..novarocks_control_runtime_core::owned_storage::OwnedSlotNeed::default()
                    },
                ),
                admission: WorkAdmission::External,
                kind: WorkKind::Settlement,
            })
            .unwrap();
        let owner = ConsumerId::new(1).unwrap();
        let observer = ConsumerId::new(2).unwrap();
        let report = ReportSlot::reserve(
            &mut guard,
            SlotId::new(1).unwrap(),
            Generation::new(1).unwrap(),
            2,
            [
                (
                    owner,
                    ConsumerKind::Owner {
                        scope: scope.id(),
                        generation: Generation::new(1).unwrap(),
                    },
                ),
                (observer, ConsumerKind::Observer),
            ],
        )
        .unwrap();
        let (work, capacity) = guard.bind(WorkKind::Settlement).unwrap();
        let health = Arc::new(ExecutionHealth::default());
        let notifications = Arc::new(AtomicUsize::new(0));
        let identity = TaskIdentity::new(
            novarocks_execution_types::QueryExecutionId::new(
                novarocks_execution_types::QueryId::new(91, 92),
                novarocks_execution_types::AttemptId::new(1).unwrap(),
            )
            .unwrap(),
            novarocks_execution_types::StageId::new(1).unwrap(),
            novarocks_execution_types::TaskId::new(1).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let (settlement_custody, permit) = SettlementCustody::from_admitted(
            identity,
            work,
            capacity,
            report.clone(),
            health.clone(),
            Box::new(Notice(notifications.clone())),
        );
        Fixture {
            ledger,
            scope,
            report,
            owner,
            observer,
            settlement_custody,
            permit: Some(permit),
            health,
            notifications,
        }
    }

    fn drain(f: &Fixture) {
        f.report.consume(f.owner).unwrap();
        f.report.consume(f.observer).unwrap();
        assert!(f.settlement_custody.try_retire());
        assert_eq!(f.ledger.reap_ready(1).unwrap(), 1);
        f.scope.close_external().unwrap();
        assert!(f.scope.snapshot().unwrap().retirement_ready);
        f.ledger.remove_scope(f.scope.id()).unwrap();
    }

    #[test]
    fn one_prepaid_registration_waits_for_the_publication_barrier_and_all_consumers() {
        let mut f = fixture();
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        // Move the unique permit without replacing it by another authority.
        let permit = f.permit.take().unwrap();
        permit.register(Box::new(move |snapshot| {
            assert!(snapshot.is_none());
            seen.fetch_add(1, Ordering::SeqCst);
        }));
        assert_eq!(f.settlement_custody.phase(), SettlementPhase::Registered);
        assert_eq!(f.notifications.load(Ordering::SeqCst), 1);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(!f.settlement_custody.try_retire());
        f.settlement_custody.publish_barrier(None);
        f.settlement_custody.invoke();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(f.settlement_custody.phase(), SettlementPhase::Exited);
        assert!(!f.settlement_custody.try_retire());
        assert_eq!(f.ledger.used(DimensionId::new(1).unwrap()), 1);
        drain(&f);
    }

    #[test]
    fn unused_authority_revocation_does_not_claim_actual_role_exit() {
        let mut f = fixture();
        drop(f.permit.take().unwrap());
        assert_eq!(f.settlement_custody.phase(), SettlementPhase::Unused);
        assert_eq!(f.notifications.load(Ordering::SeqCst), 2);
        f.scope.close_external().unwrap();
        assert!(!f.scope.snapshot().unwrap().join_ready);
        assert!(!f.settlement_custody.try_retire());
        f.settlement_custody.unused_holder_exited();
        assert!(!f.settlement_custody.try_retire());
        drain(&f);
    }

    struct HeldCapture {
        entered: Arc<Barrier>,
        release: Arc<Barrier>,
    }
    impl Drop for HeldCapture {
        fn drop(&mut self) {
            self.entered.wait();
            self.release.wait();
        }
    }
    #[test]
    fn failed_owner_cannot_release_a_running_continuations_capture_or_other_consumer() {
        let mut f = fixture();
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let capture = HeldCapture {
            entered: entered.clone(),
            release: release.clone(),
        };
        f.permit.take().unwrap().register(Box::new(move |_| {
            let _ = &capture;
        }));
        f.settlement_custody.publish_barrier(None);
        let settlement_custody = f.settlement_custody.clone();
        let invocation = std::thread::spawn(move || settlement_custody.invoke());
        entered.wait();
        f.scope.fail().unwrap();
        f.report
            .abandon_failed_owner(f.owner, &f.scope, Generation::new(1).unwrap())
            .unwrap();
        assert!(!f.scope.snapshot().unwrap().join_ready);
        assert!(!f.settlement_custody.try_retire());
        release.wait();
        invocation.join().unwrap();
        assert!(
            !f.settlement_custody.try_retire(),
            "another consumer still owes the report"
        );
        f.report.consume(f.observer).unwrap();
        assert!(f.settlement_custody.try_retire());
        f.ledger.reap_ready(1).unwrap();
        assert!(f.scope.snapshot().unwrap().retirement_ready);
    }

    #[test]
    fn a_callback_panic_keeps_original_work_storage_and_payload_in_custody() {
        let mut f = fixture();
        f.permit.take().unwrap().register(Box::new(|_| {
            panic!("injected settlement call failure");
        }));
        f.settlement_custody.publish_barrier(None);
        f.settlement_custody.invoke();
        assert_eq!(f.settlement_custody.phase(), SettlementPhase::Unresolved);
        assert!(f.health.failure().is_some());
        assert!(!f.scope.snapshot().unwrap().join_ready);
        assert!(!f.settlement_custody.try_retire());
        assert_eq!(f.ledger.used(DimensionId::new(1).unwrap()), 1);
    }
}
