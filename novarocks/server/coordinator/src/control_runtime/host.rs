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

//! One bounded metadata host turn. Original Sources prepay result positions
//! before ticket/guard claims; only those Sources bind actual admitted Work.
//! This layer never manufactures a Work from a descriptor identity, never
//! executes an effect body, and leaves actual transport progress to the original sender.

#[cfg(test)]
pub(super) mod purpose_tests;

use super::{
    actor::{CoordinatorActor, CoordinatorActorKind, CoordinatorEffect, CoordinatorLaneKey},
    membership::AttemptMembershipSource,
    metrics::CoordinatorHostObservations,
};
use crate::task_execution::host::custody::{
    TransportRetirement, TransportRetirements, TransportSourceEvent,
};
use crate::task_execution::host::{
    failure_publication::FailureContext,
    funding::{AttemptHostFunding, FundingProgress},
    observations::{
        ObservationError,
        host_turn::{OrderedObservationFailure, OrderedObservationHost},
    },
};
use novarocks_control_runtime::{
    actor::ActorConfig,
    actor_turn::{
        ActorHostTurn, ActorRegistration, ActorRuntime, ActorTurnError, EffectTicket,
        FailureSourceState, TimerSourceState,
    },
    causal_input::CausalInputObligation,
    effect_dispatch::{DispatchError, EffectDispatch, EffectLanePolicy, EffectRelease},
    exit_custody::ExitObligation,
    transaction::{RuntimeLedger, ScopeHandle},
};
use novarocks_control_runtime_core::{
    identity::{InputId, ScopeId, Tick},
    mailbox::InputClass,
};
use std::{
    any::Any,
    collections::BTreeMap,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::{Notify, watch};

/// Executor refusal returns this entire original job. Implementations only
/// submit through a credentialed carrier; they must not poll bodies, perform
/// I/O, or dispose rich captures on the poller. Filling the prepaid result and
/// returning/retiring its original Source role remain distinct from actual exit.
pub(crate) struct PreparedEffectJob {
    pub(crate) effect: CoordinatorEffect,
    pub(crate) exit: ExitObligation,
    pub(crate) result: CausalInputObligation<CoordinatorActor>,
    pub(crate) captures: Box<dyn Any + Send>,
    /// The same original transport Join owner moves to the host before
    /// handing off the launch credential and original result to the executor.
    pub(crate) transport: Option<Box<TransportRetirement>>,
}
/// The actual binding destination of the original paid job. A retained
/// request/metadata job has already moved into its Source's checked custody;
/// it is never copied, replaced or reported as physically exited here.
pub(crate) enum PreparedEffectBinding {
    Job(PreparedEffectJob),
    Retained {
        /// The same unlaunched Join owner enters this original Host's tracker
        /// before another Source turn may submit the retained job. It is not a
        /// start, result, Join or actual-exit receipt.
        transport: Option<Box<TransportRetirement>>,
    },
}
/// The SAME unlaunched retirement still belongs to an already-bound job.
/// Returning it grants no Work start, new Join or publication success.
pub(crate) type OriginalUntrackedTransport = (
    Arc<super::transport_withdrawal::AttemptEffectEnvelope>,
    Box<TransportRetirement>,
);

pub(crate) trait EffectExecutor: Send + Sync + 'static {
    /// A temporary refusal must arrange the original host's real availability
    /// wake before returning the full job. Retrying uses no timer or new Work.
    /// Refusal concerns this executor's shared metadata handoff availability.
    /// Per-purpose workload/transport Full is handled by the already-admitted
    /// credentialed job, not by refusing it while accepting another purpose.
    fn handoff(&self, job: PreparedEffectJob) -> Result<(), PreparedEffectJob>;
}
/// A result position loan from the original admitted per-actor Source. The
/// callback returns None only after arranging an actual credit/retirement wake.
/// It may not issue Work by reconstructing a descriptor's numeric WorkId.
pub(crate) trait EffectSource: Send + 'static {
    /// The original, exact pending metadata selects its own already-priced
    /// purpose role. The host has not claimed its ticket or step guard yet.
    fn prepay_result(
        &mut self,
        effect: &CoordinatorEffect,
    ) -> Option<CausalInputObligation<CoordinatorActor>>;
    /// Binding is an already-preflighted original transfer: retrieve the exact
    /// step guard under this ticket, bind its original Work/report/captures and
    /// keep ExitCustody with this Source. Scope failure is handled by the later
    /// generation start gate; no new external admission occurs in this hook.
    fn bind_job(
        &mut self,
        runtime: &ActorRuntime<CoordinatorActor>,
        turn: &ActorHostTurn<CoordinatorActor>,
        ticket: &EffectTicket<CoordinatorEffect>,
        result: CausalInputObligation<CoordinatorActor>,
    ) -> PreparedEffectJob;
    /// A concurrent owner fence can refuse the original step guard after
    /// ticket claim. The failure owner must receive the original prepayment.
    fn try_bind_job(
        &mut self,
        runtime: &ActorRuntime<CoordinatorActor>,
        turn: &ActorHostTurn<CoordinatorActor>,
        ticket: &EffectTicket<CoordinatorEffect>,
        result: CausalInputObligation<CoordinatorActor>,
    ) -> Result<PreparedEffectJob, EffectBindRefusal> {
        Ok(self.bind_job(runtime, turn, ticket, result))
    }
    /// Bind the same original once. Retained is valid only after the complete
    /// original job is in Source custody and its current-ticket publication
    /// has committed. Dispatcher/transport-owned tails still use Job. This
    /// bounded metadata step grants no Work start, result or exit certificate.
    fn try_bind_effect(
        &mut self,
        runtime: &ActorRuntime<CoordinatorActor>,
        turn: &ActorHostTurn<CoordinatorActor>,
        ticket: &EffectTicket<CoordinatorEffect>,
        result: CausalInputObligation<CoordinatorActor>,
    ) -> Result<PreparedEffectBinding, EffectBindRefusal> {
        self.try_bind_job(runtime, turn, ticket, result)
            .map(PreparedEffectBinding::Job)
    }
    fn owner_failed_binding(
        &mut self,
        ticket: EffectTicket<CoordinatorEffect>,
        refused: EffectBindRefusal,
    ) -> Option<OriginalUntrackedTransport> {
        std::panic::resume_unwind(Box::new((ticket, refused)));
    }
    fn owner_failed_transport_refused(&mut self, original: OriginalUntrackedTransport) {
        self.retain_transport_failure(Box::new(original));
    }
    fn retain_transport_failure(&mut self, original: Box<dyn Any + Send>) {
        std::panic::resume_unwind(original);
    }
    /// Receives the actual unbound grant or retained payload for the
    /// same claimed cleanup effect. The binder must move it off the poller.
    fn retain_transport_release(&mut self, original: Box<dyn Any + Send>) {
        std::panic::resume_unwind(original);
    }
    fn can_close_ordered_observations(&self, _failed: bool) -> bool {
        false
    }
    fn close_ordered_observations(&mut self, original: OrderedObservationHost) {
        std::panic::resume_unwind(Box::new(original));
    }
    /// Stop the already admitted local pumps while the QA reply loan is live.
    fn begin_local_convergence(&mut self) {
        unreachable!("attempt has no original local convergence Source");
    }
    /// Stop only after the final status and diagnostic consumers are done.
    fn close_observations(&mut self) {
        unreachable!("attempt has no original observation Source");
    }
    /// True only after the original pump work, captures and releases exit.
    fn local_convergence_exited(&self) -> bool {
        false
    }
    fn return_unclaimed_result(&mut self, result: CausalInputObligation<CoordinatorActor>);
    /// Core consumption is proved by these original committed runtime inputs;
    /// it is not a capture, result-consumer, or producer-exit acknowledgement.
    /// If this makes already-exited work retireable, handle it now or notify
    /// this original host registration once; never wait for a periodic scan.
    fn core_consumed(&mut self, inputs: &[InputId]);
    /// A transport-enabled Source consumes these same originals. The host
    /// scheduler only routes them and does not interpret outcome or failure.
    fn transport_event(
        &mut self,
        _effect: novarocks_coordination_types::AttemptActionId,
        original: TransportSourceEvent,
    ) {
        std::panic::resume_unwind(Box::new(original));
    }
    /// A Source may need room to retain or dispose a rich return before
    /// polling the original retirement row that owns it.
    fn transport_retirement_ready(&self) -> bool {
        true
    }
    fn transport_roles_drained(&mut self) {}
    fn attempt_notice_ready(
        &self,
        _notice: &crate::task_execution::host::adapter::AttemptNotice,
    ) -> bool {
        true
    }
    fn consume_attempt_notice(
        &mut self,
        notice: Arc<crate::task_execution::host::adapter::AttemptNotice>,
    ) {
        if notice.requires_reporting() {
            self.retain_transport_release(Box::new(notice));
        }
    }
    /// The immutable failure custodian takes these same originals; it must
    /// arrange actual unused withdrawal/cleanup and retain all partial custody.
    /// It may neither inspect the suspect Core nor drop the job as proof of exit.
    fn owner_failed_pending(&mut self, pending: PendingHandoff);
    /// Transfer the one supervisor effect to its original cleanup owner.
    /// The owner launches its prepaid Work off the poller and retains the
    /// ticket until publication and actual exit allow the input to retire.
    fn owner_failed_cleanup(
        &mut self,
        ticket: EffectTicket<CoordinatorEffect>,
        context: Option<FailureContext>,
        observations: Option<OrderedObservationFailure>,
    ) {
        std::panic::resume_unwind(Box::new((ticket, context, observations)));
    }
    /// Stop new external admission while draining already admitted effects.
    fn close_external(&mut self);
    /// True only when no new original result loan can be issued. Closing the
    /// external gate alone does not close loans needed by admitted effects.
    fn result_admission_closed(&self) -> bool;
    /// The original source seals the timer together with its drained actor
    /// ingress. Already admitted results can still require timed Core turns.
    fn seals_timer_with_drained_ingress(&self) -> bool {
        false
    }
    /// Progress only bounded original reports/inputs/custodies. Retired means
    /// every rich holder and Source role has actually exited, all report legs
    /// have retired and ready headers have reaped; only the actor slot remains.
    fn progress_retirement(
        &mut self,
        runtime: &ActorRuntime<CoordinatorActor>,
        turn: &ActorHostTurn<CoordinatorActor>,
        now: Tick,
        budget: usize,
    ) -> SourceProgress;
}
#[must_use]
#[allow(
    dead_code,
    reason = "The original Source retains the binding error and its unconsumed captures together."
)]
pub(crate) struct EffectBindRefusal {
    pub(crate) error: ActorTurnError,
    pub(crate) original: Box<dyn Any + Send>,
}
pub(crate) struct SourceProgress {
    pub(crate) units: usize,
    /// Actual original state changed, including a purpose loan becoming
    /// available. Cursor inspection and self-notification alone are not
    /// progress. A real credit wake consumed during a partial host scan must
    /// preserve this fact so an earlier Full candidate can be revisited.
    pub(crate) progressed: bool,
    pub(crate) more: bool,
    pub(crate) retired: bool,
}
#[derive(Clone, Copy)]
pub(crate) struct CoordinatorLanePolicy {
    pub(crate) lane: fn(&CoordinatorEffect) -> Option<CoordinatorLaneKey>,
}
impl CoordinatorLanePolicy {
    pub(crate) fn logical() -> Self {
        Self {
            lane: |effect| match effect {
                CoordinatorEffect::Logical(effect) => {
                    Some(CoordinatorLaneKey::Logical(effect.body.lane().into()))
                }
                _ => None,
            },
        }
    }
    pub(crate) fn attempt() -> Self {
        use novarocks_attempt::effect::EffectBody;
        Self {
            lane: |effect| {
                let CoordinatorEffect::Attempt(effect) = effect else {
                    return None;
                };
                if effect.is_publication_call() {
                    return Some(CoordinatorLaneKey::Publication);
                }
                match &effect.protocol.body {
                    EffectBody::SendBatch { batch, .. } => Some(CoordinatorLaneKey::Send {
                        target: batch.backend,
                        control_progress: batch.control_progress,
                    }),
                    EffectBody::OpenSubscription(request) => {
                        Some(CoordinatorLaneKey::Subscription {
                            node_execution: request.node_execution,
                            generation: request.generation,
                        })
                    }
                    EffectBody::CloseSubscription {
                        node_execution,
                        generation,
                    }
                    | EffectBody::ConfirmReadState {
                        node_execution,
                        generation,
                        ..
                    } => Some(CoordinatorLaneKey::Subscription {
                        node_execution: *node_execution,
                        generation: *generation,
                    }),
                    EffectBody::StartPump { pump, .. }
                    | EffectBody::StopPump { pump }
                    | EffectBody::PumpSplitProgress { pump, .. }
                    | EffectBody::PumpUpdateAdmitted { pump, .. }
                    | EffectBody::PumpOperationReleased { pump, .. }
                    | EffectBody::PumpOperationSettled { pump, .. } => {
                        Some(CoordinatorLaneKey::Pump(*pump))
                    }
                    // A header dispatch must be delivered to the logical owner
                    // before its batch can cross the transport start fence.
                    EffectBody::Port(_) => Some(CoordinatorLaneKey::AttemptPort),
                    // Independent effects keep their own ready marker. In
                    // particular, Withdraw must be able to reach an original
                    // send whose dispatch purpose has no available credit.
                    _ => None,
                }
            },
        }
    }
}
impl EffectLanePolicy<CoordinatorActor> for CoordinatorLanePolicy {
    type LaneKey = CoordinatorLaneKey;
    fn classify(&self, effect: &CoordinatorEffect) -> Option<(CoordinatorLaneKey, EffectRelease)> {
        (self.lane)(effect).map(|key| (key, EffectRelease::Completed))
    }
}
pub(crate) struct PendingHandoff {
    pub(crate) ticket: EffectTicket<CoordinatorEffect>,
    pub(crate) job: PreparedEffectJob,
}
// Indexing visits committed batches in order and the attempt assigns
// increasing action IDs. Freeze each fence at its own prefix. A later
// publication may need the position held by the very input that issued
// the fence, so waiting for global quiescence here can deadlock.
#[derive(Default)]
struct LocalSourceHandoffs {
    pending: usize,
    prepare: Option<(novarocks_coordination_types::AttemptActionId, usize)>,
    close: Option<(novarocks_coordination_types::AttemptActionId, usize)>,
}

impl LocalSourceHandoffs {
    fn index(&mut self, effect: &super::transport_withdrawal::AttemptEffectEnvelope) {
        use novarocks_attempt::effect::EffectBody;
        let fence = match effect.protocol.body {
            EffectBody::PrepareLocalConvergence => &mut self.prepare,
            EffectBody::CloseObservations => &mut self.close,
            _ => {
                self.pending += usize::from(must_handoff_before_local_close(effect));
                return;
            }
        };
        assert!(fence.replace((effect.protocol.id, self.pending)).is_none());
    }

    fn handed_off(&mut self, effect: &CoordinatorEffect) {
        if let CoordinatorEffect::Attempt(effect) = effect
            && must_handoff_before_local_close(effect)
        {
            self.pending -= 1;
            for (cut, pending) in [&mut self.prepare, &mut self.close].into_iter().flatten() {
                if effect.protocol.id < *cut {
                    *pending -= 1;
                }
            }
        }
    }

    fn ready(&self, close_observations: bool) -> bool {
        let fence = if close_observations {
            self.close
        } else {
            self.prepare
        };
        matches!(fence, Some((_, 0)))
    }
}

struct HostMachine {
    withdrawals: Arc<super::transport_withdrawal::TransportWithdrawalRoutes>,
    dispatch: EffectDispatch<CoordinatorActor, CoordinatorLanePolicy>,
    policy: CoordinatorLanePolicy,
    source: Box<dyn EffectSource>,
    executor: Arc<dyn EffectExecutor>,
    transport: Option<TransportRetirements>,
    ordered_observations: Option<OrderedObservationHost>,
    startup: Option<crate::task_execution::host::startup::AttemptStartupSource>,
    membership: Option<AttemptMembershipSource>,
    local_exit: Option<crate::task_execution::host::port::local_exit::LocalExitInputObligation>,
    funding: Option<AttemptHostFunding>,
    // A finite pass over original ready markers survives host-budget yield.
    // Resetting this to ready.len() on every turn would busy-loop when all
    // purposes are Full and ready markers outnumber one host allowance.
    scan_remaining: Option<usize>,
    rescan_requested: bool,
    pending: std::collections::VecDeque<PendingHandoff>,
    deferred_handoffs: usize,
    local_handoffs: LocalSourceHandoffs,
    local_sources_closing: bool,
    failure_handed_off: bool,
    external_closed: bool,
    attempt_timer: Option<InputId>,
    timer_source_closed: bool,
}
struct HostEntry {
    logical_identity: Option<novarocks_coordination_types::LogicalExecutionActorId>,
    // Retain the same original inventory through the host's actual exit.
    _logical_links: Option<Arc<super::logical::links::LogicalAttemptLinks>>,
    scope: ScopeHandle,
    registration: ActorRegistration,
    kind: CoordinatorActorKind,
    budget: usize,
    close_requested: AtomicBool,
    exit: watch::Sender<bool>,
    // The exclusive host turn takes this original state out, then releases
    // the mutex before every Source/ledger/executor operation and Waker.
    machine: Mutex<Option<HostMachine>>,
}

impl HostEntry {
    fn request_close(
        &self,
        runtime: &ActorRuntime<CoordinatorActor>,
    ) -> Result<(), ActorTurnError> {
        self.close_requested.store(true, Ordering::Release);
        match runtime.notify_host_actor(&self.registration) {
            // The matching registration can disappear between the close mark
            // and the wake. Only the exit receipt proves actual removal.
            Ok(())
            | Err(ActorTurnError::UnknownActor | ActorTurnError::EffectTicketOriginMismatch) => {
                Ok(())
            }
            Err(error) => Err(error),
        }
    }
}

/// Observation of one installed host's actual Actor and Scope removal.
pub(crate) struct HostExit {
    registration: ActorRegistration,
    runtime: ActorRuntime<CoordinatorActor>,
    original: Weak<HostEntry>,
    exited: watch::Receiver<bool>,
}
impl HostExit {
    /// Read-only observation of the same Actor and Scope removal. A copied
    /// receiver grants neither closure authority nor a substitute exit fact.
    pub(crate) fn observe_actual_exit(&self) -> watch::Receiver<bool> {
        self.exited.clone()
    }
    pub(crate) fn matches(&self, registration: &ActorRegistration) -> bool {
        self.registration.same_registration(registration)
    }

    /// Request closure of this attempt alone. The borrowed wait below
    /// remains the only proof that the original actor and Scope are gone.
    pub(crate) fn request_close(&self) -> Result<(), ActorTurnError> {
        if let Some(original) = self.original.upgrade() {
            original.request_close(&self.runtime)
        } else if *self.exited.borrow() {
            Ok(())
        } else {
            Err(ActorTurnError::Closed)
        }
    }

    pub(crate) async fn wait(&mut self) -> Result<(), watch::error::RecvError> {
        self.exited.wait_for(|exited| *exited).await.map(|_| ())
    }
}
pub(crate) struct HostBinding {
    pub(crate) scope: ScopeHandle,
    pub(crate) registration: ActorRegistration,
    pub(crate) kind: CoordinatorActorKind,
    pub(crate) config: ActorConfig,
    pub(crate) policy: CoordinatorLanePolicy,
    pub(crate) source: Box<dyn EffectSource>,
    pub(crate) executor: Arc<dyn EffectExecutor>,
    pub(crate) transport: Option<TransportRetirements>,
    pub(crate) ordered_observations: Option<OrderedObservationHost>,
    pub(crate) startup: Option<crate::task_execution::host::startup::AttemptStartupSource>,
    pub(crate) membership: Option<AttemptMembershipSource>,
    pub(crate) local_exit:
        Option<crate::task_execution::host::port::local_exit::LocalExitInputObligation>,
}
#[allow(
    dead_code,
    reason = "The refusal returns the original binding and typed cause before publication."
)]
pub(crate) struct HostRegistrationRefusal {
    pub(crate) reason: &'static str,
    pub(crate) runtime_error: Option<ActorTurnError>,
    pub(crate) binding: HostBinding,
}
struct RegistryState {
    open: bool,
    entries: BTreeMap<ScopeId, Arc<HostEntry>>,
    logical_routes: BTreeMap<u64, ScopeId>,
}
pub(crate) struct HostRegistry {
    runtime: ActorRuntime<CoordinatorActor>,
    ledger: RuntimeLedger,
    state: Mutex<RegistryState>,
    observations: Arc<CoordinatorHostObservations>,
    pub(crate) changed: Notify,
}
impl HostRegistry {
    pub(crate) fn new(
        runtime: ActorRuntime<CoordinatorActor>,
        ledger: RuntimeLedger,
        observations: Arc<CoordinatorHostObservations>,
    ) -> Self {
        Self {
            runtime,
            ledger,
            state: Mutex::new(RegistryState {
                open: true,
                entries: BTreeMap::new(),
                logical_routes: BTreeMap::new(),
            }),
            observations,
            changed: Notify::new(),
        }
    }
    #[cfg(test)]
    pub(crate) fn register(
        &self,
        binding: HostBinding,
    ) -> Result<HostExit, HostRegistrationRefusal> {
        self.register_with_funding(binding, &mut None)
    }

    #[cfg(test)]
    pub(crate) fn register_with_funding(
        &self,
        binding: HostBinding,
        funding: &mut Option<AttemptHostFunding>,
    ) -> Result<HostExit, HostRegistrationRefusal> {
        self.register_inner(binding, funding, None, None)
    }
    /// Store the SAME original exit capability before any notification can
    /// leave this call. The destination belongs to the caller's stable install
    /// custody; refusal returns the entire unpublished binding unchanged.
    pub(crate) fn register_with_funding_in(
        &self,
        binding: HostBinding,
        funding: &mut Option<AttemptHostFunding>,
        destination: &mut Option<HostExit>,
    ) -> Result<(), HostRegistrationRefusal> {
        self.register_inner_in(binding, funding, None, None, destination)
    }
    pub(crate) fn contains_logical(
        &self,
        identity: novarocks_coordination_types::LogicalExecutionActorId,
    ) -> bool {
        self.state
            .lock()
            .expect("coordinator host registry lock")
            .logical_routes
            .contains_key(&identity.get())
    }
    pub(crate) fn register_logical(
        &self,
        binding: HostBinding,
        identity: novarocks_coordination_types::LogicalExecutionActorId,
        links: Arc<super::logical::links::LogicalAttemptLinks>,
    ) -> Result<HostExit, HostRegistrationRefusal> {
        assert_eq!(binding.kind, CoordinatorActorKind::Logical);
        self.register_inner(binding, &mut None, Some(identity), Some(links))
    }
    fn register_inner(
        &self,
        binding: HostBinding,
        funding: &mut Option<AttemptHostFunding>,
        logical_identity: Option<novarocks_coordination_types::LogicalExecutionActorId>,
        logical_links: Option<Arc<super::logical::links::LogicalAttemptLinks>>,
    ) -> Result<HostExit, HostRegistrationRefusal> {
        let mut original = None;
        self.register_inner_in(
            binding,
            funding,
            logical_identity,
            logical_links,
            &mut original,
        )?;
        Ok(original.expect("same original registered HostExit"))
    }
    fn register_inner_in(
        &self,
        binding: HostBinding,
        funding: &mut Option<AttemptHostFunding>,
        logical_identity: Option<novarocks_coordination_types::LogicalExecutionActorId>,
        logical_links: Option<Arc<super::logical::links::LogicalAttemptLinks>>,
        destination: &mut Option<HostExit>,
    ) -> Result<(), HostRegistrationRefusal> {
        if destination.is_some() {
            return Err(HostRegistrationRefusal {
                reason: "original HostExit receiving slot is already occupied",
                runtime_error: None,
                binding,
            });
        }
        if !binding.registration.matches_scope(&binding.scope)
            || binding.transport.as_ref().is_some_and(|transport| {
                !transport.matches_registration(&self.runtime, &binding.registration)
            })
            || binding
                .ordered_observations
                .as_ref()
                .is_some_and(|observations| !observations.matches(&binding.registration))
            || binding.membership.as_ref().is_some_and(|membership| {
                !membership.matches(&binding.registration) || binding.startup.is_none()
            })
            || binding
                .local_exit
                .as_ref()
                .is_some_and(|local| !local.matches(&binding.registration))
        {
            return Err(HostRegistrationRefusal {
                reason: "original actor Scope binding differs",
                runtime_error: None,
                binding,
            });
        }
        match self
            .runtime
            .owns_scope(binding.registration.actor(), &binding.scope)
        {
            Ok(true) => {}
            Ok(false) => {
                return Err(HostRegistrationRefusal {
                    reason: "original actor runtime binding differs",
                    runtime_error: None,
                    binding,
                });
            }
            Err(error) => {
                return Err(HostRegistrationRefusal {
                    reason: "original actor runtime qualification failed",
                    runtime_error: Some(error),
                    binding,
                });
            }
        }
        if binding
            .startup
            .as_ref()
            .is_some_and(|startup| !startup.matches(&binding.registration))
        {
            return Err(HostRegistrationRefusal {
                reason: "startup position belongs to another actor registration",
                runtime_error: None,
                binding,
            });
        }
        let budget = binding.config.turn_budget;
        if binding
            .ordered_observations
            .as_ref()
            .is_some_and(|observations| !observations.fits_host_turn(binding.config.turn_budget))
        {
            return Err(HostRegistrationRefusal {
                reason: "host turn cannot visit the original observation roles",
                runtime_error: None,
                binding,
            });
        }
        if binding
            .membership
            .as_ref()
            .is_some_and(|source| source.visit_units() > binding.config.turn_budget)
        {
            return Err(HostRegistrationRefusal {
                reason: "host turn cannot visit the original membership roster",
                runtime_error: None,
                binding,
            });
        }
        let backing = binding
            .ordered_observations
            .as_ref()
            .and_then(OrderedObservationHost::backing_exit);
        if funding.as_ref().is_some_and(|funding| {
            !binding.scope.same_scope(funding.scope())
                || !backing
                    .as_ref()
                    .is_some_and(|backing| funding.owns_observation(backing))
        }) {
            return Err(HostRegistrationRefusal {
                reason: "attempt funding differs from the original Source work",
                runtime_error: None,
                binding,
            });
        }
        let mut state = self.state.lock().expect("coordinator host registry lock");
        if !state.open
            || state.entries.contains_key(&binding.scope.id())
            || logical_identity
                .is_some_and(|identity| state.logical_routes.contains_key(&identity.get()))
        {
            return Err(HostRegistrationRefusal {
                reason: "coordinator actor registration closed or duplicated",
                runtime_error: None,
                binding,
            });
        }
        let dispatch = EffectDispatch::with_runtime_owned_index(
            self.runtime.clone(),
            binding.registration.actor(),
            binding.policy,
        );
        let (exit, exited) = watch::channel(false);
        let start_after_registration = binding.startup.is_some();
        let funding = funding.take().map(|mut original| {
            original.bind_observation_exit(backing.expect("qualified paid observation backing"));
            original
        });
        let original = Arc::new(HostEntry {
            logical_identity,
            _logical_links: logical_links,
            scope: binding.scope,
            registration: binding.registration,
            kind: binding.kind,
            budget,
            close_requested: AtomicBool::new(false),
            exit,
            machine: Mutex::new(Some(HostMachine {
                withdrawals: Arc::default(),
                dispatch,
                policy: binding.policy,
                source: binding.source,
                executor: binding.executor,
                transport: binding.transport,
                ordered_observations: binding.ordered_observations,
                startup: binding.startup,
                membership: binding.membership,
                local_exit: binding.local_exit,
                funding,
                scan_remaining: None,
                rescan_requested: false,
                pending: std::collections::VecDeque::new(),
                deferred_handoffs: 0,
                local_handoffs: LocalSourceHandoffs::default(),
                local_sources_closing: false,
                failure_handed_off: false,
                external_closed: false,
                attempt_timer: None,
                timer_source_closed: false,
            })),
        });
        let observed = HostExit {
            registration: original.registration.clone(),
            runtime: self.runtime.clone(),
            original: Arc::downgrade(&original),
            exited,
        };
        if let Some(identity) = original.logical_identity {
            assert!(
                state
                    .logical_routes
                    .insert(identity.get(), original.scope.id())
                    .is_none()
            );
        }
        state.entries.insert(original.scope.id(), original);
        drop(state);
        *destination = Some(observed);
        if start_after_registration {
            self.runtime
                .notify_host_actor(
                    &destination
                        .as_ref()
                        .expect("original exit was stored")
                        .registration,
                )
                .expect("startup is scheduled on its installed original host");
        }
        self.changed.notify_waiters();
        Ok(())
    }
    pub(super) fn observation_owners(&self) -> (&RuntimeLedger, &ActorRuntime<CoordinatorActor>) {
        (&self.ledger, &self.runtime)
    }
    /// Read only the same original logical headers. No machine, ledger, Core,
    /// callback or Source is driven or reconstructed by an observation.
    pub(super) fn try_logical_observation(
        &self,
    ) -> Result<
        Option<super::metrics::LogicalProcessObservation>,
        novarocks_control_runtime::observation::EffectObservationError,
    > {
        use novarocks_control_runtime::observation::EffectObservationError;
        let entries = {
            let state = match self.state.try_lock() {
                Ok(state) => state,
                Err(std::sync::TryLockError::WouldBlock) => return Ok(None),
                Err(std::sync::TryLockError::Poisoned(_)) => {
                    return Err(EffectObservationError::Poisoned);
                }
            };
            state
                .entries
                .values()
                .filter(|entry| entry.kind == CoordinatorActorKind::Logical)
                .cloned()
                .collect::<Vec<_>>()
        };
        let mut result = super::metrics::LogicalProcessObservation::default();
        for entry in entries {
            let Some(sample) = entry
                ._logical_links
                .as_ref()
                .and_then(|links| links.try_logical_observation())
            else {
                return Ok(None);
            };
            let overflow = EffectObservationError::InventoryOverflow;
            result.actors = result.actors.checked_add(1).ok_or(overflow)?;
            result.completed_steps = result
                .completed_steps
                .checked_add(sample.completed_steps)
                .ok_or(overflow)?;
            result.last_step_effects = result
                .last_step_effects
                .checked_add(sample.last_step_effects)
                .ok_or(overflow)?;
            result.total_effects = result
                .total_effects
                .checked_add(sample.total_effects)
                .ok_or(overflow)?;
            result.max_step_effects = result.max_step_effects.max(sample.max_step_effects);
            result.outstanding_actions = result
                .outstanding_actions
                .checked_add(sample.outstanding_actions)
                .ok_or(overflow)?;
            if let Some(deadline) = sample.next_deadline_ns {
                result.next_deadline_ns = Some(
                    result
                        .next_deadline_ns
                        .map_or(deadline, |previous| previous.min(deadline)),
                );
            }
        }
        Ok(Some(result))
    }
    /// One source per original HostMachine/runtime batch inventory. A host
    /// turn holding its machine or an unavailable runtime read returns Busy;
    /// the observer never reconstructs another pending/capacity table.
    pub(super) fn try_effect_observation(
        &self,
    ) -> Result<
        Option<super::metrics::PendingEffectObservation>,
        novarocks_control_runtime::observation::EffectObservationError,
    > {
        use novarocks_control_runtime::observation::EffectObservationError;
        let entries = {
            let state = match self.state.try_lock() {
                Ok(state) => state,
                Err(std::sync::TryLockError::WouldBlock) => return Ok(None),
                Err(std::sync::TryLockError::Poisoned(_)) => {
                    return Err(EffectObservationError::Poisoned);
                }
            };
            state.entries.values().cloned().collect::<Vec<_>>()
        };
        let (mut pending, mut claimed, mut unindexed) = (0_u64, 0_u64, 0_u64);
        for entry in entries {
            let machine = match entry.machine.try_lock() {
                Ok(machine) => machine,
                Err(std::sync::TryLockError::WouldBlock) => return Ok(None),
                Err(std::sync::TryLockError::Poisoned(_)) => {
                    return Err(EffectObservationError::Poisoned);
                }
            };
            let Some(machine) = machine.as_ref() else {
                return Ok(None);
            };
            let Some(sample) = machine
                .dispatch
                .try_observation(&self.runtime, &entry.registration)?
            else {
                return Ok(None);
            };
            pending = pending
                .checked_add(
                    u64::try_from(sample.runtime.states.pending)
                        .map_err(|_| EffectObservationError::InventoryOverflow)?,
                )
                .ok_or(EffectObservationError::InventoryOverflow)?;
            claimed = claimed
                .checked_add(
                    u64::try_from(machine.pending.len())
                        .map_err(|_| EffectObservationError::InventoryOverflow)?,
                )
                .ok_or(EffectObservationError::InventoryOverflow)?;
            unindexed = unindexed
                .checked_add(
                    u64::try_from(sample.runtime.unindexed_batches)
                        .map_err(|_| EffectObservationError::InventoryOverflow)?,
                )
                .ok_or(EffectObservationError::InventoryOverflow)?;
        }
        Ok(Some(super::metrics::PendingEffectObservation {
            pending,
            claimed_not_handed_off: claimed,
            unindexed_inputs: unindexed,
        }))
    }
    pub(crate) fn close_registration(&self) {
        let entries = {
            let mut state = self.state.lock().expect("coordinator host registry lock");
            state.open = false;
            state.entries.values().cloned().collect::<Vec<_>>()
        };
        for entry in entries {
            entry
                .request_close(&self.runtime)
                .expect("actual closing actor registration");
        }
        self.changed.notify_waiters();
    }
    pub(crate) fn is_empty(&self) -> bool {
        self.state
            .lock()
            .expect("coordinator host registry lock")
            .entries
            .is_empty()
    }
    pub(crate) fn drive(&self, now: Tick, turn: ActorHostTurn<CoordinatorActor>) {
        let entry = self
            .state
            .lock()
            .expect("coordinator host registry lock")
            .entries
            .get(&turn.registration().scope_id())
            .cloned()
            .expect("every FE host turn has an original registered Source");
        assert!(
            entry.registration.same_registration(&turn.registration()),
            "host routing never revives equal numeric identities"
        );
        let mut machine = entry
            .machine
            .lock()
            .expect("coordinator host state lock")
            .take()
            .expect("one original exclusive host turn");
        let began = self.observations.now();
        let progress = self
            .drive_inner(&entry, &mut machine, &turn, now)
            .unwrap_or_else(|error| {
                eprintln!("Coordinator common host invariant failed: {error:?}");
                std::process::abort()
            });
        self.observations
            .host_turn(began, progress.units, progress.handoffs);
        if progress.retired {
            assert!(
                machine.pending.is_empty() && machine.dispatch.is_empty(),
                "retired Source has returned every original host object"
            );
            // Source progress already destroyed rich captures and retired all
            // actual report/header duties. Only neutral route/Core state drops.
            match turn.retire_actor() {
                Ok(core) => drop(core),
                Err((
                    ActorTurnError::Scheduler(
                        novarocks_control_runtime_core::scheduler::SchedulerError::Busy,
                    ),
                    original_turn,
                )) => {
                    // A finite Core claim is still physically active. Its
                    // original scheduler state, rather than a timer/capacity
                    // guess, proves there is remaining driver work to retry.
                    *entry.machine.lock().expect("coordinator host state lock") = Some(machine);
                    original_turn.release(true).unwrap_or_else(|error| {
                        eprintln!("Coordinator busy retirement release failed: {error:?}");
                        std::process::abort()
                    });
                    self.changed.notify_waiters();
                    return;
                }
                Err((error, _original_turn)) => {
                    eprintln!("Coordinator actor retirement invariant failed: {error:?}");
                    std::process::abort()
                }
            }
            self.ledger
                .remove_scope(entry.scope.id())
                .unwrap_or_else(|error| {
                    eprintln!("Coordinator Scope retirement failed: {error:?}");
                    std::process::abort()
                });
            {
                let mut state = self.state.lock().expect("coordinator host registry lock");
                state.entries.remove(&entry.scope.id());
                if let Some(identity) = entry.logical_identity {
                    assert_eq!(
                        state.logical_routes.remove(&identity.get()),
                        Some(entry.scope.id())
                    );
                }
            }
            entry.exit.send_replace(true);
        } else {
            *entry.machine.lock().expect("coordinator host state lock") = Some(machine);
            turn.release(progress.more).unwrap_or_else(|error| {
                eprintln!("Coordinator host turn release failed: {error:?}");
                std::process::abort()
            });
        }
        self.changed.notify_waiters();
    }
    fn drive_inner(
        &self,
        entry: &HostEntry,
        machine: &mut HostMachine,
        turn: &ActorHostTurn<CoordinatorActor>,
        now: Tick,
    ) -> Result<HostProgress, HostError> {
        let mut budget = entry.budget;
        let mut handoffs = 0;
        // A different owner can return a purpose position without retiring
        // any work in this host. Preserve its original notification until
        // the ready inventory receives a finite pass, even across budget cuts.
        if turn.was_notified() {
            machine.rescan_requested = true;
        }
        tracing::debug!(
            actor = ?entry.registration.actor(),
            scope = ?entry.scope.id(),
            epoch = ?entry.registration.initial_epoch(),
            ?now,
            notified = turn.was_notified(),
            budget,
            scan_remaining = ?machine.scan_remaining,
            rescan_requested = machine.rescan_requested,
            ready_positions = machine.dispatch.ready_positions(),
            pending_handoff = !machine.pending.is_empty(),
            "Host ready turn entered"
        );
        // Every dispatch observation can race the Core's real failure fence,
        // including indexing and defer after a Source callback. Preserve the
        // original custodian turn rather than escalating that race to abort.
        macro_rules! original_dispatch {
            ($operation:expr) => {
                match $operation {
                    Ok(value) => value,
                    Err(error) => {
                        if owner_failed_dispatch(&self.runtime, &entry.registration, &error)? {
                            machine.scan_remaining = None;
                            return Ok(HostProgress {
                                units: entry.budget - budget,
                                handoffs,
                                more: true,
                                retired: false,
                            });
                        }
                        return Err(error.into());
                    }
                }
            };
        }
        let failed = self.runtime.snapshot(entry.registration.actor())?.failed;
        if entry.close_requested.load(Ordering::Acquire) && !machine.external_closed {
            if let Some(observations) = &machine.ordered_observations {
                observations.fence_root_controls();
            }
            machine.source.close_external();
            machine.external_closed = true;
        }
        if failed {
            while let Some(pending) = machine.pending.pop_front() {
                machine.source.owner_failed_pending(pending);
            }
        }
        if failed && !machine.failure_handed_off {
            let actor = entry.registration.actor();
            if let FailureSourceState::ClosedPending(input) =
                self.runtime.failure_source_state(actor)?
            {
                budget -= 1;
                // The failure fence becomes visible before the supervisor
                // batch commits. The Core turn wakes this host on commit.
                match self.runtime.effect_inventory(actor, input, None, 1) {
                    Ok(effects) => {
                        if let [(descriptor, _)] = effects.as_slice() {
                            let ticket = self.runtime.take_effect(actor, input, descriptor.id)?;
                            self.runtime.validate_failure_effect_ticket(&ticket)?;
                            let observations = machine
                                .ordered_observations
                                .as_mut()
                                .map(OrderedObservationHost::fence_failed);
                            machine
                                .source
                                .owner_failed_cleanup(ticket, None, observations);
                            machine.failure_handed_off = true;
                            handoffs += 1;
                        }
                    }
                    Err(ActorTurnError::UnknownInput) => {}
                    Err(error) => return Err(error.into()),
                }
            }
        }
        let mut startup_more = false;
        if let Some(startup) = &mut machine.startup {
            if budget == 0 {
                startup_more = true;
            } else {
                budget -= 1;
                startup_more = startup.progress(failed, machine.external_closed)?;
                if startup.is_closed() {
                    if startup.is_ready()
                        && let Some(membership) = &mut machine.membership
                    {
                        membership.startup_complete();
                    }
                    machine.startup = None;
                }
            }
        }
        let transport = machine
            .transport
            .as_mut()
            .filter(|_| machine.source.transport_retirement_ready())
            .map(|transport| {
                // One original row visit per host turn leaves the original
                // indexing allowance available to make the Core and effects run.
                transport.progress(turn, budget.min(1), |effect, event| {
                    machine.source.transport_event(effect, event);
                })
            });
        if let Some(transport) = &transport {
            budget -= transport.units;
        }
        if !failed && let Some(observations) = &mut machine.ordered_observations {
            let progress = (|| {
                if observations.has_indexed() {
                    budget -= 1;
                    observations.retire_ready(&self.runtime)?;
                }
                observations.retire_read_progress(&mut budget)
            })();
            match progress {
                Ok(()) => {}
                Err(ObservationError::Runtime(
                    ActorTurnError::ActorFailed | ActorTurnError::Closed,
                )) if self.runtime.snapshot(entry.registration.actor())?.failed => {
                    // The original failure fence marks this host again.
                }
                Err(error) => return Err(error.into()),
            }
        }
        if failed
            && machine.failure_handed_off
            && let Some(observations) = &machine.ordered_observations
        {
            observations.retire_failed(&self.runtime, &mut budget)?;
        }
        let source_closing = machine.source.result_admission_closed();
        let notifications_closing = source_closing || machine.local_sources_closing;
        let hosted_timer = matches!(
            entry.kind,
            CoordinatorActorKind::Attempt | CoordinatorActorKind::Logical
        );
        let mut timer_more = false;
        if hosted_timer {
            let actor = entry.registration.actor();
            let close_timer = failed || !machine.source.seals_timer_with_drained_ingress();
            if (failed || source_closing)
                && !machine.timer_source_closed
                && (close_timer || self.runtime.snapshot(actor)?.external_open)
            {
                if budget == 0 {
                    timer_more = true;
                } else {
                    budget -= 1;
                    self.runtime.close_actor_admission(actor)?;
                    if close_timer {
                        self.runtime.close_timer_source(actor)?;
                        machine.timer_source_closed = true;
                    }
                }
            }
            if failed {
                // A failed Core can leave a filled Timer without committing
                // a batch. Timer has a unique builtin Source and no captures.
                machine.attempt_timer = self.runtime.pending_timer_input(actor)?;
            }
            if let Some(input) = machine.attempt_timer {
                if budget == 0 {
                    timer_more = true;
                } else {
                    budget -= 1;
                    match self.runtime.retire_input(actor, input) {
                        Ok(()) => machine.attempt_timer = None,
                        Err(ActorTurnError::InputStillQueued) if failed => {
                            if let Some((original, value)) =
                                self.runtime.take_failed_input(actor, InputClass::Timer)?
                            {
                                assert_eq!(original.input, input);
                                assert!(matches!(value, super::actor::CoordinatorInput::Timer));
                                timer_more = true;
                            }
                        }
                        Err(
                            ActorTurnError::InputStillQueued
                            | ActorTurnError::EffectsRemain
                            | ActorTurnError::ReservationsRemain
                            | ActorTurnError::MetadataStillPending,
                        ) => {}
                        Err(error) => return Err(error.into()),
                    }
                }
            }
        }
        let mut membership_more = false;
        if let Some(membership) = &mut machine.membership
            && membership.needs_progress(failed, notifications_closing)
        {
            let units = membership.visit_units();
            if budget < units {
                membership_more = true;
            } else {
                budget -= units;
                membership_more = membership.progress(failed, notifications_closing)?;
                if membership.is_closed() {
                    if !membership.has_original_errors() {
                        machine.membership = None;
                    } else if budget != 0 && machine.source.transport_retirement_ready() {
                        budget -= 1;
                        let original = membership.take_original_errors_after_exit().unwrap();
                        machine.membership = None;
                        machine.source.retain_transport_release(Box::new(original));
                        membership_more = true;
                    } else {
                        membership_more = true;
                    }
                }
            }
        }
        let mut local_exit_more = false;
        if let Some(local) = &mut machine.local_exit
            && local.needs_progress(failed, source_closing)
        {
            use crate::task_execution::host::port::local_exit::LocalExitInputObligation;
            if budget < LocalExitInputObligation::VISIT_UNITS {
                local_exit_more = true;
            } else {
                budget -= LocalExitInputObligation::VISIT_UNITS;
                let local_exited = !failed
                    && !source_closing
                    && machine.local_sources_closing
                    && local.waiting_for_local_exit()
                    && machine.membership.is_none()
                    && machine.source.local_convergence_exited()
                    && machine.pending.is_empty()
                    && machine.dispatch.is_empty()
                    && machine
                        .transport
                        .as_ref()
                        .is_none_or(TransportRetirements::is_empty)
                    && machine
                        .ordered_observations
                        .as_ref()
                        .is_none_or(OrderedObservationHost::ready_for_close)
                    && self.runtime.snapshot(entry.registration.actor())?.inputs == 0;
                local_exit_more = local.progress(failed, source_closing, local_exited)?;
                if local.is_closed() {
                    machine.local_exit = None;
                }
            }
        }
        let mut retired = machine
            .source
            .progress_retirement(&self.runtime, turn, now, budget);
        assert!(
            retired.units <= budget,
            "Source work uses the original finite host allowance"
        );
        budget -= retired.units;
        local_exit_more |= retired.progressed
            && machine
                .local_exit
                .as_ref()
                .is_some_and(|local| local.waiting_for_local_exit());
        // The original Source can finish admission in this progress call.
        // Schedule the remaining roles for their separate final visit.
        if !source_closing && machine.source.result_admission_closed() {
            membership_more |= machine.membership.is_some();
            local_exit_more |= machine.local_exit.is_some();
            timer_more |= hosted_timer && !machine.timer_source_closed;
        }
        if let Some(transport) = transport {
            retired.progressed |= transport.progressed;
            retired.more |= transport.more;
        }
        retired.retired &= machine
            .transport
            .as_ref()
            .is_none_or(TransportRetirements::is_empty);
        if machine.ordered_observations.is_some()
            && machine.source.can_close_ordered_observations(failed)
        {
            if budget == 0 {
                retired.more = true;
            } else {
                budget -= 1;
                if machine
                    .ordered_observations
                    .as_ref()
                    .is_some_and(OrderedObservationHost::ready_for_close)
                {
                    let original = machine.ordered_observations.take().unwrap();
                    machine.source.close_ordered_observations(original);
                    retired.progressed = true;
                    retired.more = true;
                    retired.retired = false;
                }
            }
        }
        retired.retired &= machine
            .ordered_observations
            .as_ref()
            .is_none_or(OrderedObservationHost::is_retired);
        retired.retired &= machine.startup.is_none()
            && machine.membership.is_none()
            && machine.local_exit.is_none();
        retired.more |= startup_more || membership_more || local_exit_more || timer_more;
        if retired.retired
            && matches!(
                self.runtime
                    .failure_source_state(entry.registration.actor())?,
                FailureSourceState::ClosedPending(_)
            )
        {
            retired.retired = false;
        }
        if retired.progressed && machine.scan_remaining.is_some() {
            machine.rescan_requested = true;
        }
        if retired.retired {
            if failed && !machine.dispatch.is_empty() {
                let drained = machine
                    .dispatch
                    .drain_failed_index_turn(&self.runtime, budget)?;
                // The API returns completion rather than actual units. Charge
                // its entire bounded allowance conservatively, never add work.
                budget = 0;
                if !drained {
                    return Ok(HostProgress {
                        units: entry.budget,
                        handoffs,
                        more: true,
                        retired: false,
                    });
                }
            }
            if hosted_timer
                && self
                    .runtime
                    .timer_source_state(entry.registration.actor())?
                    != TimerSourceState::ClosedDrained
            {
                return Ok(HostProgress {
                    units: entry.budget - budget,
                    handoffs,
                    more: retired.more || budget == 0,
                    retired: false,
                });
            }
            if let Some(funding) = &mut machine.funding {
                let progress = if budget == 0 {
                    FundingProgress::More
                } else {
                    budget -= 1;
                    funding.progress(&self.ledger, &self.runtime, &entry.registration)?
                };
                if !matches!(progress, FundingProgress::Retired) {
                    return Ok(HostProgress {
                        units: entry.budget - budget,
                        handoffs,
                        more: matches!(progress, FundingProgress::More),
                        retired: false,
                    });
                }
            }
            return Ok(HostProgress {
                units: entry.budget - budget,
                handoffs,
                more: false,
                retired: true,
            });
        }
        if failed {
            return Ok(HostProgress {
                units: entry.budget - budget,
                handoffs,
                more: retired.more,
                retired: false,
            });
        }
        let mut refused = std::mem::take(&mut machine.deferred_handoffs);
        let mut observation_advanced = false;
        let mut indexed_this_turn = false;
        if budget != 0 {
            let indexed = original_dispatch!(machine.dispatch.index_committed_with(
                &self.runtime,
                budget,
                |metadata| {
                    if let CoordinatorEffect::Attempt(effect) = metadata {
                        machine.withdrawals.index(effect);
                        machine.local_handoffs.index(effect);
                    }
                }
            ));
            budget -= indexed.units;
            indexed_this_turn = !indexed.inputs.is_empty();
            if hosted_timer
                && !indexed.inputs.is_empty()
                && let Some(timer) = self
                    .runtime
                    .pending_timer_input(entry.registration.actor())?
                && indexed.inputs.contains(&timer)
            {
                assert!(machine.attempt_timer.replace(timer).is_none());
                timer_more = true;
            }
            if !indexed.inputs.is_empty() && machine.scan_remaining.is_some() {
                machine.rescan_requested = true;
            }
            if let Some(observations) = &mut machine.ordered_observations {
                observation_advanced =
                    observations.index_committed(&self.runtime, &indexed.inputs)?;
            }
            if let Some(startup) = &mut machine.startup {
                startup_more |= startup.indexed(&indexed.inputs);
            }
            if let Some(membership) = &mut machine.membership {
                membership_more |= membership.index_committed(&indexed.inputs)?;
            }

            if let Some(local) = &mut machine.local_exit {
                local_exit_more |= local.index_committed(&indexed.inputs)?;
            }
            machine.source.core_consumed(&indexed.inputs);
            if !indexed.inputs.is_empty()
                && let Some(transport) = &machine.transport
            {
                transport.original_input_progress();
            }
        }
        if machine.scan_remaining.is_none() && machine.rescan_requested {
            machine.scan_remaining = Some(machine.dispatch.ready_positions());
            machine.rescan_requested = false;
        }
        while budget != 0 {
            if machine.pending.len() == refused {
                let remaining = machine
                    .scan_remaining
                    .get_or_insert_with(|| machine.dispatch.ready_positions());
                if *remaining == 0 {
                    break;
                }
                // A visit is paid even when this purpose is Full or the
                // original dependency/stop predicate currently blocks it.
                *remaining -= 1;
                budget -= 1;
                let candidate = match machine.dispatch.peek_candidate_with_stop_observation(
                    &self.runtime,
                    turn,
                    |metadata, stopped_business| match metadata {
                        CoordinatorEffect::Attempt(effect) => {
                            effect.handoff_for_dispatch(stopped_business)
                        }
                        _ => None,
                    },
                ) {
                    Ok(Some(candidate)) => candidate,
                    Ok(None) => {
                        machine.scan_remaining = Some(0);
                        break;
                    }
                    Err(error)
                        if owner_failed_dispatch(&self.runtime, &entry.registration, &error)? =>
                    {
                        machine.scan_remaining = None;
                        return Ok(HostProgress {
                            units: entry.budget - budget,
                            handoffs,
                            more: true,
                            retired: false,
                        });
                    }
                    Err(error) => return Err(error.into()),
                };
                let original = candidate.effect_ref();
                let Some(metadata) = candidate.metadata() else {
                    tracing::debug!(
                        target: "novarocks_original_wait",
                        process_id = std::process::id(),
                        actor = ?entry.registration.actor(),
                        input = ?original.input,
                        action = ?original.action,
                        budget,
                        scan_remaining = ?machine.scan_remaining,
                        rescan_requested = machine.rescan_requested,
                        ready_positions = machine.dispatch.ready_positions(),
                        "Host candidate runtime gate is not ready"
                    );
                    original_dispatch!(machine.dispatch.defer_candidate(&candidate));
                    continue;
                };
                tracing::debug!(
                    actor = ?entry.registration.actor(),
                    input = ?original.input,
                    action = ?original.action,
                    kind = host_effect_kind(metadata),
                    protocol_action = ?host_protocol_action(metadata),
                    budget,
                    scan_remaining = ?machine.scan_remaining,
                    rescan_requested = machine.rescan_requested,
                    ready_positions = machine.dispatch.ready_positions(),
                    "Host ready candidate visited"
                );
                if let CoordinatorEffect::AttemptRootControlProcessed(input) = metadata {
                    if let Some(ticket) = original_dispatch!(
                        machine.dispatch.claim_candidate(&self.runtime, &candidate)
                    ) {
                        assert_eq!(*input, ticket.input, "original root-control step");
                        let observations = machine
                            .ordered_observations
                            .as_mut()
                            .ok_or(ObservationError::InvalidRootControl)?;
                        observations.root_control_processed(ticket.input)?;
                        self.runtime
                            .effect_completed(ticket)
                            .map_err(|refusal| HostError::Runtime(refusal.error))?;
                        observation_advanced = true;
                    } else {
                        original_dispatch!(machine.dispatch.defer_candidate(&candidate));
                    }
                    continue;
                }
                if let CoordinatorEffect::AttemptNotice(notice) = metadata {
                    if machine.source.attempt_notice_ready(notice)
                        && let Some(ticket) = original_dispatch!(
                            machine.dispatch.claim_candidate(&self.runtime, &candidate)
                        )
                    {
                        machine.source.consume_attempt_notice(notice.clone());
                        self.runtime
                            .effect_completed(ticket)
                            .map_err(|refusal| HostError::Runtime(refusal.error))?;
                        observation_advanced |= notice.requires_reporting();
                    } else {
                        original_dispatch!(machine.dispatch.defer_candidate(&candidate));
                    }
                    continue;
                }
                if let CoordinatorEffect::Attempt(effect) = metadata
                    && matches!(
                        effect.protocol.body,
                        novarocks_attempt::effect::EffectBody::PrepareLocalConvergence
                            | novarocks_attempt::effect::EffectBody::CloseObservations
                    )
                {
                    // Earlier observation and pump commands must reach their
                    // original source before the corresponding fence.
                    let close_observations = matches!(
                        effect.protocol.body,
                        novarocks_attempt::effect::EffectBody::CloseObservations
                    );
                    if machine.local_handoffs.ready(close_observations)
                        && let Some(ticket) = original_dispatch!(
                            machine.dispatch.claim_candidate(&self.runtime, &candidate)
                        )
                    {
                        if close_observations {
                            machine.source.close_observations();
                            machine.local_sources_closing = true;
                            membership_more |= machine.membership.is_some();
                        } else {
                            if let Some(observations) = &machine.ordered_observations {
                                observations.fence_root_controls();
                            }
                            machine.source.begin_local_convergence();
                            machine
                                .local_exit
                                .as_mut()
                                .expect("original local exit input author")
                                .request_local_exit();
                        }
                        self.runtime
                            .effect_completed(ticket)
                            .map_err(|refusal| HostError::Runtime(refusal.error))?;
                        local_exit_more = true;
                    } else {
                        original_dispatch!(machine.dispatch.defer_candidate(&candidate));
                    }
                    continue;
                }
                if let CoordinatorEffect::Attempt(effect) = metadata
                    && let novarocks_attempt::effect::EffectBody::Withdraw { effect } =
                        effect.protocol.body
                {
                    if let Some(ticket) = original_dispatch!(
                        machine.dispatch.claim_candidate(&self.runtime, &candidate)
                    ) {
                        machine.withdrawals.withdraw(effect);
                        self.runtime
                            .effect_completed(ticket)
                            .map_err(|refusal| HostError::Runtime(refusal.error))?;
                        if let Some(transport) = &machine.transport {
                            transport.original_input_progress();
                        }
                        machine.rescan_requested = true;
                    } else {
                        original_dispatch!(machine.dispatch.defer_candidate(&candidate));
                    }
                    continue;
                }
                let independent = matches!(metadata,CoordinatorEffect::Attempt(effect) if effect.independent_transport());
                if (!machine.pending.is_empty() && !independent)
                    || machine.source.result_admission_closed()
                {
                    tracing::debug!(
                        target: "novarocks_original_wait",
                        process_id = std::process::id(),
                        actor = ?entry.registration.actor(),
                        input = ?original.input,
                        action = ?original.action,
                        kind = host_effect_kind(metadata),
                        protocol_action = ?host_protocol_action(metadata),
                        pending_handoff = !machine.pending.is_empty(),
                        "Host candidate deferred by pending handoff or closed Source"
                    );
                    original_dispatch!(machine.dispatch.defer_candidate(&candidate));
                    continue;
                }
                if !independent
                    && matches!(metadata, CoordinatorEffect::Attempt(effect) if effect.uses_join_custody())
                    && machine
                        .transport
                        .as_ref()
                        .is_some_and(|transport| !transport.has_room())
                {
                    tracing::debug!(
                        target: "novarocks_original_wait",
                        process_id = std::process::id(),
                        actor = ?entry.registration.actor(),
                        input = ?original.input,
                        action = ?original.action,
                        kind = host_effect_kind(metadata),
                        protocol_action = ?host_protocol_action(metadata),
                        "Host candidate transport retirement inventory is full"
                    );
                    original_dispatch!(machine.dispatch.defer_candidate(&candidate));
                    continue;
                }
                let Some(prepaid) = machine.source.prepay_result(metadata) else {
                    tracing::debug!(
                        target: "novarocks_original_wait",
                        process_id = std::process::id(),
                        actor = ?entry.registration.actor(),
                        input = ?original.input,
                        action = ?original.action,
                        kind = host_effect_kind(metadata),
                        protocol_action = ?host_protocol_action(metadata),
                        budget,
                        scan_remaining = ?machine.scan_remaining,
                        rescan_requested = machine.rescan_requested,
                        ready_positions = machine.dispatch.ready_positions(),
                        "Host candidate Source prepayment is unavailable"
                    );
                    // Rotate this same original marker, never its same-lane
                    // tail. An independent purpose may have its own paid role.
                    original_dispatch!(machine.dispatch.defer_candidate(&candidate));
                    continue;
                };
                // Prepay precedes this exact ticket and its step-guard claim.
                // A gate changing after peek returns the same unclaimed role;
                // the next visit rechecks readiness before borrowing again.
                let ticket = match machine.dispatch.claim_candidate(&self.runtime, &candidate) {
                    Ok(Some(ticket)) => ticket,
                    Ok(None) => {
                        tracing::debug!(
                            target: "novarocks_original_wait",
                            process_id = std::process::id(),
                            actor = ?entry.registration.actor(),
                            input = ?original.input,
                            action = ?original.action,
                            kind = host_effect_kind(metadata),
                            protocol_action = ?host_protocol_action(metadata),
                            "Host candidate claim lost readiness after original prepayment"
                        );
                        machine.source.return_unclaimed_result(prepaid);
                        original_dispatch!(machine.dispatch.defer_candidate(&candidate));
                        continue;
                    }
                    Err(error) => {
                        machine.source.return_unclaimed_result(prepaid);
                        if owner_failed_dispatch(&self.runtime, &entry.registration, &error)? {
                            machine.scan_remaining = None;
                            return Ok(HostProgress {
                                units: entry.budget - budget,
                                handoffs,
                                more: true,
                                retired: false,
                            });
                        }
                        return Err(error.into());
                    }
                };
                tracing::debug!(
                    actor = ?ticket.actor,
                    input = ?ticket.input,
                    action = ?ticket.descriptor.id,
                    kind = host_effect_kind(&ticket.effect),
                    protocol_action = ?host_protocol_action(&ticket.effect),
                    budget,
                    "Host candidate claimed its original ticket"
                );
                let binding =
                    match machine
                        .source
                        .try_bind_effect(&self.runtime, turn, &ticket, prepaid)
                    {
                        Ok(job) => job,
                        Err(refused)
                            if self.runtime.snapshot(entry.registration.actor())?.failed =>
                        {
                            if let Some(original) =
                                machine.source.owner_failed_binding(ticket, refused)
                            {
                                let Some(transport) = machine.transport.as_mut() else {
                                    machine.source.owner_failed_transport_refused(original);
                                    return Err(HostError::RetainedTransportRefused);
                                };
                                if let Err(original) = transport.track(original.0, original.1) {
                                    machine.source.owner_failed_transport_refused(original);
                                    return Err(HostError::RetainedTransportRefused);
                                }
                            }
                            machine.scan_remaining = None;
                            return Ok(HostProgress {
                                units: entry.budget - budget,
                                handoffs,
                                more: true,
                                retired: false,
                            });
                        }
                        Err(refused) => std::panic::resume_unwind(Box::new((ticket, refused))),
                    };
                let mut job = match binding {
                    PreparedEffectBinding::Job(job) => job,
                    PreparedEffectBinding::Retained {
                        transport: retirement,
                    } => {
                        tracing::debug!(
                            actor = ?ticket.actor,
                            input = ?ticket.input,
                            action = ?ticket.descriptor.id,
                            kind = host_effect_kind(&ticket.effect),
                            protocol_action = ?host_protocol_action(&ticket.effect),
                            budget,
                            "Host original binding retained by Source"
                        );
                        if let Some(retirement) = retirement {
                            let CoordinatorEffect::Attempt(effect) = &ticket.effect else {
                                std::panic::resume_unwind(Box::new((ticket, retirement)));
                            };
                            let Some(transport) = machine.transport.as_mut() else {
                                std::panic::resume_unwind(Box::new((ticket, retirement)));
                            };
                            if let Err((_, retirement)) =
                                transport.track(effect.clone(), retirement)
                            {
                                std::panic::resume_unwind(Box::new((ticket, retirement)));
                            }
                        }
                        // Exactly as for an accepted dispatcher handoff below,
                        // complete only this original ticket/dispatch position.
                        // The Source still owns the real job and its exit.
                        machine.local_handoffs.handed_off(&ticket.effect);
                        let lane = machine.policy.classify(&ticket.effect);
                        let receipt = self
                            .runtime
                            .effect_completed_with_receipt(ticket)
                            .map_err(|refusal| HostError::Runtime(refusal.error))?;
                        if let Some(transport) = &machine.transport {
                            transport.original_input_progress();
                        }
                        if let Some((key, EffectRelease::Completed)) = lane {
                            original_dispatch!(
                                machine
                                    .dispatch
                                    .completion_observed_with_receipt(key, &receipt)
                            );
                        }
                        if machine.scan_remaining.is_some() {
                            machine.rescan_requested = true;
                        }
                        handoffs += 1;
                        continue;
                    }
                };
                if let Some(retirement) = job.transport.take() {
                    let CoordinatorEffect::Attempt(effect) = &ticket.effect else {
                        std::panic::resume_unwind(Box::new((job, retirement)));
                    };
                    let Some(transport) = machine.transport.as_mut() else {
                        std::panic::resume_unwind(Box::new((job, retirement)));
                    };
                    if let Err((_, retirement)) = transport.track(effect.clone(), retirement) {
                        std::panic::resume_unwind(Box::new((job, retirement)));
                    }
                }
                machine.pending.push_front(PendingHandoff { ticket, job });
                if budget == 0 {
                    break;
                }
            }
            let pending = machine
                .pending
                .pop_front()
                .expect("one original prepared handoff");
            budget -= 1;
            match machine.executor.handoff(pending.job) {
                Err(job) => {
                    tracing::debug!(
                        target: "novarocks_original_wait",
                        process_id = std::process::id(),
                        actor = ?pending.ticket.actor,
                        input = ?pending.ticket.input,
                        action = ?pending.ticket.descriptor.id,
                        kind = host_effect_kind(&pending.ticket.effect),
                        protocol_action = ?host_protocol_action(&pending.ticket.effect),
                        budget,
                        "Host executor refused the same original handoff"
                    );
                    machine.pending.push_back(PendingHandoff {
                        ticket: pending.ticket,
                        job,
                    });
                    // Keep the actual job and visit each refused handoff once
                    // per pass. Unrelated control work may still be ready.
                    refused += 1;
                }
                Ok(()) => {
                    tracing::debug!(
                        actor = ?pending.ticket.actor,
                        input = ?pending.ticket.input,
                        action = ?pending.ticket.descriptor.id,
                        kind = host_effect_kind(&pending.ticket.effect),
                        protocol_action = ?host_protocol_action(&pending.ticket.effect),
                        budget,
                        "Host executor accepted the original handoff"
                    );
                    machine.local_handoffs.handed_off(&pending.ticket.effect);
                    let lane = machine.policy.classify(&pending.ticket.effect);
                    let receipt = self
                        .runtime
                        .effect_completed_with_receipt(pending.ticket)
                        .map_err(|refusal| HostError::Runtime(refusal.error))?;
                    if let Some(transport) = &machine.transport {
                        transport.original_input_progress();
                    }
                    if let Some((key, EffectRelease::Completed)) = lane {
                        original_dispatch!(
                            machine
                                .dispatch
                                .completion_observed_with_receipt(key, &receipt)
                        );
                    }
                    if machine.scan_remaining.is_some() {
                        // This actual completion may expose a same-lane head
                        // or satisfy an earlier deferred head's dependency.
                        // Its wake can be consumed before a yielded old pass
                        // ends, so retain the real change through that cut.
                        machine.rescan_requested = true;
                    }
                    handoffs += 1;
                }
            }
        }
        // Keep a fresh scan owed by actual indexing/retirement work across
        // the budget cut. Snapshot before clearing a completed Full pass so
        // an exact-budget pass does not restart without a real change.
        let initial_scan_pending = budget == 0
            && (retired.progressed || indexed_this_turn)
            && machine.scan_remaining.is_none()
            && machine.dispatch.ready_positions() != 0;
        if initial_scan_pending {
            machine.scan_remaining = Some(machine.dispatch.ready_positions());
        }
        let mut rescan = false;
        if machine.scan_remaining == Some(0) {
            machine.scan_remaining = None;
            if std::mem::take(&mut machine.rescan_requested) {
                let ready = machine.dispatch.ready_positions();
                if ready != 0 {
                    machine.scan_remaining = Some(ready);
                    rescan = true;
                }
            }
        }
        let more = retired.more
            || startup_more
            || membership_more
            || local_exit_more
            || timer_more
            || observation_advanced
            || initial_scan_pending
            || rescan
            || machine.dispatch.has_unindexed(&self.runtime)?
            || (budget == 0
                && (machine.scan_remaining.is_some_and(|n| n != 0)
                    || machine.pending.len() > refused));
        // Continue a yielded pass past the originals that already refused.
        // A later readiness notification starts a fresh pass after idle.
        if budget == 0 && more && machine.scan_remaining.is_some() {
            machine.deferred_handoffs = refused;
        }
        tracing::debug!(
            actor = ?entry.registration.actor(),
            ?now,
            budget,
            units = entry.budget - budget,
            handoffs,
            more,
            scan_remaining = ?machine.scan_remaining,
            rescan_requested = machine.rescan_requested,
            ready_positions = machine.dispatch.ready_positions(),
            pending_handoff = !machine.pending.is_empty(),
            source_progressed = retired.progressed,
            source_more = retired.more,
            indexed_this_turn,
            "Host ready turn completed"
        );
        Ok(HostProgress {
            units: entry.budget - budget,
            handoffs,
            more,
            retired: false,
        })
    }
}
fn host_protocol_action(effect: &CoordinatorEffect) -> Option<u64> {
    match effect {
        CoordinatorEffect::Attempt(effect) => Some(effect.protocol.id.get()),
        _ => None,
    }
}
fn host_effect_kind(effect: &CoordinatorEffect) -> &'static str {
    use novarocks_attempt::{effect::EffectBody, port_output::AttemptToLogicalBody};
    match effect {
        CoordinatorEffect::Attempt(effect) => match &effect.protocol.body {
            EffectBody::Port(message) => match &message.body {
                AttemptToLogicalBody::RootStatus(_) => "RootStatus",
                AttemptToLogicalBody::SealResult { .. } => "SealResult",
                AttemptToLogicalBody::TerminalControlResult { .. } => "TerminalControlResult",
                _ => "AttemptPort",
            },
            EffectBody::Publish(_) => "AttemptPublication",
            EffectBody::CloseObservations => "CloseObservations",
            EffectBody::PrepareLocalConvergence => "PrepareLocalConvergence",
            EffectBody::SendBatch { .. } => "SendBatch",
            EffectBody::OpenSubscription(_) => "OpenSubscription",
            EffectBody::CloseSubscription { .. } => "CloseSubscription",
            EffectBody::ConfirmReadState { .. } => "ConfirmReadState",
            EffectBody::ObserveProcess { .. } => "ObserveProcess",
            _ => "AttemptOther",
        },
        CoordinatorEffect::AttemptNotice(_) => "AttemptNotice",
        CoordinatorEffect::AttemptRootControlProcessed(_) => "AttemptRootControlProcessed",
        CoordinatorEffect::Logical(_) => "Logical",
        CoordinatorEffect::OwnerFailed { .. } => "OwnerFailed",
        #[cfg(test)]
        CoordinatorEffect::Test { .. } => "Test",
    }
}
fn must_handoff_before_local_close(
    effect: &super::transport_withdrawal::AttemptEffectEnvelope,
) -> bool {
    effect.is_pump_call()
        || effect.is_publication_call()
        || effect.is_subscription_open()
        || effect.is_subscription_control()
        || effect.is_read_confirmation()
}

fn owner_failed_dispatch(
    runtime: &ActorRuntime<CoordinatorActor>,
    registration: &ActorRegistration,
    error: &DispatchError,
) -> Result<bool, ActorTurnError> {
    match error {
        DispatchError::OwnerFailed | DispatchError::Runtime(ActorTurnError::ActorFailed) => {
            Ok(true)
        }
        // The original financial-author check can precede ActorFailed. Keep
        // that exact error when its author alone is invalid; only an actually
        // failed Core may enter the existing failure-custodian turn here.
        DispatchError::Runtime(ActorTurnError::InputAuthorInactive) => {
            Ok(runtime.snapshot(registration.actor())?.failed)
        }
        _ => Ok(false),
    }
}
struct HostProgress {
    units: usize,
    handoffs: usize,
    more: bool,
    retired: bool,
}
#[derive(Debug)]
#[allow(
    dead_code,
    reason = "The host reports the original runtime, dispatch or observation failure through Debug."
)]
enum HostError {
    RetainedTransportRefused,
    Runtime(ActorTurnError),
    Dispatch(DispatchError),
    Observation(ObservationError),
}
impl From<ActorTurnError> for HostError {
    fn from(error: ActorTurnError) -> Self {
        Self::Runtime(error)
    }
}
impl From<DispatchError> for HostError {
    fn from(error: DispatchError) -> Self {
        Self::Dispatch(error)
    }
}

impl From<ObservationError> for HostError {
    fn from(error: ObservationError) -> Self {
        Self::Observation(error)
    }
}

#[cfg(test)]
mod tests;
