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
//! executes an effect body, and never counts transport quota outside the ledger.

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
    adapter::AttemptCapacitySource,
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
    pub(crate) per_step_inventory: usize,
}
impl CoordinatorLanePolicy {
    pub(crate) fn logical(per_step_inventory: usize) -> Self {
        Self {
            per_step_inventory,
            lane: |effect| match effect {
                CoordinatorEffect::Logical(effect) => {
                    Some(CoordinatorLaneKey::Logical(effect.body.lane().into()))
                }
                _ => None,
            },
        }
    }
    pub(crate) fn attempt(per_step_inventory: usize) -> Self {
        use novarocks_attempt::effect::EffectBody;
        Self {
            per_step_inventory,
            lane: |effect| {
                let CoordinatorEffect::Attempt(effect) = effect else {
                    return None;
                };
                match &effect.protocol.body {
                    EffectBody::SendBatch { batch, .. } => Some(CoordinatorLaneKey::Send {
                        target: batch.backend,
                        lane: batch.lane,
                        control_progress: batch.control_progress,
                    }),
                    EffectBody::OpenSubscription(request) => {
                        Some(CoordinatorLaneKey::Subscription {
                            participation: request.participation,
                            generation: request.generation,
                        })
                    }
                    EffectBody::CloseSubscription {
                        participation,
                        generation,
                    }
                    | EffectBody::ConfirmReadState {
                        participation,
                        generation,
                        ..
                    } => Some(CoordinatorLaneKey::Subscription {
                        participation: *participation,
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
                    EffectBody::Publish(_) => Some(CoordinatorLaneKey::Publication),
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
    fn effect_inventory_limit(&self) -> usize {
        self.per_step_inventory
    }
}
pub(crate) struct PendingHandoff {
    pub(crate) ticket: EffectTicket<CoordinatorEffect>,
    pub(crate) job: PreparedEffectJob,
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
    capacity: Option<AttemptCapacitySource>,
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
    local_source_handoffs_pending: usize,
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
    pub(crate) capacity: Option<AttemptCapacitySource>,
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
            || binding
                .capacity
                .as_ref()
                .is_some_and(|capacity| !capacity.matches(&binding.registration))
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
        if binding.policy.per_step_inventory != binding.config.max_effects_per_step {
            return Err(HostRegistrationRefusal {
                reason: "effect lane inventory differs from original actor configuration",
                runtime_error: None,
                binding,
            });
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
        let Some(inventory) = binding
            .config
            .max_batches
            .checked_mul(binding.config.max_effects_per_step)
            .filter(|n| *n != 0)
        else {
            return Err(HostRegistrationRefusal {
                reason: "original effect inventory arithmetic",
                runtime_error: None,
                binding,
            });
        };
        // Indexing one entire atomic batch costs 1+max_effects. Its largest
        // admitted batch must fit even when the core's own turn budget is tiny.
        // The remainder is the original core turn allowance, not a new quota.
        let Some(budget) = binding
            .config
            .turn_budget
            .checked_add(binding.config.max_effects_per_step)
            .and_then(|n| n.checked_add(1))
        else {
            return Err(HostRegistrationRefusal {
                reason: "host turn work arithmetic",
                runtime_error: None,
                binding,
            });
        };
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
        let dispatch = EffectDispatch::with_completion_runtime(
            self.runtime.clone(),
            binding.registration.actor(),
            inventory,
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
                capacity: binding.capacity,
                membership: binding.membership,
                local_exit: binding.local_exit,
                funding,
                scan_remaining: None,
                rescan_requested: false,
                pending: std::collections::VecDeque::new(),
                deferred_handoffs: 0,
                local_source_handoffs_pending: 0,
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
        let mut capacity_more = false;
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
        if let Some(capacity) = &mut machine.capacity
            && capacity.needs_progress(failed, notifications_closing)
        {
            if budget == 0 {
                capacity_more = true;
            } else {
                budget -= 1;
                capacity_more = capacity.progress(failed, notifications_closing)?;
                if capacity.is_closed() {
                    machine.capacity = None;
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
                    && local.waiting_for_local_exit()
                    && machine.capacity.is_none()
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
            capacity_more |= machine.capacity.is_some();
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
            && machine.capacity.is_none()
            && machine.membership.is_none()
            && machine.local_exit.is_none();
        retired.more |=
            startup_more || capacity_more || membership_more || local_exit_more || timer_more;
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
                        if must_handoff_before_local_close(effect) {
                            machine.local_source_handoffs_pending += 1;
                        }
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
            if let Some(capacity) = &mut machine.capacity {
                capacity_more |= capacity.index_committed(&indexed.inputs)?;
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
                    )
                {
                    // The Core has fenced new pump and subscription commands.
                    // Every earlier command must reach its original Source.
                    if machine.local_source_handoffs_pending == 0
                        && let Some(ticket) = original_dispatch!(
                            machine.dispatch.claim_candidate(&self.runtime, &candidate)
                        )
                    {
                        if let Some(observations) = &machine.ordered_observations {
                            observations.fence_root_controls();
                        }
                        machine.local_sources_closing = true;
                        machine.source.begin_local_convergence();
                        machine
                            .local_exit
                            .as_mut()
                            .expect("original local exit input author")
                            .request_local_exit();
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
                        if matches!(&ticket.effect, CoordinatorEffect::Attempt(effect) if must_handoff_before_local_close(effect))
                        {
                            machine.local_source_handoffs_pending -= 1;
                        }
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
                    if matches!(&pending.ticket.effect, CoordinatorEffect::Attempt(effect) if must_handoff_before_local_close(effect))
                    {
                        machine.local_source_handoffs_pending -= 1;
                    }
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
            || capacity_more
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
            EffectBody::PrepareLocalConvergence => "PrepareLocalConvergence",
            EffectBody::EstablishAuthorization { .. } => "EstablishAuthorization",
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
mod tests {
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
    fn attempt_lane_keeps_withdrawal_and_unrelated_sends_independent() {
        use novarocks_attempt::{
            capacity::ReservationToken,
            config::DispatchLane,
            effect::{AttemptEffect, DispatchBatch, EffectBody, EffectClass},
        };
        use novarocks_coordination_types::AttemptActionId;
        use std::num::NonZeroU64;

        let policy = CoordinatorLanePolicy::attempt(3);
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
                    queued_bytes: 0,
                    queued_at: MonotonicInstant::from_origin(Duration::ZERO),
                    queued_inputs: Box::new([]),
                },
                reservation: Some(ReservationToken(id)),
            })
        };
        let first = novarocks_cluster_types::testkit::worker_process_id();
        let other = novarocks_cluster_types::testkit::worker_process_id();
        let classify = |target, lane, control| policy.classify(&send(target, lane, control));
        let create = classify(first, DispatchLane::Create, false);
        assert!(matches!(create, Some((_, EffectRelease::Completed))));
        assert_eq!(create, classify(first, DispatchLane::Create, false));
        assert_ne!(create, classify(other, DispatchLane::Create, false));
        assert_ne!(create, classify(first, DispatchLane::Update, false));
        assert_ne!(
            classify(first, DispatchLane::Update, false),
            classify(first, DispatchLane::Update, true)
        );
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
            policy: CoordinatorLanePolicy {
                lane: |_| None,
                per_step_inventory: 1,
            },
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
            capacity: None,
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
        let address =
            refused_binding.source.as_ref() as *const dyn EffectSource as *const () as usize;
        let refusal =
            match host.register_with_funding_in(refused_binding, &mut funding, &mut original) {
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
                policy: CoordinatorLanePolicy::attempt(1),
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
                capacity: None,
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
                policy: CoordinatorLanePolicy {
                    lane: |_| None,
                    per_step_inventory: 1,
                },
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
                capacity: None,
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
                std::future::poll_fn(|cx| std::task::Poll::Ready(
                    wait.as_mut().poll(cx).is_pending()
                ))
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
            RootControlBinding::for_registered_source(registration.clone(), activation, root)
                .unwrap(),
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
                policy: CoordinatorLanePolicy {
                    lane: |_| None,
                    per_step_inventory: 1,
                },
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
                capacity: None,
                membership: None,
                local_exit: Some(local_exit),
            })
            .unwrap_or_else(|refusal| {
                let reason = refusal.reason;
                let error = refusal.runtime_error;
                std::mem::forget(refusal.binding);
                panic!("actual original control Host registration: {reason}, {error:?}")
            });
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
        let complete =
            |index: usize, tickets: &mut Vec<Option<EffectTicket<CoordinatorEffect>>>| {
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
        use novarocks_execution_types::{ParticipationRef, RuntimeEndpoint};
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
        let participant = ParticipationRef::new(
            QueryExecutionId::new(QueryId::new(1, 1), AttemptId::new(1).unwrap()).unwrap(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let membership = MembershipTarget::register(
            registration.clone(),
            Arc::from([FrozenMember {
                participation: participant,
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
                policy: CoordinatorLanePolicy {
                    lane: |_| None,
                    per_step_inventory: 1,
                },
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
                capacity: None,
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

    #[tokio::test]
    async fn installed_host_indexes_each_capacity_input_and_cancels_the_original_wait() {
        use novarocks_control_runtime::transaction::RuntimeError;
        use novarocks_control_runtime_core::{
            capacity::ReservationResources,
            identity::DimensionId,
            scope::{WorkAdmission, WorkKind},
        };
        use std::task::Waker;

        struct CapacityProbe(Arc<Mutex<Vec<InputId>>>);
        impl TestActor for CapacityProbe {
            fn handle(
                &mut self,
                _: Tick,
                envelope: InputEnvelope,
                input: CoordinatorInput,
                _: &mut ActorStep<'_, CoordinatorEffect>,
            ) {
                assert!(matches!(input, CoordinatorInput::CapacityReleased));
                assert_eq!(envelope.class, InputClass::Ordinary);
                self.0.lock().unwrap().push(envelope.input);
            }
        }

        let quota = ResourceVector::new([(DimensionId::new(1).unwrap(), 1)]).unwrap();
        let ledger = RuntimeLedger::new(quota.clone());
        let generation = Generation::new(1).unwrap();
        let scope = ledger.open_scope_next(None, generation).unwrap();
        let runtime = ActorRuntime::new();
        let clock = Arc::new(CoordinatorClock(Arc::new(TestClock(Instant::now()))));
        let host = HostRegistry::new(
            runtime.clone(),
            ledger.clone(),
            Arc::new(CoordinatorHostObservations::new(clock)),
        );
        let actor = ActorId::new(1).unwrap();
        let source = ActorId::new(2).unwrap();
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
                CoordinatorActor::Test(Box::new(CapacityProbe(observed.clone()))),
                config,
            )
            .unwrap_or_else(|(error, _)| panic!("original actor registration: {error:?}"));
        let position = runtime
            .reserve_input(actor, source, InputClass::Ordinary)
            .unwrap()
            .into_standing_input()
            .unwrap();
        let registrant = Arc::new(scope.capacity_registrant(Waker::noop().clone()).unwrap());
        let capacity =
            AttemptCapacitySource::new(registration.clone(), position, registrant.clone());
        let mut exit = host
            .register(HostBinding {
                scope: scope.clone(),
                registration,
                kind: CoordinatorActorKind::Test,
                config,
                policy: CoordinatorLanePolicy {
                    lane: |_| None,
                    per_step_inventory: 1,
                },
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
                capacity: Some(capacity),
                membership: None,
                local_exit: None,
            })
            .unwrap_or_else(|_| panic!("install original capacity Source"));
        let occupy = || {
            let blocker = scope
                .reserve_next(
                    generation,
                    ReservationResources::for_work(quota.clone()),
                    WorkKind::Business,
                    WorkAdmission::External,
                )
                .unwrap();
            assert!(matches!(
                scope.reserve_next_or_wait(
                    generation,
                    ReservationResources::for_work(quota.clone()),
                    WorkKind::Business,
                    WorkAdmission::External,
                    &registrant,
                ),
                Err(RuntimeError::CapacityDenied(_))
            ));
            blocker
        };
        let pending = || runtime.standing_input_inventory(actor, None, 1).unwrap()[0].in_flight;
        let drive = || {
            host.drive(
                Tick(1),
                runtime.claim_host_actor().expect("original host wake"),
            );
        };
        drop(occupy());
        let first = pending().unwrap();
        drop(occupy());
        assert_eq!(pending(), Some(first));
        assert!(runtime.poll_one(Tick(1)).unwrap());

        drive();
        assert_eq!(
            pending(),
            Some(first),
            "indexing retains the original occurrence"
        );
        drive();
        let second = pending().unwrap();
        assert_ne!(second, first);
        assert_eq!(*observed.lock().unwrap(), [first]);

        let blocker = occupy();
        let waits = || {
            ledger
                .try_capacity_waiter_snapshot()
                .unwrap()
                .unwrap()
                .logical_waiters
        };
        assert_eq!(waits(), 1);
        exit.request_close().unwrap();
        drive();
        assert_eq!(waits(), 0);
        assert_eq!(pending(), Some(second));
        drop(blocker);

        assert!(runtime.poll_one(Tick(1)).unwrap());
        assert_eq!(*observed.lock().unwrap(), [first, second]);
        for _ in 0..8 {
            let Some(turn) = runtime.claim_host_actor() else {
                break;
            };
            host.drive(Tick(1), turn);
        }
        assert!(host.is_empty() && runtime.is_empty() && ledger.is_empty());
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
                policy: CoordinatorLanePolicy {
                    lane: |_| None,
                    per_step_inventory: config.max_effects_per_step
                },
                source: Box::new(MetadataSource {
                    scope: source_scope,
                    closing: false,
                    retire_batches: true,
                    local_exited: None,
                }),
                executor: Arc::new(NoExecutor),
                transport: None,
                startup: None,
                capacity: None,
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
        let (custody, exit) = ExitCustody::from_admitted(
            ReportedWork::try_new(work, capacity, report.clone()).unwrap(),
        );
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
                    per_step_inventory: 1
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
                capacity: None,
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
            Arc::new(MemberServicePort(Some(tokio::sync::watch::channel(0).0))),
        )
        .unwrap_or_else(|e| panic!("actual FE runtime start: {e:?}"));
        let attempts = owner.attempts();
        let runtime = attempts.actor_runtime().clone();
        let ledger = attempts.ledger().clone();
        let scope = ledger
            .open_scope_next(None, Generation::new(1).unwrap())
            .unwrap();
        let mut resources = attempts
            .transport_capacity()
            .queue_resources(
                novarocks_cluster_types::testkit::worker_process_id(),
                1,
                256,
            )
            .unwrap();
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
        let (custody, exit) = ExitCustody::from_admitted(
            ReportedWork::try_new(work, capacity, report.clone()).unwrap(),
        );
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
                        policy: CoordinatorLanePolicy {
                            lane: |_| None,
                            per_step_inventory: 1
                        },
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
                        capacity: None,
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
        let process = gathered
            .iter()
            .find(|family| family.get_name() == "novarocks_control_runtime_transport_process")
            .unwrap();
        let used_items = process
            .get_metric()
            .iter()
            .find(|metric| {
                metric
                    .get_label()
                    .iter()
                    .any(|label| label.get_name() == "dimension" && label.get_value() == "1")
                    && metric
                        .get_label()
                        .iter()
                        .any(|label| label.get_name() == "resource" && label.get_value() == "used")
            })
            .unwrap();
        assert_eq!(
            used_items.get_gauge().get_value(),
            1.0,
            "metrics read the original charged process dimension"
        );
        let pending = owner
            .shutdown_until(Instant::now() + Duration::from_millis(20))
            .await;
        let Err(CoordinatorShutdownError::Pending(snapshot)) = pending else {
            panic!("physical holders must block shutdown");
        };
        assert!(
            !snapshot.actors_drained && !snapshot.ledger_drained && !snapshot.host_routes_drained
        );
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
}
