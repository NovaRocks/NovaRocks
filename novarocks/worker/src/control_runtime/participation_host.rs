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

//! The original Participation admission owns its isolated actor scope. Bootstrap
//! only transfers the existing guard and establishes finite metadata roles;
//! it does not run materialization, publish Active, or infer any host exit.

pub(super) mod failure;
pub(super) mod failure_tail;
mod io_handoff;
pub(crate) mod observation;
pub(crate) use io_handoff::ParticipationIoHandoffError;
pub(crate) mod root_read;
pub(crate) use root_read::{NodeRootDelivery, NodeRootRead, RootReadError};
pub(super) mod task_io;
pub(crate) use task_io::TaskIoPorts;
mod internal;
mod owner_control;
mod teardown;
pub(crate) mod work_issuer;
pub(crate) use internal::ParticipationInternalAdvance;
mod execution_observation;
mod progress;
mod root_census;
pub(crate) use owner_control::OwnerFenceDelivery;
pub(crate) use progress::{ParticipationHostProgress, ParticipationHostProgressError};

use super::{
    actors::{ParticipationActor, WorkerAction, WorkerActor},
    effect_dispatch::{EffectDispatch, EffectRef},
    establish_route::{EstablishRouteCustody, EstablishRouteError},
    participation_host_jobs::{
        ParticipationHostJobBinding, ParticipationHostJobError, ParticipationHostJobs,
    },
    participation_io::{
        PARTICIPATION_IO_CALLBACKS, PARTICIPATION_IO_STORAGE, ParticipationIoError,
        ParticipationIoInventory,
    },
    participation_lifecycle::{PARTICIPATION_LIFECYCLE_STORAGE, ParticipationLifecycle},
    participation_ready::{ParticipationReadyError, ParticipationReadyNotice},
    task::{TaskHostBinding, TaskHostError, TaskHostOwner, TaskHostRecord},
};
use crate::{
    control_admission::AdmissionStorage,
    control_runtime_policy::{ControlRuntimePolicy, StorageNeed},
};
use novarocks_control_runtime::{
    actor_turn::{ActorRegistration, ActorRuntime, ActorTurnError, EffectTicket},
    obligation::{ReservationObligation, WorkChildAuthority, WorkObligation},
    transaction::{RuntimeError, RuntimeLedger, ScopeHandle},
};
use novarocks_control_runtime_core::{
    capacity::ReservationResources,
    identity::{ActorId, InputId, ReservationId},
    mailbox::InputClass,
    scope::{WorkAdmission, WorkKind},
};
use novarocks_execution_types::{ParticipationRef, TaskIdentity};
use novarocks_worker_decisions::{control::ControlEffect, participation::ParticipationCore};
use std::{collections::BTreeMap, sync::Arc};

// The actual child-scope metadata holders. The original admission and the
// child-scope parent link are the other two Work records, in the Control scope.
const LOCAL_ROLES: [WorkKind; 3] = [WorkKind::Step, WorkKind::Step, WorkKind::Cleanup];
const LIFETIME: usize = 0;
const TIMER: usize = 1;
const FAILURE: usize = 2;

/// Exactly this bootstrap's metadata, independent of Task/request/root pools.
/// Includes the fixed M/R/opaque-holder inventory. Jobs must bind those actual
/// roles and both callbacks before capture; shared-domain U is still separate.
pub(crate) const PARTICIPATION_BOOTSTRAP_STORAGE: StorageNeed = StorageNeed {
    inputs: 1
        + novarocks_control_runtime::actor_turn::ISOLATED_FAILURE_INPUT_POSITIONS
        + PARTICIPATION_IO_STORAGE.inputs
        + PARTICIPATION_LIFECYCLE_STORAGE.inputs
        + owner_control::OWNER_CONTROL_STORAGE.inputs
        + internal::PARTICIPATION_INTERNAL_STORAGE.inputs,
    batches: 1
        + novarocks_control_runtime::actor_turn::ISOLATED_FAILURE_INPUT_POSITIONS
        + PARTICIPATION_IO_STORAGE.batches
        + PARTICIPATION_LIFECYCLE_STORAGE.batches
        + owner_control::OWNER_CONTROL_STORAGE.batches
        + internal::PARTICIPATION_INTERNAL_STORAGE.batches,
    effects: (1 + novarocks_control_runtime::actor_turn::ISOLATED_FAILURE_INPUT_POSITIONS)
        * crate::control_runtime::actors::ParticipationActor::BATCH_SLOTS
        + PARTICIPATION_IO_STORAGE.effects
        + PARTICIPATION_LIFECYCLE_STORAGE.effects
        + owner_control::OWNER_CONTROL_STORAGE.effects
        + internal::PARTICIPATION_INTERNAL_STORAGE.effects,
    cuts: 0,
    replies: 0,
    completions: PARTICIPATION_IO_STORAGE.completions,
    // The same failure Work serially retains one original projection,
    // abandoned neutral body or final panic and its physical return cell.
    captures: PARTICIPATION_IO_STORAGE.captures + failure_tail::FAILURE_TAIL_CAPTURES,
    work: LOCAL_ROLES.len() + 2 + PARTICIPATION_IO_STORAGE.work,
};

pub(crate) struct ParticipationHostBinding {
    pub info_max_age: std::time::Duration,
    pub actor: ActorId,
    pub core: ParticipationCore,
    pub policy: ControlRuntimePolicy,
    pub storage: AdmissionStorage,
    pub health: Arc<novarocks_execution::runtime::execution_health::ExecutionHealth>,
}

#[derive(Debug)]
pub(crate) enum ParticipationHostError {
    WrongEffect,
    WrongRuntime,
    WrongParticipation,
    WrongEstablishment,
    InvalidGeometry,
    InvalidStoragePolicy,
    BootstrapUnfunded,
    TaskAlreadyOwned,
    TaskNotOwned,
    TaskStillOwned,
    MissingLifecycleExecutor,
    MissingCapacitySignal,
    RemovalSubmit(super::host_executor::HostSubmitError),
    Capacity(super::task_capacity::TaskCapacityError),
    ActorTurn(ActorTurnError),
    Runtime(RuntimeError),
    AdmissionBindInvariant(RuntimeError),
    Task(TaskHostError),
    Io(ParticipationIoError),
    HostJob(ParticipationHostJobError),
    Ready(ParticipationReadyError),
    RootRead(root_read::RootReadError),
}
impl std::fmt::Display for ParticipationHostError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::WrongEffect => f.write_str("Participation host received the wrong effect"),
            Self::WrongRuntime => f.write_str("Participation host belongs to another runtime"),
            Self::WrongParticipation => f.write_str("Participation host identity does not match"),
            Self::WrongEstablishment => {
                f.write_str("Participation host establishment does not match its original request")
            }
            Self::InvalidGeometry => f.write_str("Participation host storage geometry is invalid"),
            Self::InvalidStoragePolicy => {
                f.write_str("Participation host storage policy is invalid")
            }
            Self::BootstrapUnfunded => {
                f.write_str("Participation host bootstrap has no original funding")
            }
            Self::TaskAlreadyOwned => f.write_str("Participation already owns the original Task"),
            Self::TaskNotOwned => f.write_str("Participation does not own this Task"),
            Self::TaskStillOwned => {
                f.write_str("Participation still owns the original Task inventory")
            }
            Self::MissingLifecycleExecutor => {
                f.write_str("Participation lifecycle executor is missing")
            }
            Self::MissingCapacitySignal => {
                f.write_str("Participation capacity notification source is missing")
            }
            Self::RemovalSubmit(error) => {
                write!(f, "Participation removal submission failed: {error:?}")
            }
            Self::Capacity(error) => {
                write!(f, "Participation capacity notification failed: {error:?}")
            }
            Self::ActorTurn(error) => write!(
                f,
                "Participation host input or publication operation failed: {error}"
            ),
            Self::Runtime(error) => write!(f, "Participation host role operation failed: {error}"),
            Self::AdmissionBindInvariant(error) => write!(
                f,
                "Participation committed admission binding invariant failed: {error}"
            ),
            Self::Task(error) => {
                write!(f, "Participation Task ownership operation failed: {error}")
            }
            Self::Io(error) => write!(f, "Participation I/O ownership operation failed: {error}"),
            Self::HostJob(error) => write!(f, "Participation host job failed: {error}"),
            Self::Ready(error) => {
                write!(f, "Participation readiness notification failed: {error:?}")
            }
            Self::RootRead(original) => {
                // Only the closed boundary tag is inspected. Channel causes
                // may retain foreign failure objects whose formatter is not
                // safe to invoke from this metadata diagnostic.
                use root_read::RootReadError;
                f.write_str(match original {
                    RootReadError::ForeignProcess => "Root read targets another backend process",
                    RootReadError::UnknownParticipation => {
                        "Participation Root read targets an unknown Participation"
                    }
                    RootReadError::ParticipationRemoved => {
                        "Participation Root read targets a removed Participation"
                    }
                    RootReadError::Request(_) => {
                        "Participation Root read request admission failed; original typed cause retained"
                    }
                    RootReadError::Task(_) => {
                        "Participation Root Task read failed; original typed cause retained"
                    }
                    RootReadError::Channel(_) => {
                        "Participation Root channel read failed; original typed cause retained"
                    }
                    RootReadError::UnknownTask => "Participation Root read targets an unknown Task",
                    RootReadError::Capacity(_) => {
                        "Participation Root read capacity was refused; original facts retained"
                    }
                    RootReadError::Closed { .. } => "Participation Root read channel is sealed",
                    RootReadError::WrongOwner => "Participation Root read belongs to another owner",
                })
            }
        }
    }
}
impl std::error::Error for ParticipationHostError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ActorTurn(error) => Some(error),
            Self::Runtime(error) | Self::AdmissionBindInvariant(error) => Some(error),
            Self::Task(error) => Some(error),
            Self::Io(error) => Some(error),
            Self::HostJob(error) => Some(error),
            Self::WrongEffect
            | Self::WrongRuntime
            | Self::WrongParticipation
            | Self::WrongEstablishment
            | Self::InvalidGeometry
            | Self::InvalidStoragePolicy
            | Self::BootstrapUnfunded
            | Self::TaskAlreadyOwned
            | Self::TaskNotOwned
            | Self::TaskStillOwned
            | Self::MissingLifecycleExecutor
            | Self::MissingCapacitySignal
            | Self::RemovalSubmit(_)
            | Self::Capacity(_)
            | Self::Ready(_)
            | Self::RootRead(_) => None,
        }
    }
}

pub(crate) struct HostMetadataResources {
    pub work: WorkObligation,
    pub capacity: ReservationObligation,
}

/// This is the original, possibly partial bootstrap inventory. Failure returns
/// it intact to the live host owner; it never drops a bound admission as unused
/// or reports a half-registered Participation as successfully materialized.
#[must_use = "The host must retain the original Participation payer and every admitted role"]
pub(crate) struct ParticipationHostResources {
    pub(super) observation: Option<observation::ParticipationObservation>,
    pub(super) observation_projection: Option<observation::ObservationProjection>,
    pub(in crate::control_runtime) root_reads: root_read::RootReadState,
    teardown: teardown::ParticipationTeardownState,
    pub(super) control_admission_closed: bool,
    pub(super) execution_close_epoch: Option<novarocks_control_runtime_core::identity::Generation>,
    pub admission: HostMetadataResources,
    pub scope: Option<ScopeHandle>,
    pub metadata_resources: Vec<HostMetadataResources>,
    pub registered: bool,
    registration: Option<ActorRegistration>,
    pub routes: BTreeMap<InputId, Arc<EstablishRouteCustody>>,
    pub owner_control: owner_control::OwnerControl,
    pub(in crate::control_runtime) internal: internal::ParticipationInternal,
    pub io: Option<ParticipationIoInventory>,
    pub host_jobs: Option<ParticipationHostJobs>,
    pub(super) work_registry: Option<work_issuer::ParticipationWorkRegistry>,
    health: Arc<novarocks_execution::runtime::execution_health::ExecutionHealth>,
    pending_host_jobs: progress::PendingHostJobs,
    pub lifecycle: Option<ParticipationLifecycle>,
    pub(super) removal: Option<super::participation_removal::ParticipationRemovalOwner>,
    pub(super) removal_job: Option<task_io::TaskIoHostJob>,
    pub notice: Option<ParticipationReadyNotice>,
    io_attempted: bool,
    pub requests: BTreeMap<
        novarocks_control_runtime_core::identity::ScopedWorkRef,
        requests::ParticipationRequestCustody,
    >,
    failure: Option<failure::ScopeFailureOwner>,
    pub request_partials: BTreeMap<
        novarocks_control_runtime_core::identity::ScopedWorkRef,
        requests::ParticipationRequestAdmissionPartial,
    >,
}

pub(crate) struct ParticipationHostRefusal {
    pub error: ParticipationHostError,
    pub resources: Option<Box<ParticipationHostResources>>,
}
impl std::fmt::Debug for ParticipationHostRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParticipationHostRefusal")
            .field("error", &self.error)
            .field("retains_original_admission", &self.resources.is_some())
            .finish()
    }
}

/// The Participation's actual host-side owner. This table contains the original
/// Task custodians, rather than copies of their protocol state or quota counts.
pub(crate) struct ParticipationHostRecord {
    pub(super) final_info_expiry: super::lifecycle_read::FinalInfoExpiry,
    seal_reported: bool,
    pub(super) final_info:
        tokio::sync::watch::Sender<Option<super::lifecycle_read::FinalParticipationResult>>,
    local_work: Option<crate::WorkerLocalWork>,
    identity: ParticipationRef,
    actor: ActorId,
    control: ActorId,
    control_registration: ActorRegistration,
    // The original Materialize ticket was validated by this exact runtime.
    // A caller-supplied runtime or matching numeric IDs cannot replace it.
    control_runtime: ActorRuntime<WorkerActor>,
    ledger: RuntimeLedger,
    /// Original process ingress Scope; retained requests never derive Work
    /// from the Participation execution lifetime or its parent-link.
    request_scope: ScopeHandle,
    /// Issued only by this process Root's actual baseline Work. This does not
    /// keep a Participation execution owner or a caller's R alive.
    process_source_parent: WorkChildAuthority,
    establishment: novarocks_worker_decisions::participation::HeaderClaim,
    initial_generation: novarocks_control_runtime_core::identity::Generation,
    info_max_age: std::time::Duration,
    resources: ParticipationHostResources,
    tasks: BTreeMap<TaskIdentity, TaskHostOwner>,
    retired_task_reads: BTreeMap<TaskIdentity, Arc<super::lifecycle_read::TaskReadSnapshot>>,
    task_read_waiters: requests::deferred_read::TaskReadWaiters,
    task_io: task_io::TaskIoState,
    #[cfg(test)]
    normal_retire_handoff_gate: Option<TaskIdentity>,
    root_issuance_sealed: bool,
    loading_storage: ReservationResources,
    live_task_counter: Option<Arc<std::sync::atomic::AtomicU64>>,
    task_input_positions: [usize; 4],
    pub dispatch: EffectDispatch,
    request_inputs: BTreeMap<InputId, novarocks_control_runtime_core::identity::ScopedWorkRef>,
    task_request_cuts: BTreeMap<
        (
            TaskIdentity,
            novarocks_worker_decisions::proposal_summary::CutId,
        ),
        novarocks_control_runtime_core::identity::ScopedWorkRef,
    >,
}
impl ParticipationHostRecord {
    pub(crate) fn bind_local_activity(&mut self, activity: crate::WorkerLocalActivity) {
        self.local_work
            .get_or_insert_with(|| activity.participation(self.identity));
    }
    fn begin_local_cleanup(&self) {
        if let Some(work) = &self.local_work {
            work.begin_cleanup();
        }
    }
    fn finish_local_cleanup(&mut self) {
        if let Some(work) = self.local_work.take() {
            work.exited();
        }
    }
    pub(crate) fn observe_local_activity(&self) {
        let Some(work) = self.local_work.as_ref() else {
            return;
        };
        if !work.cleanup_started() {
            return;
        }
        // A child's retained execution and its disposal tail are charged to
        // that child. Independent M/R/H callbacks and sends still count here.
        let child = !self.tasks.is_empty() || self.task_io.has_retiring_tasks();
        // Before the Task cursor finishes, SealRoot is still waiting on
        // installation results from those original Tasks. Only the retained
        // Root seal issued after that cut is independent Participation work.
        let sealing_retained =
            self.resources.pending_host_jobs.actor_seal.is_some() && self.task_io_roots_sealed();
        let own = !child
            || sealing_retained
            || self
                .resources
                .host_jobs
                .as_ref()
                .is_some_and(|jobs| jobs.has_active_callback())
            || self
                .resources
                .work_registry
                .as_ref()
                .is_some_and(|registry| registry.has_independent_work());
        work.set_own_activity(own, !child);
    }

    pub(super) fn requires_task_catalogs(&self) -> bool {
        self.establishment.semantics.requires_task_catalogs
    }

    pub(crate) fn adopt(
        runtime: &ActorRuntime<WorkerActor>,
        ledger: &RuntimeLedger,
        ticket: &EffectTicket<WorkerAction>,
        binding: ParticipationHostBinding,
        process_source_parent: WorkChildAuthority,
    ) -> Result<Self, ParticipationHostRefusal> {
        let no_owner = |error| ParticipationHostRefusal {
            error,
            resources: None,
        };
        let control_registration = runtime
            .registration_from_effect(ticket)
            .map_err(|error| no_owner(ParticipationHostError::ActorTurn(error)))?;
        let (participation, reservation, generation, establishment) = match &ticket.effect {
            WorkerAction::Control {
                effect:
                    ControlEffect::Materialize {
                        participation,
                        reservation,
                        generation,
                        header: establishment,
                        ..
                    },
                admitted: Some(original),
            } if original.get() == reservation.get() => {
                (*participation, *reservation, *generation, *establishment)
            }
            _ => return Err(no_owner(ParticipationHostError::WrongEffect)),
        };
        if binding.core.identity() != participation || binding.core.generation() != generation {
            return Err(no_owner(ParticipationHostError::WrongParticipation));
        }
        if binding.core.header() != establishment {
            return Err(no_owner(ParticipationHostError::WrongEstablishment));
        }
        let info_max_age = binding.info_max_age;
        let final_info_expiry = super::lifecycle_read::FinalInfoExpiry::default();
        let loading = binding
            .policy
            .loading
            .resources()
            .map_err(|_| no_owner(ParticipationHostError::InvalidGeometry))?;
        let accepted = binding
            .policy
            .accepted
            .resources()
            .map_err(|_| no_owner(ParticipationHostError::InvalidGeometry))?;
        if binding.storage.loading != loading || binding.storage.accepted != accepted {
            return Err(no_owner(ParticipationHostError::InvalidStoragePolicy));
        }
        let mut actor_config = binding
            .policy
            .participation_actor()
            .map_err(|_| no_owner(ParticipationHostError::InvalidGeometry))?;
        actor_config.mailbox[InputClass::Control.index()] = actor_config.mailbox
            [InputClass::Control.index()]
        .checked_add(PARTICIPATION_IO_CALLBACKS)
        .and_then(|n| n.checked_add(owner_control::OWNER_CONTROL_STORAGE.inputs))
        .and_then(|n| n.checked_add(internal::PARTICIPATION_INTERNAL_STORAGE.inputs))
        .ok_or_else(|| no_owner(ParticipationHostError::InvalidGeometry))?;
        actor_config.max_batches = actor_config
            .max_batches
            .checked_add(PARTICIPATION_IO_CALLBACKS)
            .and_then(|n| n.checked_add(owner_control::OWNER_CONTROL_STORAGE.batches))
            .and_then(|n| n.checked_add(internal::PARTICIPATION_INTERNAL_STORAGE.batches))
            .ok_or_else(|| no_owner(ParticipationHostError::InvalidGeometry))?;
        let task_input_positions = binding
            .policy
            .task_input_positions()
            .map_err(|_| no_owner(ParticipationHostError::InvalidGeometry))?;
        let need = PARTICIPATION_BOOTSTRAP_STORAGE
            .resources()
            .map_err(|_| no_owner(ParticipationHostError::InvalidGeometry))?;
        let guard = runtime
            .take_step_reservation(
                ticket,
                super::request_endpoint::runtime_reservation(reservation),
            )
            .map_err(|error| no_owner(ParticipationHostError::ActorTurn(error)))?;
        let (work, capacity) = guard
            .bind(WorkKind::Business)
            .map_err(|error| no_owner(ParticipationHostError::AdmissionBindInvariant(error)))?;
        let mut resources = ParticipationHostResources {
            observation: None,
            observation_projection: None,
            root_reads: root_read::RootReadState::new(binding.policy.ingress.root_read_holders),
            teardown: Default::default(),
            control_admission_closed: false,
            execution_close_epoch: None,
            failure: None,
            admission: HostMetadataResources { work, capacity },
            scope: None,
            metadata_resources: Vec::with_capacity(LOCAL_ROLES.len()),
            registered: false,
            registration: None,
            routes: BTreeMap::new(),
            owner_control: owner_control::OwnerControl::default(),
            internal: internal::ParticipationInternal::default(),
            io: None,
            host_jobs: None,
            work_registry: None,
            health: binding.health.clone(),
            pending_host_jobs: Default::default(),
            lifecycle: None,
            removal: None,
            removal_job: None,
            notice: None,
            io_attempted: false,
            requests: BTreeMap::new(),
            request_partials: BTreeMap::new(),
        };
        let result = (|| -> Result<(), ParticipationHostError> {
            let paid = resources
                .admission
                .capacity
                .resources()
                .map_err(ParticipationHostError::Runtime)?;
            // Binding consumed this same admission's actual Work header.
            // The remaining object inventory is storage, not a Participation quota.
            if need
                .quota
                .iter()
                .any(|(dimension, count)| paid.quota.get(dimension) < count)
                || paid
                    .owned_slots
                    .checked_add(
                        novarocks_control_runtime_core::owned_storage::OwnedSlotNeed::work_only(),
                    )
                    .ok()
                    != Some(need.owned_slots)
            {
                return Err(ParticipationHostError::BootstrapUnfunded);
            }
            let (scope, root) = ledger
                .open_child_scope_with_root(
                    &resources.admission.work,
                    runtime_generation(generation),
                    LOCAL_ROLES[LIFETIME],
                    ReservationResources::work_only(),
                )
                .map_err(ParticipationHostError::Runtime)?;
            resources.scope = Some(scope.clone());
            let (work, capacity) = root
                .bind(LOCAL_ROLES[LIFETIME])
                .map_err(ParticipationHostError::Runtime)?;
            resources
                .metadata_resources
                .push(HostMetadataResources { work, capacity });
            for kind in LOCAL_ROLES.into_iter().skip(1) {
                let guard = scope
                    .reserve_next(
                        scope
                            .gates()
                            .map_err(ParticipationHostError::Runtime)?
                            .generation,
                        ReservationResources::work_only(),
                        kind,
                        WorkAdmission::Derived(resources.metadata_resources[LIFETIME].work.id()),
                    )
                    .map_err(ParticipationHostError::Runtime)?;
                let (work, capacity) = guard.bind(kind).map_err(ParticipationHostError::Runtime)?;
                resources
                    .metadata_resources
                    .push(HostMetadataResources { work, capacity });
            }
            resources.metadata_resources[TIMER]
                .work
                .start()
                .map_err(ParticipationHostError::Runtime)?;
            let mut actor = ParticipationActor::new(
                binding.core,
                scope.clone(),
                binding.storage,
                resources.metadata_resources[TIMER].work.reference(),
                resources.metadata_resources[LIFETIME].work.reference(),
            );
            actor.final_info_expiry = final_info_expiry.clone();
            let registration = runtime
                .register_supervised_bound(
                    binding.actor,
                    scope,
                    WorkerActor::Participation(Box::new(actor)),
                    actor_config,
                    &resources.metadata_resources[FAILURE].work,
                )
                .map_err(|(error, _pure_actor)| ParticipationHostError::ActorTurn(error))?;
            resources.registration = Some(registration);
            resources.registered = true;
            resources
                .owner_control
                .admit(
                    runtime,
                    resources
                        .registration
                        .as_ref()
                        .expect("original Participation registration"),
                    ticket.actor,
                    participation,
                    &resources.admission.work,
                )
                .map_err(ParticipationHostError::ActorTurn)?;
            resources
                .internal
                .admit(
                    runtime,
                    resources
                        .registration
                        .as_ref()
                        .expect("original Participation registration"),
                    ticket.actor,
                    participation,
                    &resources.metadata_resources[TIMER].work,
                )
                .map_err(ParticipationHostError::ActorTurn)?;
            Ok(())
        })();
        if let Err(error) = result {
            return Err(ParticipationHostRefusal {
                error,
                resources: Some(Box::new(resources)),
            });
        }
        Ok(Self {
            final_info: tokio::sync::watch::Sender::new(None),
            final_info_expiry,
            seal_reported: false,
            identity: participation,
            actor: binding.actor,
            control: ticket.actor,
            control_registration,
            control_runtime: runtime.clone(),
            ledger: ledger.clone(),
            request_scope: resources.admission.work.scope().clone(),
            process_source_parent,
            establishment,
            initial_generation: runtime_generation(generation),
            info_max_age,
            resources,
            tasks: BTreeMap::new(),
            retired_task_reads: BTreeMap::new(),
            task_read_waiters: Default::default(),
            local_work: None,
            task_io: task_io::TaskIoState::new(),
            #[cfg(test)]
            normal_retire_handoff_gate: None,
            root_issuance_sealed: false,
            loading_storage: loading,
            live_task_counter: None,
            task_input_positions,
            dispatch: EffectDispatch::runtime_owned_participation(runtime.clone(), binding.actor),
            request_inputs: BTreeMap::new(),
            task_request_cuts: BTreeMap::new(),
        })
    }
    pub(crate) fn identity(&self) -> ParticipationRef {
        self.identity
    }
    pub(crate) fn actor(&self) -> ActorId {
        self.actor
    }
    pub(super) fn registration(&self) -> &ActorRegistration {
        self.resources
            .registration
            .as_ref()
            .expect("registered original Participation")
    }
    pub(crate) fn request_scope(&self) -> &ScopeHandle {
        &self.request_scope
    }
    pub(crate) fn scope(&self) -> &ScopeHandle {
        self.resources
            .scope
            .as_ref()
            .expect("registered Participation owns its original scope")
    }
    #[cfg(test)]
    pub(in crate::control_runtime) fn resources_for_test(
        &mut self,
    ) -> &mut ParticipationHostResources {
        &mut self.resources
    }
    pub(crate) fn admission(&self) -> ReservationId {
        self.resources.admission.capacity.id()
    }
    pub(super) fn register_ready(&mut self) -> Result<(), ParticipationReadyError> {
        if self.resources.notice.is_some() {
            return Err(ParticipationReadyError::Duplicate);
        }
        self.resources.notice = Some(ParticipationReadyNotice::for_registered(
            &self.control_runtime,
            self.identity,
            self.scope(),
            self.registration(),
        )?);
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn establish_route(&self, request: InputId) -> Option<&Arc<EstablishRouteCustody>> {
        self.resources.routes.get(&request)
    }
    pub(super) fn ready_notice(&self) -> &ParticipationReadyNotice {
        self.resources
            .notice
            .as_ref()
            .expect("published original Participation host notice")
    }
    /// Bind the fixed original Participation bank before asking Root for its source
    /// loan or handing any factory/instance to an executor.
    pub(crate) fn admit_io(&mut self) -> Result<(), ParticipationHostError> {
        if self.resources.io_attempted {
            return Err(ParticipationHostError::Io(
                ParticipationIoError::AlreadyAdmitted,
            ));
        }
        // This elected Participation gets one original fixed bank. Even a partial
        // refusal leaves ready headers with the common reaper; an empty host
        // Option is not authority to issue a second bank over those headers.
        self.resources.io_attempted = true;
        let scope = self.scope().clone();
        let generation = scope
            .gates()
            .map_err(ParticipationHostError::Runtime)?
            .generation;
        // Only unused positions cross the Scope boundary. M/R/H are born in
        // this Participation under its actual lifetime; no Work is reparented.
        let mut payer = self
            .resources
            .admission
            .capacity
            .split_next(
                &PARTICIPATION_IO_STORAGE
                    .resources()
                    .expect("fixed original Participation IO inventory"),
            )
            .map_err(ParticipationHostError::Runtime)?;
        if let Err(error) = payer.transfer(&self.resources.metadata_resources[LIFETIME].work) {
            payer.finish().expect("unexposed original IO parcel");
            return Err(ParticipationHostError::Runtime(error));
        }
        let result = ParticipationIoInventory::admit(
            &self.control_runtime,
            self.actor,
            &scope,
            &mut payer,
            &self.resources.metadata_resources[LIFETIME].work,
            generation,
        );
        // An incomplete pre-capture admission withdrew its actual roles. Only
        // never-bound positions remain in this parcel; it owns no Work header.
        payer.finish().map_err(ParticipationHostError::Runtime)?;
        self.resources.io = Some(result.map_err(ParticipationHostError::Io)?);
        Ok(())
    }
    pub(crate) fn prepare_host_jobs(&mut self) -> Result<(), ParticipationHostError> {
        if self.resources.host_jobs.is_some() {
            return Err(ParticipationHostError::Io(
                ParticipationIoError::AlreadyAdmitted,
            ));
        }
        let notice = self
            .resources
            .notice
            .as_ref()
            .ok_or(ParticipationHostError::HostJob(
                ParticipationHostJobError::WrongPhase,
            ))?
            .clone();
        if self.resources.io.is_none() {
            self.admit_io()?;
        }
        self.admit_lifecycle()?;
        let parts = self
            .resources
            .io
            .take()
            .expect("original admitted Participation IO bank")
            .into_parts();
        let work_registry = work_issuer::ParticipationWorkRegistry::new(
            self.ledger.clone(),
            self.scope().clone(),
            self.identity,
            &self.resources.metadata_resources[LIFETIME].work,
            self.control_runtime.clone(),
            self.registration().clone(),
            notice.clone(),
            self.resources.health.clone(),
        )
        .map_err(|error| ParticipationHostError::HostJob(ParticipationHostJobError::Work(error)))?;
        self.resources.work_registry = Some(work_registry.clone());
        self.resources.host_jobs = Some(ParticipationHostJobs::from_admitted(
            ParticipationHostJobBinding {
                runtime: self.control_runtime.clone(),
                ledger: self.ledger.clone(),
                actor: self.actor,
                control: self.control,
                participation: self.identity,
                generation: self.initial_generation,
                establishment: self.establishment,
                admission: self.resources.admission.capacity.id(),
                admission_work: self.resources.admission.work.reference(),
                notice,
                work_registry,
            },
            parts,
        ));
        Ok(())
    }
    fn admit_lifecycle(&mut self) -> Result<(), ParticipationHostError> {
        if self.resources.lifecycle.is_some() {
            return Err(ParticipationHostError::Io(
                ParticipationIoError::AlreadyAdmitted,
            ));
        }
        let mut owner = ParticipationLifecycle::new(
            self.control_runtime.clone(),
            self.control_registration.clone(),
            self.registration().clone(),
            self.identity,
            self.scope().clone(),
            &self.resources.admission.work,
            self.info_max_age,
        );
        let result = owner.initialize(&self.resources.admission.work);
        // A partial original Participation callback stays with its process payer.
        self.resources.lifecycle = Some(owner);
        result.map_err(ParticipationHostError::HostJob)
    }

    pub(crate) fn host_jobs(&self) -> Option<&ParticipationHostJobs> {
        self.resources.host_jobs.as_ref()
    }
    /// Transfer the actual Core release intent to R's original prepaid owner.
    /// Waiting for M's instance publication stays with that owner, never with
    /// this source effect/input or a physical cleanup worker.
    pub(crate) fn handoff_host_release(
        &mut self,
        ticket: EffectTicket<WorkerAction>,
    ) -> Result<(), (ParticipationHostJobError, EffectTicket<WorkerAction>)> {
        let Some(jobs) = &self.resources.host_jobs else {
            return Err((ParticipationHostJobError::WrongPhase, ticket));
        };
        if let Err(error) = jobs.request_release(&ticket) {
            return Err((error, ticket));
        }
        self.complete_host_effect(ticket).map_err(|refusal| {
            (
                ParticipationHostJobError::ActorTurn(refusal.error),
                refusal.ticket,
            )
        })?;
        Ok(())
    }
    pub(crate) fn retire_lifecycle(&mut self) -> Result<bool, ParticipationHostJobError> {
        self.resources
            .lifecycle
            .as_mut()
            .ok_or(ParticipationHostJobError::WrongPhase)?
            .retire_callback()
    }
    pub(crate) fn handoff_establishment_decision(
        &mut self,
        ticket: EffectTicket<WorkerAction>,
    ) -> Result<(), (ParticipationHostJobError, EffectTicket<WorkerAction>)> {
        let Some(jobs) = &self.resources.host_jobs else {
            return Err((ParticipationHostJobError::WrongPhase, ticket));
        };
        if let Err(e) = jobs.forward_establishment(&ticket) {
            return Err((e, ticket));
        }
        let reference = EffectRef {
            input: ticket.input,
            action: ticket.descriptor.id,
        };
        self.complete_host_effect(ticket)
            .map_err(|r| (ParticipationHostJobError::ActorTurn(r.error), r.ticket))?;
        if self.dispatch.completion_observed(reference).is_err() {
            std::process::abort();
        }
        Ok(())
    }
    pub(crate) fn register_establish_route(
        &mut self,
        route: Arc<EstablishRouteCustody>,
    ) -> Result<(), EstablishRouteError> {
        if !route.target_matches(
            &self.control_runtime,
            self.registration(),
            self.identity,
            self.control,
        ) {
            return Err(EstablishRouteError::WrongOwner);
        }
        // A captured address is not a lifecycle pin. A failed or sealed actor
        // cannot accept a new leg. Root keeps this original R for its existing
        // failure/closure decision; unavailable does not manufacture Gone.
        match self.control_runtime.snapshot(self.actor) {
            Ok(snapshot)
                if snapshot.failed
                    || snapshot.sealed
                    || self.resources.control_admission_closed =>
            {
                return Err(EstablishRouteError::TargetRemoved);
            }
            Ok(_) => {}
            Err(ActorTurnError::UnknownActor | ActorTurnError::EffectTicketOriginMismatch) => {
                return Err(EstablishRouteError::TargetRemoved);
            }
            Err(error) => return Err(EstablishRouteError::ActorTurn(error)),
        }
        if self.resources.routes.contains_key(&route.request().token) {
            return Err(EstablishRouteError::WrongPhase);
        }
        let request = route.request();
        // The jobs retain their original execution identity after actual
        // Scope removal. Validate against that same lifecycle identity; the
        // new replay leg is already funded by its original process/R payer.
        let original_scope = self
            .resources
            .scope
            .as_ref()
            .or_else(|| {
                self.resources
                    .lifecycle
                    .as_ref()
                    .map(ParticipationLifecycle::original_execution_scope)
            })
            .ok_or(EstablishRouteError::WrongPhase)?;
        // Store this alias before the Participation's first Work/report/input.
        self.resources.routes.insert(request.token, route.clone());
        route.bind_host_jobs(
            self.resources.host_jobs.clone(),
            original_scope,
            self.ready_notice().clone(),
        )?;
        let initialized = route.initialize_participation();
        // Cancellation can precede insertion; retain an actual cleanup wake.
        self.notify_host_progress();
        initialized
    }
    pub(crate) fn handoff_establish_probe(
        &mut self,
        ticket: EffectTicket<WorkerAction>,
    ) -> Result<(), (EstablishRouteError, EffectTicket<WorkerAction>)> {
        let WorkerAction::Participation(
            novarocks_worker_decisions::participation::ParticipationEffect::HeaderProbed {
                request,
                ..
            },
        ) = &ticket.effect
        else {
            return Err((EstablishRouteError::WrongEffect, ticket));
        };
        let Some(route) = self.resources.routes.get(&input_id(request.token)).cloned() else {
            return Err((EstablishRouteError::WrongOwner, ticket));
        };
        if let Err(error) = route.accept_probe(&ticket) {
            return Err((error, ticket));
        }
        let effect = EffectRef {
            input: ticket.input,
            action: ticket.descriptor.id,
        };
        self.complete_host_effect(ticket).map_err(|refusal| {
            (
                EstablishRouteError::ActorTurn(refusal.error),
                refusal.ticket,
            )
        })?;
        // A completed ticket in this actor's original metadata lane cannot
        // lose its routing index. The original return leg remains retained.
        if self.dispatch.completion_observed(effect).is_err() {
            std::process::abort();
        }
        route.notify_progress();
        Ok(())
    }
    pub(crate) fn advance_establish_route(
        &mut self,
        request: InputId,
    ) -> Result<bool, EstablishRouteError> {
        let route = self
            .resources
            .routes
            .get(&request)
            .ok_or(EstablishRouteError::WrongOwner)?;
        route.advance_replay()?;
        if !route.try_retire_participation()? {
            return Ok(false);
        }
        self.resources.routes.remove(&request);
        Ok(true)
    }

    /// The original Root decision authorizes the admission's own retirement.
    /// Actual callback/batch tails still exit before its header and storage.
    pub(crate) fn authorize_parent_retirement(
        &mut self,
        ticket: &EffectTicket<WorkerAction>,
    ) -> Result<(), ParticipationHostError> {
        self.control_runtime
            .validate_effect_ticket(ticket)
            .map_err(ParticipationHostError::ActorTurn)?;
        if ticket.actor != self.control
            || !matches!(&ticket.effect, WorkerAction::Control {
                effect: ControlEffect::RetireReservation(id), ..
            } if id.get() == self.admission().get())
        {
            return Err(ParticipationHostError::WrongEffect);
        }
        self.resources.owner_control.authorize_parent_retirement();
        self.resources.teardown.parent_retire_authorized = true;
        // The Core-consumption receipt may already have woken and parked the
        // Participation before this separate Root effect is handed over.
        self.notify_host_progress();
        Ok(())
    }
    pub(crate) fn bind_live_task_counter(&mut self, counter: Arc<std::sync::atomic::AtomicU64>) {
        assert!(self.live_task_counter.replace(counter).is_none());
        assert!(self.task_io.member_inputs.is_empty());
    }

    pub(crate) fn adopt_task(
        &mut self,
        runtime: &ActorRuntime<WorkerActor>,
        ticket: &EffectTicket<WorkerAction>,
        binding: &TaskHostBinding,
    ) -> Result<(), ParticipationHostError> {
        if !self.control_runtime.same_runtime(runtime) {
            return Err(ParticipationHostError::WrongRuntime);
        }
        let task = match &ticket.effect {
            WorkerAction::Participation(
                novarocks_worker_decisions::participation::ParticipationEffect::LoadInput {
                    task,
                    ..
                },
            ) if ticket.actor == self.actor && binding.participation == self.identity => *task,
            _ => return Err(ParticipationHostError::WrongEffect),
        };
        if self.tasks.contains_key(&task) || self.retired_task_reads.contains_key(&task) {
            return Err(ParticipationHostError::TaskAlreadyOwned);
        }
        let source = binding.task_source;
        let grant =
            runtime.grant_member_inputs(self.registration(), source, self.task_input_positions);
        let mut host = match TaskHostRecord::adopt_loading(
            runtime,
            ticket,
            binding,
            &self.resources.metadata_resources[LIFETIME].work,
            self.loading_storage.clone(),
        ) {
            Ok(host) => host,
            Err(refusal) => {
                if let Some(unpublished) = refusal.unpublished {
                    self.retain_task_inputs(task, grant.ok());
                    assert!(
                        self.tasks
                            .insert(task, TaskHostOwner::Unpublished(unpublished))
                            .is_none()
                    );
                    // This row owns actual unused admissions even though no
                    // Task port exists to provide the usual first notice.
                    self.task_io.queue_owned_task(task);
                    self.notify_host_progress();
                } else if let Ok(grant) = grant {
                    grant.return_after_exit().unwrap_or_else(|(error, _)| {
                        panic!("unused Task member grant could not return: {error}")
                    });
                }
                return Err(ParticipationHostError::Task(refusal.error));
            }
        };
        // Retain the original elected Task even if its paid notification
        // position cannot transfer. No host port/job is published on refusal;
        // the actual failure owner still has this complete bound inventory.
        assert!(self.task_io.sources.insert(source, task).is_none());
        let result = match grant {
            Ok(grant) => {
                self.retain_task_inputs(task, Some(grant));
                host.admit_open_summary(runtime)
            }
            Err(error) => {
                self.retain_task_inputs(task, None);
                Err(TaskHostError::ActorTurn(error))
            }
        };
        let owner = if result.is_ok() {
            TaskHostOwner::Ready(Box::new(host))
        } else {
            TaskHostOwner::Initializing(Box::new(host))
        };
        assert!(self.tasks.insert(task, owner).is_none());
        result.map_err(ParticipationHostError::Task)
    }
    /// Only the running original failure stage may reach this still-owned
    /// constructor partial. Normal request/loader admission stays Ready-only.
    pub(super) fn failed_task_for_cleanup(
        &mut self,
        stage: &failure::ScopePublicationsDrained<'_>,
        task: TaskIdentity,
    ) -> Result<&mut TaskHostRecord, ParticipationHostError> {
        stage
            .validate(&self.control_runtime, self.actor)
            .map_err(ParticipationHostError::ActorTurn)?;
        let owner = match self.tasks.get_mut(&task) {
            Some(TaskHostOwner::Ready(owner)) => owner.as_mut(),
            Some(TaskHostOwner::Initializing(owner)) => {
                if !owner.loader_factory_not_entered() {
                    return Err(ParticipationHostError::TaskStillOwned);
                }
                owner.as_mut()
            }
            Some(TaskHostOwner::Unpublished(_)) => {
                return Err(ParticipationHostError::TaskStillOwned);
            }
            None => return Err(ParticipationHostError::TaskNotOwned),
        };
        stage
            .validate_scope(
                &self.control_runtime,
                self.actor,
                owner.resources_for_retirement().lifetime.scope(),
            )
            .map_err(ParticipationHostError::ActorTurn)?;
        Ok(owner)
    }
    /// Inspect live Task publications only after releasing this host lock.
    /// Revalidation never selects a different Task in the same attempt.
    pub(super) fn process_memory_ports(
        &self,
        expected: Option<super::node_api::ProcessMemoryTarget>,
    ) -> Vec<(
        super::node_api::ProcessMemoryTarget,
        std::sync::Weak<crate::task_port::TaskRuntimePort>,
    )> {
        if self.resources.failure.is_some()
            || self.resources.control_admission_closed
            || self.resources.execution_close_epoch.is_some()
            || self
                .local_work
                .as_ref()
                .is_some_and(crate::WorkerLocalWork::cleanup_started)
        {
            return Vec::new();
        }
        let capture = |owner: &TaskHostOwner| {
            let TaskHostOwner::Ready(host) = owner else {
                return None;
            };
            let (payload, port) = host.process_memory_port(self.identity)?;
            let target = super::node_api::ProcessMemoryTarget {
                participation: self.identity,
                task: host.task_id(),
                payload,
            };
            Some((target, port))
        };
        if let Some(target) = expected {
            return self
                .tasks
                .get(&target.task)
                .and_then(capture)
                .filter(|(current, _)| *current == target)
                .into_iter()
                .collect();
        }
        self.tasks.values().filter_map(capture).collect()
    }

    pub(crate) fn task(&mut self, task: TaskIdentity) -> Option<&mut TaskHostRecord> {
        match self.tasks.get_mut(&task)? {
            TaskHostOwner::Ready(host) => Some(host),
            TaskHostOwner::Initializing(_) | TaskHostOwner::Unpublished(_) => None,
        }
    }
    /// A Task remains in this Participation's failure-publication inventory until
    /// its real producers, captures and consumers have all closed. Moving an
    /// active Task to an unindexed cleanup owner would lose Scope-wide duties.
    pub(crate) fn take_task(
        &mut self,
        task: TaskIdentity,
    ) -> Result<TaskHostOwner, ParticipationHostError> {
        self.take_task_with_failure_stage(task, false)
    }

    pub(super) fn take_failed_task(
        &mut self,
        task: TaskIdentity,
        stage: &failure::ScopePublicationsDrained<'_>,
    ) -> Result<TaskHostOwner, ParticipationHostError> {
        stage
            .validate(&self.control_runtime, self.actor)
            .map_err(ParticipationHostError::ActorTurn)?;
        self.take_task_with_failure_stage(task, true)
    }

    fn take_task_with_failure_stage(
        &mut self,
        task: TaskIdentity,
        failed_stage: bool,
    ) -> Result<TaskHostOwner, ParticipationHostError> {
        if self
            .scope()
            .gates()
            .map_err(ParticipationHostError::Runtime)?
            .failed
            && !failed_stage
            && !self.failure_publications_drained()
        {
            return Err(ParticipationHostError::TaskStillOwned);
        }
        self.ensure_task_unrouted(task)?;
        let sealed_read = match self.tasks.get(&task) {
            Some(TaskHostOwner::Ready(host) | TaskHostOwner::Initializing(host)) => host
                .resources_for_retirement()
                .seal_read_observation()
                .map_err(|_| ParticipationHostError::TaskStillOwned)?,
            _ => return Err(ParticipationHostError::TaskStillOwned),
        };
        if sealed_read.status.identity() != task {
            return Err(ParticipationHostError::WrongParticipation);
        }
        // The installed Root was already moved into this Participation's original
        // slot. Only this real closed Task prefix permits direct RootEndAcknowledged.
        self.resources.root_reads.mark_task_retired(task);
        assert!(
            self.retired_task_reads
                .insert(task, sealed_read.clone())
                .is_none(),
            "one actual sealed read handoff per original Task"
        );
        // Only this actual seal transfer wakes the original waiting reads.
        // A terminal status and a closed hot request gate grant no such proof.
        self.task_read_waiters.sealed(task, sealed_read);
        self.notify_host_progress();
        Ok(self.remove_task_owner(task))
    }
    pub(crate) fn has_retired_task_read(&self, task: TaskIdentity) -> bool {
        self.retired_task_reads
            .get(&task)
            .is_some_and(|original| original.status.identity() == task)
    }
    fn remove_task_owner(&mut self, task: TaskIdentity) -> TaskHostOwner {
        let owner = self.tasks.remove(&task).expect("same original Task");
        if let TaskHostOwner::Ready(host) | TaskHostOwner::Initializing(host) = &owner {
            assert_eq!(
                self.task_io.sources.remove(&host.source_address()),
                Some(task)
            );
        }
        owner
    }
    fn ensure_task_unrouted(&mut self, task: TaskIdentity) -> Result<(), ParticipationHostError> {
        if self
            .resources
            .failure
            .as_ref()
            .is_some_and(|failure| !failure.is_drained())
        {
            return Err(ParticipationHostError::TaskStillOwned);
        }
        if self
            .task_request_cuts
            .range((task, novarocks_worker_decisions::proposal_summary::CutId(0))..)
            .take_while(|((identity, _), _)| *identity == task)
            .any(|(_, work)| {
                self.resources
                    .requests
                    .get(work)
                    .expect("same original request cut index")
                    .task_route_attached()
            })
        {
            return Err(ParticipationHostError::TaskStillOwned);
        }
        match self.tasks.get_mut(&task) {
            Some(TaskHostOwner::Ready(host) | TaskHostOwner::Initializing(host)) => {
                if host.request_admission_open() || !host.causal().is_empty() {
                    return Err(ParticipationHostError::TaskStillOwned);
                }
            }
            Some(TaskHostOwner::Unpublished(_)) => {}
            None => return Err(ParticipationHostError::TaskNotOwned),
        }
        Ok(())
    }
    /// Component fixture teardown moves the actual still-paid originals only
    /// after it has stopped driving this Participation. This grants no production
    /// removal, failed-owner stage, physical exit or resource refund.
    #[cfg(test)]
    pub(super) fn take_task_for_teardown(
        &mut self,
        task: TaskIdentity,
    ) -> Result<TaskHostOwner, ParticipationHostError> {
        self.ensure_task_unrouted(task)?;
        Ok(self.remove_task_owner(task))
    }
    pub(crate) fn into_resources(
        self,
    ) -> (
        ParticipationHostResources,
        BTreeMap<TaskIdentity, TaskHostOwner>,
    ) {
        (self.resources, self.tasks)
    }
}

pub(crate) mod requests;
pub(crate) use requests::{
    ParticipationRequestError, ParticipationRequestHandle, TaskRequestHandle,
};

#[cfg(test)]
mod tests;

use crate::control_runtime::request_endpoint::{input_id, runtime_generation};
