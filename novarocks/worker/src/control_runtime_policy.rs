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

//! Storage is prepaid by admitted roles, never by the number of notifications.
//! Runtime composition supplies its real ingress and batch limits. Worker does
//! not import transport defaults or assume a single-node deployment.

use novarocks_control_runtime::actor::ActorConfig;

/// Physical listener positions and the exact codec batch bound. Waiting calls
/// are included so their ownership can move without acquiring another slot.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IngressPositionLimits {
    pub ordinary_running: usize,
    pub ordinary_waiting: usize,
    pub control_running: usize,
    pub control_waiting: usize,
    pub max_batch_items: usize,
    pub root_read_holders: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PolicyError {
    ZeroRunningPositions,
    ZeroBatchItems,
    ZeroRootReadHolders,
    Overflow,
    InvalidStorageGeometry,
    InvalidActorBudget,
}
impl std::fmt::Display for PolicyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::ZeroRunningPositions => "control runtime running positions must be positive",
            Self::ZeroBatchItems => "control runtime batch items must be positive",
            Self::ZeroRootReadHolders => "control runtime root read holders must be positive",
            Self::Overflow => "control runtime storage geometry overflowed",
            Self::InvalidStorageGeometry => {
                "loading storage exceeds the complete Task storage inventory"
            }
            Self::InvalidActorBudget => {
                "control runtime actor budget cannot cover every input class"
            }
        })
    }
}
impl std::error::Error for PolicyError {}

impl IngressPositionLimits {
    fn validate(self) -> Result<(), PolicyError> {
        if self.ordinary_running == 0 || self.control_running == 0 {
            return Err(PolicyError::ZeroRunningPositions);
        }
        if self.max_batch_items == 0 {
            return Err(PolicyError::ZeroBatchItems);
        }
        if self.root_read_holders == 0 {
            return Err(PolicyError::ZeroRootReadHolders);
        }
        Ok(())
    }
}

/// Every field is a separate storage/custody dimension. In particular a work
/// exit does not release its completion or a still-consumed input batch.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct StorageNeed {
    pub inputs: usize,
    pub batches: usize,
    pub effects: usize,
    pub cuts: usize,
    pub replies: usize,
    pub completions: usize,
    pub captures: usize,
    pub work: usize,
}

/// The extra actual Root data body. Its request author and Source pair are
/// already paid by the original R; retained data adds no input or Source.
pub(crate) const ROOT_READ_DATA_STORAGE: StorageNeed = StorageNeed {
    inputs: 0,
    batches: 0,
    effects: 0,
    cuts: 0,
    replies: 0,
    completions: 1,
    captures: 1,
    work: 1,
};

impl StorageNeed {
    pub fn checked_sub(self, other: Self) -> Result<Self, PolicyError> {
        Ok(Self {
            inputs: self
                .inputs
                .checked_sub(other.inputs)
                .ok_or(PolicyError::InvalidStorageGeometry)?,
            batches: self
                .batches
                .checked_sub(other.batches)
                .ok_or(PolicyError::InvalidStorageGeometry)?,
            effects: self
                .effects
                .checked_sub(other.effects)
                .ok_or(PolicyError::InvalidStorageGeometry)?,
            cuts: self
                .cuts
                .checked_sub(other.cuts)
                .ok_or(PolicyError::InvalidStorageGeometry)?,
            replies: self
                .replies
                .checked_sub(other.replies)
                .ok_or(PolicyError::InvalidStorageGeometry)?,
            completions: self
                .completions
                .checked_sub(other.completions)
                .ok_or(PolicyError::InvalidStorageGeometry)?,
            captures: self
                .captures
                .checked_sub(other.captures)
                .ok_or(PolicyError::InvalidStorageGeometry)?,
            work: self
                .work
                .checked_sub(other.work)
                .ok_or(PolicyError::InvalidStorageGeometry)?,
        })
    }
    pub fn checked_add(self, other: Self) -> Result<Self, PolicyError> {
        Ok(Self {
            inputs: self
                .inputs
                .checked_add(other.inputs)
                .ok_or(PolicyError::Overflow)?,
            batches: self
                .batches
                .checked_add(other.batches)
                .ok_or(PolicyError::Overflow)?,
            effects: self
                .effects
                .checked_add(other.effects)
                .ok_or(PolicyError::Overflow)?,
            cuts: self
                .cuts
                .checked_add(other.cuts)
                .ok_or(PolicyError::Overflow)?,
            replies: self
                .replies
                .checked_add(other.replies)
                .ok_or(PolicyError::Overflow)?,
            completions: self
                .completions
                .checked_add(other.completions)
                .ok_or(PolicyError::Overflow)?,
            captures: self
                .captures
                .checked_add(other.captures)
                .ok_or(PolicyError::Overflow)?,
            work: self
                .work
                .checked_add(other.work)
                .ok_or(PolicyError::Overflow)?,
        })
    }

    pub fn checked_mul(self, count: usize) -> Result<Self, PolicyError> {
        Ok(Self {
            inputs: self
                .inputs
                .checked_mul(count)
                .ok_or(PolicyError::Overflow)?,
            batches: self
                .batches
                .checked_mul(count)
                .ok_or(PolicyError::Overflow)?,
            effects: self
                .effects
                .checked_mul(count)
                .ok_or(PolicyError::Overflow)?,
            cuts: self.cuts.checked_mul(count).ok_or(PolicyError::Overflow)?,
            replies: self
                .replies
                .checked_mul(count)
                .ok_or(PolicyError::Overflow)?,
            completions: self
                .completions
                .checked_mul(count)
                .ok_or(PolicyError::Overflow)?,
            captures: self
                .captures
                .checked_mul(count)
                .ok_or(PolicyError::Overflow)?,
            work: self.work.checked_mul(count).ok_or(PolicyError::Overflow)?,
        })
    }

    /// A causal role has distinct prefix/event inputs, each with an atomic
    /// bounded batch. Its cut retains two rich proposal candidates; the role
    /// itself can retain one callback/input capture and one reliable exit.
    /// Each candidate additionally owns its original cleanup Work and report;
    /// a cleanup effect alone cannot account for its opaque source destructor.
    pub fn causal_cut_storage(reply: bool) -> Self {
        Self {
            inputs: novarocks_control_runtime::causal_input::CAUSAL_INPUT_POSITIONS,
            batches: novarocks_control_runtime::causal_input::CAUSAL_INPUT_POSITIONS,
            effects: crate::control_runtime::actors::ParticipationActor::MAX_STEP_ACTIONS
                * novarocks_control_runtime::causal_input::CAUSAL_INPUT_POSITIONS,
            cuts: 1,
            replies: usize::from(reply),
            completions: 3,
            // Reply R owns the in-flight, pending and external replacement
            // notification captures in addition to its original Source2.
            captures: 3
                + (3 + crate::control_runtime::request_observation::REQUEST_OBSERVATION_CAPTURES)
                    * usize::from(reply),
            work: 3,
        }
    }
}

/// Fixed Task inputs are actual one-shot lifecycle roles, not RPC op counts.
/// A role with several observations uses its existing report position and a
/// coalesced pending flag; it cannot enqueue an unbounded stream of copies.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
#[repr(usize)]
pub enum TaskLifecycleInputKind {
    InputLoaded,
    LoaderExited,
    PreparationBodyExited,
    PreparationExited,
    Installed,
    Running,
    TerminalObservation,
    ActualStopped,
    OutputReleased,
    ResourcesConverged,
    RootIdle,
    Metrics,
    OperatorStatistics,
    DynamicFilters,
    Finisher,
    Settlement,
    WallTime,
    TerminalPublisher,
    TerminalAction,
    QuiesceClose,
    ParticipationClose,
}
impl TaskLifecycleInputKind {
    pub(crate) const COUNT: usize = Self::ParticipationClose as usize + 1;
    pub(crate) const PARTICIPATION_CLOSE: [Self; 2] =
        [Self::QuiesceClose, Self::ParticipationClose];
    pub(crate) const LOADING: [Self; 4] = [
        Self::InputLoaded,
        Self::LoaderExited,
        Self::QuiesceClose,
        Self::ParticipationClose,
    ];
    pub(crate) fn is_participation_close(self) -> bool {
        Self::PARTICIPATION_CLOSE.contains(&self)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ControlRuntimePolicy {
    pub ingress: IngressPositionLimits,
    pub task_base: StorageNeed,
    /// Creating owns these original positions before any input getter runs.
    /// Accepted reserves only the remainder, never the same storage twice.
    pub loading: StorageNeed,
    pub accepted: StorageNeed,
    pub root_read_pool_per_root: StorageNeed,
}

impl ControlRuntimePolicy {
    pub fn try_new(ingress: IngressPositionLimits) -> Result<Self, PolicyError> {
        Self::try_new_with_request_sources(ingress, 0, 0)
    }
    pub fn try_new_with_request_sources(
        ingress: IngressPositionLimits,
        _root_request_positions: usize,
        _observation_request_positions: usize,
    ) -> Result<Self, PolicyError> {
        ingress.validate()?;
        // Provider callback phases own no independent causal roles. Only the
        // actual Task lifecycle authors contribute fixed cuts; the Accepted
        // preparation body has its own Work/report/capture footprint below.
        let fixed_roles = TaskLifecycleInputKind::COUNT;
        let host_calls = crate::control_runtime::task_host_call::HOST_CALL_STORAGE
            .checked_mul(crate::control_runtime::task_host_call::HOST_CALL_KINDS.len())?;
        let mut task_base = StorageNeed::causal_cut_storage(false)
            .checked_mul(fixed_roles)?
            .checked_add(crate::control_runtime::preparation::PREPARATION_STORAGE)?
            .checked_add(crate::control_runtime::open_summary::OPEN_SUMMARY_STORAGE)?
            .checked_add(host_calls)?;
        // Protocol lifecycle roles are bounded input authors. The original
        // Task lifetime is a separate parent, not another notification author.
        task_base.work = task_base.work.checked_add(1).ok_or(PolicyError::Overflow)?;
        // A returned host refusal can retain its consumed creation input. Its
        // original child remains counted until actual transfer or disposal.
        task_base.work = task_base
            .work
            .checked_add(crate::control_runtime::preparation_refusal::HOST_REFUSAL_WORK_POSITIONS)
            .ok_or(PolicyError::Overflow)?;
        task_base.completions = task_base
            .completions
            .checked_add(crate::control_runtime::preparation_refusal::HOST_REFUSAL_REPORT_POSITIONS)
            .ok_or(PolicyError::Overflow)?;
        task_base.captures = task_base
            .captures
            .checked_add(
                crate::control_runtime::preparation_refusal::HOST_REFUSAL_CAPTURE_POSITIONS,
            )
            .ok_or(PolicyError::Overflow)?;
        // The original observer Capture1 now belongs to its own preadmitted
        // sibling Cleanup Work/report, through physical callback and Drop.
        task_base =
            task_base.checked_add(crate::control_runtime::task_disposal::TASK_DISPOSAL_STORAGE)?;
        let mut loading = StorageNeed::causal_cut_storage(false)
            .checked_mul(TaskLifecycleInputKind::LOADING.len())?
            .checked_add(crate::control_runtime::open_summary::OPEN_SUMMARY_STORAGE)?;
        // Loading's two real producer/input holders and both finite close authors have original
        // Work/report geometry. Keep the candidate positions of their actual
        // cuts, and fund the Task's open/consuming candidates before exposing
        // even its first port. Accepted acquires only the remaining inventory.
        let loading_sources = TaskLifecycleInputKind::LOADING
            .len()
            .checked_mul(2)
            .and_then(|cuts| cuts.checked_add(4))
            .ok_or(PolicyError::Overflow)?;
        loading.work = crate::control_runtime::loading::LOADING_WORK_POSITIONS
            .checked_add(TaskLifecycleInputKind::PARTICIPATION_CLOSE.len()) // Both close authors predate Accepted.
            .and_then(|work| work.checked_add(loading_sources))
            .ok_or(PolicyError::Overflow)?;
        loading.completions = crate::control_runtime::loading::LOADING_REPORT_POSITIONS
            .checked_add(TaskLifecycleInputKind::PARTICIPATION_CLOSE.len()) // Each has its original exit report.
            .and_then(|reports| reports.checked_add(loading_sources))
            .ok_or(PolicyError::Overflow)?;
        loading.captures = loading
            .captures
            .checked_add(4)
            .ok_or(PolicyError::Overflow)?;
        // The open and consuming summary each have two candidate positions.
        // This is per Task. Cut candidates are already included in role(false)
        // and therefore follow the actual fixed/shared/root role inventories;
        // max_task_cuts is only an addressing bound, never another Task charge.
        task_base.captures = task_base
            .captures
            .checked_add(4)
            .ok_or(PolicyError::Overflow)?;
        task_base.work = task_base.work.checked_add(4).ok_or(PolicyError::Overflow)?;
        task_base.completions = task_base
            .completions
            .checked_add(4)
            .ok_or(PolicyError::Overflow)?;
        // Stop and execution-borrow retirement are host calls, not causal
        // input authors. Both must exist before exposing the first Task port.
        loading = loading.checked_add(host_calls)?;
        // Rejected preparation can reach terminal retention before Accepted;
        // its same physical disposal observer must be funded from first exposure.
        loading =
            loading.checked_add(crate::control_runtime::task_disposal::TASK_DISPOSAL_STORAGE)?;
        let accepted = task_base.checked_sub(loading)?;
        Ok(Self {
            ingress,
            task_base,
            loading,
            accepted,
            root_read_pool_per_root: ROOT_READ_DATA_STORAGE
                .checked_mul(ingress.root_read_holders)?,
        })
    }

    pub(crate) fn task_input_positions(self) -> Result<[usize; 4], PolicyError> {
        let ordinary = crate::control_runtime::operator_statistics::STATISTICS_INPUT_POSITIONS
            .checked_add(crate::control_runtime::dynamic_filters::RF_INPUT_POSITIONS)
            .ok_or(PolicyError::Overflow)?;
        let lifecycle = self
            .task_base
            .inputs
            .checked_sub(ordinary)
            .ok_or(PolicyError::InvalidStorageGeometry)?
            .checked_add(self.root_read_pool_per_root.inputs)
            .ok_or(PolicyError::Overflow)?;
        Ok([lifecycle, 0, ordinary, 0])
    }

    pub fn participation_actor(self) -> Result<ActorConfig, PolicyError> {
        // The base actor has one mailbox head per class. Task roles and
        // requests bring their own inputs and associated batch storage.
        ActorConfig {
            mailbox: [1; 4],
            max_batches: 4,
            max_effects_per_step:
                crate::control_runtime::actors::ParticipationActor::MAX_STEP_ACTIONS,
            max_dependencies_per_effect:
                crate::control_runtime::actors::ParticipationActor::MAX_STEP_ACTIONS,
            turn_budget: crate::control_runtime::actors::ParticipationActor::TURN_BUDGET,
            max_step_work: crate::control_runtime::actors::ParticipationActor::MAX_STEP_WORK,
        }
        .validate()
        .map_err(|_| PolicyError::InvalidActorBudget)
    }
}

#[cfg(test)]
pub(crate) fn tests_loading_storage()
-> novarocks_control_runtime_core::capacity::ReservationResources {
    ControlRuntimePolicy::try_new(IngressPositionLimits {
        ordinary_running: 1,
        ordinary_waiting: 0,
        control_running: 1,
        control_waiting: 0,
        max_batch_items: 1,
        root_read_holders: 1,
    })
    .unwrap()
    .loading
    .resources()
    .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    fn ingress() -> IngressPositionLimits {
        IngressPositionLimits {
            ordinary_running: 3,
            ordinary_waiting: 2,
            control_running: 2,
            control_waiting: 1,
            max_batch_items: 7,
            root_read_holders: 2,
        }
    }

    #[test]
    fn request_storage_follows_the_actual_feedback_and_return() {
        let request = StorageNeed::causal_cut_storage(true)
            .checked_add(StorageNeed::causal_cut_storage(false))
            .unwrap();
        assert_eq!(request.replies, 1);
        assert_eq!(request.cuts, 2);
        assert_eq!(request.inputs, 4);
        assert_eq!(request.resources().unwrap().quota, Default::default());
    }

    #[test]
    fn live_statistics_inputs_do_not_borrow_busy_request_positions() {
        use novarocks_control_runtime::{
            actor::{Actor, ActorStep},
            actor_turn::{ActorRuntime, ActorTurnError},
            transaction::RuntimeLedger,
        };
        use novarocks_control_runtime_core::{
            capacity::ResourceVector,
            identity::{ActorId, Generation, ScopeId, Tick},
            mailbox::{InputClass, InputEnvelope},
        };
        struct Idle;
        impl Actor for Idle {
            type Input = ();
            type Effect = ();
            fn timer_input(_: Tick) {}
            fn handle(&mut self, _: Tick, _: InputEnvelope, _: (), _: &mut ActorStep<'_, ()>) {}
            fn next_deadline(&self) -> Option<Tick> {
                None
            }
            fn owner_failed(
                _: ScopeId,
                _: Generation,
                _: InputEnvelope,
                _: &mut ActorStep<'_, ()>,
            ) {
            }
        }
        let policy = ControlRuntimePolicy::try_new(IngressPositionLimits {
            ordinary_running: 1,
            ordinary_waiting: 0,
            control_running: 1,
            control_waiting: 0,
            max_batch_items: 1,
            root_read_holders: 1,
        })
        .unwrap();
        let live_tasks = 3;
        let config = policy.participation_actor().unwrap();
        let ledger = RuntimeLedger::new(ResourceVector::new([]).unwrap());
        let scope = ledger
            .open_scope_next(None, Generation::new(1).unwrap())
            .unwrap();
        let runtime = ActorRuntime::new();
        let actor = ActorId::new(1).unwrap();
        let registration = runtime
            .register_bound(actor, scope.clone(), Idle, config)
            .unwrap_or_else(|(error, _)| panic!("actual mailbox registration: {error:?}"));
        let request_permits = (0..config.mailbox[InputClass::Ordinary.index()])
            .map(|_| {
                runtime
                    .reserve_input(actor, actor, InputClass::Ordinary)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let positions = policy.task_input_positions().unwrap();
        assert_eq!(positions[InputClass::Ordinary.index()], 2);
        let mut members = Vec::new();
        for i in 0..live_tasks {
            let source = ActorId::new(u64::try_from(i).unwrap() + 2).unwrap();
            let grant = runtime
                .grant_member_inputs(&registration, source, positions)
                .unwrap();
            let statistics = runtime
                .reserve_input(actor, source, InputClass::Ordinary)
                .unwrap();
            let filters = runtime
                .reserve_input(actor, source, InputClass::Ordinary)
                .unwrap();
            assert!(matches!(
                runtime.reserve_input(actor, source, InputClass::Ordinary),
                Err(ActorTurnError::InputCapacity)
            ));
            let (error, grant) = grant
                .return_after_exit()
                .expect_err("live permits keep their original grant");
            assert_eq!(error, ActorTurnError::ActorNotRetired);
            members.push((grant, source, statistics, filters));
        }
        for (grant, source, statistics, filters) in members {
            statistics.revoke_unused().unwrap();
            filters.revoke_unused().unwrap();
            grant
                .return_after_exit()
                .unwrap_or_else(|(error, _)| panic!("exited grant: {error:?}"));
            assert!(matches!(
                runtime.reserve_input(actor, source, InputClass::Ordinary),
                Err(ActorTurnError::InputCapacity)
            ));
        }
        for permit in request_permits {
            permit.revoke_unused().unwrap();
        }
        runtime.close_actor_admission(actor).unwrap();
        runtime.close_timer_source(actor).unwrap();
        while let Some(claim) = runtime.claim_host_actor() {
            claim.release(false).unwrap();
        }
        runtime.seal_actor(actor).unwrap();
        scope.close_external().unwrap();
        runtime
            .remove_actor(actor)
            .unwrap_or_else(|error| panic!("retired mailbox: {error:?}"));
        ledger.remove_scope(scope.id()).unwrap();
    }

    #[test]
    fn loading_and_accepted_cover_each_task_once() {
        let policy = ControlRuntimePolicy::try_new(ingress()).unwrap();
        assert_eq!(
            policy.loading.checked_add(policy.accepted).unwrap(),
            policy.task_base
        );
        assert!(policy.loading.work > 0 && policy.loading.completions > 0);
        assert_eq!(policy.root_read_pool_per_root.inputs, 0);
        assert_eq!(policy.root_read_pool_per_root.cuts, 0);
    }

    #[test]
    fn increasing_shared_ingress_does_not_charge_its_source_candidates_to_each_task() {
        let small = ControlRuntimePolicy::try_new(ingress()).unwrap();
        let mut expanded = ingress();
        expanded.ordinary_running += 2;
        let large = ControlRuntimePolicy::try_new(expanded).unwrap();
        assert_eq!(small.task_base, large.task_base);
        assert_eq!(small.loading, large.loading);
        assert_eq!(small.accepted, large.accepted);
        assert_eq!(small.task_input_positions(), large.task_input_positions());
        assert_eq!(
            small.participation_actor().unwrap().mailbox,
            large.participation_actor().unwrap().mailbox
        );
    }

    #[test]
    fn loading_pays_one_open_notification_without_a_second_work_or_cut() {
        let policy = ControlRuntimePolicy::try_new(ingress()).unwrap();
        // Loading owns both loader observations and both distinct Context-close
        // authors before Accepted. Only these real cuts add input positions.
        let cuts = TaskLifecycleInputKind::LOADING.len();
        let sources = 2 * cuts + 4; // Each cut's Source2 plus open/consuming candidates.
        let host_calls = crate::control_runtime::task_host_call::HOST_CALL_KINDS.len();
        let disposal = crate::control_runtime::task_disposal::TASK_DISPOSAL_STORAGE;
        assert_eq!(policy.loading.inputs, 2 * cuts + 1);
        assert_eq!(policy.loading.batches, policy.loading.inputs);
        assert_eq!(
            policy.loading.effects,
            policy.loading.inputs
                * crate::control_runtime::actors::ParticipationActor::MAX_STEP_ACTIONS
        );
        assert_eq!(policy.loading.cuts, cuts);
        assert_eq!(
            policy.loading.work,
            crate::control_runtime::loading::LOADING_WORK_POSITIONS
                + TaskLifecycleInputKind::PARTICIPATION_CLOSE.len()
                + sources
                + host_calls
                + disposal.work
        );
        assert_eq!(
            policy.loading.completions,
            crate::control_runtime::loading::LOADING_REPORT_POSITIONS
                + TaskLifecycleInputKind::PARTICIPATION_CLOSE.len()
                + sources
                + host_calls
                + disposal.completions
        );
        assert_eq!(
            policy.loading.captures,
            3 * cuts + 4 + host_calls + disposal.captures
        );
        assert_eq!(
            policy.loading.checked_add(policy.accepted).unwrap(),
            policy.task_base
        );
        assert_eq!(
            policy.accepted.inputs,
            2 * (TaskLifecycleInputKind::COUNT - TaskLifecycleInputKind::LOADING.len())
        );
    }

    #[test]
    fn actor_cpu_includes_selector_and_wake_while_storage_pays_only_output_slots() {
        use crate::control_runtime::actors::ParticipationActor;
        let policy = ControlRuntimePolicy::try_new(ingress()).unwrap();
        let config = policy.participation_actor().unwrap();
        assert_eq!(
            config.max_step_work,
            novarocks_worker_decisions::participation::ParticipationCore::MAX_STEP_WORK + 1
        );
        assert_eq!(
            config.max_effects_per_step,
            novarocks_worker_decisions::participation::ParticipationCore::MAX_STEP_ACTIONS + 1
        );
        assert_eq!(config.turn_budget, 4 * (config.max_step_work + 1));
        let mut insufficient = config;
        insufficient.turn_budget -= 1;
        assert!(
            insufficient.validate().is_err(),
            "every class retains dispatch plus one complete step"
        );
        assert_eq!(
            policy.loading.effects,
            policy.loading.inputs * ParticipationActor::MAX_STEP_ACTIONS
        );
        assert_eq!(
            policy.accepted.effects,
            policy.accepted.inputs * ParticipationActor::MAX_STEP_ACTIONS
        );
        assert!(config.max_effects_per_step < config.max_step_work);
    }

    #[test]
    fn invalid_or_overflowing_geometry_is_rejected_before_admission() {
        let mut limits = ingress();
        limits.max_batch_items = 0;
        assert_eq!(
            ControlRuntimePolicy::try_new(limits),
            Err(PolicyError::ZeroBatchItems)
        );
        limits.max_batch_items = usize::MAX;
        assert!(ControlRuntimePolicy::try_new(limits).is_ok());
        limits.root_read_holders = 0;
        assert_eq!(
            ControlRuntimePolicy::try_new(limits),
            Err(PolicyError::ZeroRootReadHolders)
        );
    }
}
