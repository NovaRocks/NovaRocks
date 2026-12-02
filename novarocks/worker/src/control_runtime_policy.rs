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
    pub fn request_positions(self) -> Result<usize, PolicyError> {
        if self.ordinary_running == 0 || self.control_running == 0 {
            return Err(PolicyError::ZeroRunningPositions);
        }
        if self.max_batch_items == 0 {
            return Err(PolicyError::ZeroBatchItems);
        }
        if self.root_read_holders == 0 {
            return Err(PolicyError::ZeroRootReadHolders);
        }
        self.ordinary_running
            .checked_add(self.ordinary_waiting)
            .and_then(|n| n.checked_add(self.control_running))
            .and_then(|n| n.checked_add(self.control_waiting))
            .and_then(|n| n.checked_mul(self.max_batch_items))
            .ok_or(PolicyError::Overflow)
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
    /// Actual external request positions, not a count of reply cells.
    pub requests: usize,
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
    requests: 0,
};

impl StorageNeed {
    pub fn checked_sub(self, other: Self) -> Result<Self, PolicyError> {
        Ok(Self {
            requests: self
                .requests
                .checked_sub(other.requests)
                .ok_or(PolicyError::InvalidStorageGeometry)?,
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
            requests: self
                .requests
                .checked_add(other.requests)
                .ok_or(PolicyError::Overflow)?,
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
            requests: self
                .requests
                .checked_mul(count)
                .ok_or(PolicyError::Overflow)?,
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
    /// One actual shared R can carry an incoming Task cut and one independent
    /// planned-domain feedback cut. Context compare/application use the same
    /// maximum with two distinct direct returns, never another R position.
    pub(crate) fn domain_request() -> Result<Self, PolicyError> {
        Self::causal_cut_storage(true).checked_add(Self::causal_cut_storage(false))
    }
    pub fn causal_cut_storage(reply: bool) -> Self {
        Self {
            inputs: novarocks_control_runtime::causal_input::CAUSAL_INPUT_POSITIONS,
            batches: novarocks_control_runtime::causal_input::CAUSAL_INPUT_POSITIONS,
            effects: crate::control_runtime::actors::ParticipationActor::MAX_STEP_ACTIONS
                * novarocks_control_runtime::causal_input::CAUSAL_INPUT_POSITIONS,
            cuts: 1,
            replies: usize::from(reply),
            requests: usize::from(reply),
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
    /// Independently admitted Root RPCs, outside the operation-batch gates.
    pub root_request_positions: usize,
    /// Long-lived status streams use their actual independent transport lane,
    /// without monopolizing ordinary operation setup positions.
    pub observation_request_positions: usize,
    pub request_positions: usize,
    pub task_base: StorageNeed,
    /// Creating owns these original positions before any input getter runs.
    /// Accepted reserves only the remainder, never the same storage twice.
    pub loading: StorageNeed,
    pub accepted: StorageNeed,
    /// Maximum per-Task cut geometry, including a possible concentration of
    /// the shared request pool. These positions are not all reserved per Task.
    pub max_task_cuts: usize,
    pub request_pool: StorageNeed,
    pub root_read_pool_per_root: StorageNeed,
}

impl ControlRuntimePolicy {
    pub fn try_new(ingress: IngressPositionLimits) -> Result<Self, PolicyError> {
        Self::try_new_with_root_requests(ingress, 0)
    }
    pub fn try_new_with_root_requests(
        ingress: IngressPositionLimits,
        root_request_positions: usize,
    ) -> Result<Self, PolicyError> {
        Self::try_new_with_request_sources(ingress, root_request_positions, 0)
    }
    pub fn try_new_with_request_sources(
        ingress: IngressPositionLimits,
        root_request_positions: usize,
        observation_request_positions: usize,
    ) -> Result<Self, PolicyError> {
        let request_positions = ingress
            .request_positions()?
            .checked_add(root_request_positions)
            .and_then(|positions| positions.checked_add(observation_request_positions))
            .ok_or(PolicyError::Overflow)?;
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
        let max_task_cuts = fixed_roles
            .checked_add(
                request_positions
                    .checked_mul(2)
                    .ok_or(PolicyError::Overflow)?,
            )
            .and_then(|n| n.checked_add(ingress.root_read_holders))
            .ok_or(PolicyError::Overflow)?;
        Ok(Self {
            ingress,
            root_request_positions,
            observation_request_positions,
            request_positions,
            task_base,
            loading,
            accepted,
            max_task_cuts,
            request_pool: StorageNeed::domain_request()?.checked_mul(request_positions)?,
            root_read_pool_per_root: ROOT_READ_DATA_STORAGE
                .checked_mul(ingress.root_read_holders)?,
        })
    }

    /// A process pool reserves ingress roles once, independently of how many
    /// Tasks they happen to address. Per-context cumulative identity limits
    /// remain protocol facts and are deliberately absent from this formula.
    pub fn process_task_storage(
        self,
        active_tasks: usize,
        roots: usize,
    ) -> Result<StorageNeed, PolicyError> {
        self.task_base
            .checked_mul(active_tasks)?
            .checked_add(self.request_pool)?
            .checked_add(self.root_read_pool_per_root.checked_mul(roots)?)
    }

    pub fn participation_actor(self, max_live_tasks: usize) -> Result<ActorConfig, PolicyError> {
        if max_live_tasks == 0 {
            return Err(PolicyError::ZeroRunningPositions);
        }
        // Periodic data uses one original input per live Task, independently
        // of how many RPC positions happen to be busy. Move its already paid
        // position between classes rather than adding another storage charge.
        let task_ordinary = crate::control_runtime::operator_statistics::STATISTICS_INPUT_POSITIONS
            .checked_add(crate::control_runtime::dynamic_filters::RF_INPUT_POSITIONS)
            .ok_or(PolicyError::Overflow)?;
        let lifecycle = self
            .task_base
            .inputs
            .checked_sub(task_ordinary)
            .ok_or(PolicyError::InvalidStorageGeometry)?
            .checked_add(self.root_read_pool_per_root.inputs)
            .and_then(|n| n.checked_mul(max_live_tasks))
            .and_then(|n| {
                self.request_positions
                    .checked_mul(3)
                    .and_then(|r| n.checked_add(r))
            })
            .ok_or(PolicyError::Overflow)?;
        let ordinary = task_ordinary
            .checked_mul(max_live_tasks)
            .and_then(|n| n.checked_add(self.request_positions))
            .ok_or(PolicyError::Overflow)?;
        let control = self.request_positions;
        let inputs = lifecycle
            .checked_add(ordinary)
            .and_then(|n| n.checked_add(control))
            .and_then(|n| n.checked_add(1))
            .ok_or(PolicyError::Overflow)?;
        ActorConfig {
            mailbox: [lifecycle, control, ordinary, 1],
            max_batches: inputs,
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
    fn request_storage_counts_every_batch_item_in_each_actual_ingress_position() {
        let policy = ControlRuntimePolicy::try_new(ingress()).unwrap();
        assert_eq!(policy.request_positions, (3 + 2 + 2 + 1) * 7);
        assert_eq!(policy.request_pool.replies, policy.request_positions);
        assert_eq!(policy.request_pool.requests, policy.request_positions);
        assert_eq!(policy.task_base.requests, 0);
        assert_eq!(policy.root_read_pool_per_root.requests, 0);
        assert_eq!(policy.request_pool.cuts, 2 * policy.request_positions);
        assert_eq!(policy.request_pool.inputs, 4 * policy.request_positions);
        let actor = policy.participation_actor(9).unwrap();
        assert_eq!(
            actor.mailbox[0],
            (policy.task_base.inputs
                - crate::control_runtime::operator_statistics::STATISTICS_INPUT_POSITIONS
                - crate::control_runtime::dynamic_filters::RF_INPUT_POSITIONS)
                * 9
                + 3 * policy.request_positions
        );
        assert_eq!(actor.mailbox[1], policy.request_positions);
        assert_eq!(actor.mailbox[2], policy.request_positions + 2 * 9);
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
        let live_tasks = policy.request_positions + 1;
        let config = policy.participation_actor(live_tasks).unwrap();
        let ledger = RuntimeLedger::new(ResourceVector::new([]).unwrap());
        let scope = ledger
            .open_scope_next(None, Generation::new(1).unwrap())
            .unwrap();
        let runtime = ActorRuntime::new();
        let actor = ActorId::new(1).unwrap();
        runtime
            .register_next(actor, scope.clone(), Idle, config)
            .unwrap_or_else(|(error, _)| panic!("actual mailbox registration: {error:?}"));
        let mut permits = Vec::new();
        // All request positions may already be busy when each live Task
        // attaches its independently paid periodic data producer.
        let periodic_positions =
            crate::control_runtime::operator_statistics::STATISTICS_INPUT_POSITIONS
                + crate::control_runtime::dynamic_filters::RF_INPUT_POSITIONS;
        assert_eq!(
            config.mailbox[2],
            policy.request_positions + periodic_positions * live_tasks
        );
        for _ in 0..policy.request_positions + periodic_positions * live_tasks {
            permits.push(
                runtime
                    .reserve_input(actor, actor, InputClass::Ordinary)
                    .unwrap(),
            );
        }
        assert!(matches!(
            runtime.reserve_input(actor, actor, InputClass::Ordinary),
            Err(ActorTurnError::InputCapacity)
        ));
        // Moving between classes must not add another storage payment.
        assert_eq!(
            config.mailbox.iter().sum::<usize>(),
            (policy.task_base.inputs + policy.root_read_pool_per_root.inputs) * live_tasks
                + 5 * policy.request_positions
                + 1
        );
        for permit in permits {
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
    fn process_request_pool_is_shared_rather_than_multiplied_by_each_task() {
        let policy = ControlRuntimePolicy::try_new(ingress()).unwrap();
        assert_eq!(
            policy.loading.checked_add(policy.accepted).unwrap(),
            policy.task_base
        );
        assert!(policy.loading.work > 0 && policy.loading.completions > 0);
        let one = policy.process_task_storage(1, 0).unwrap();
        let two = policy.process_task_storage(2, 0).unwrap();
        assert_eq!(two.replies, one.replies);
        assert_eq!(one.requests, policy.request_positions);
        assert_eq!(two.requests, policy.request_positions);
        assert_eq!(two.inputs - one.inputs, policy.task_base.inputs);
        assert_eq!(two.cuts - one.cuts, policy.task_base.cuts);
        assert_eq!(two.work - one.work, policy.task_base.work);
        assert_eq!(
            two.completions - one.completions,
            policy.task_base.completions
        );
        let root = policy.process_task_storage(2, 1).unwrap();
        assert_eq!(
            root.cuts, two.cuts,
            "the same R owns the Root cut; retained Root data adds no author"
        );
        assert_eq!(policy.root_read_pool_per_root.inputs, 0);
        assert_eq!(root.requests, policy.request_positions);
        assert_eq!(root.work - two.work, policy.root_read_pool_per_root.work);
        assert_eq!(
            root.completions - two.completions,
            policy.root_read_pool_per_root.completions
        );
        assert_eq!(
            policy.max_task_cuts,
            policy.task_base.cuts + 2 * policy.request_positions + policy.ingress.root_read_holders
        );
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
        let extra_pool = large.request_pool.checked_sub(small.request_pool).unwrap();
        for tasks in [0, 1, 9] {
            let delta = large
                .process_task_storage(tasks, 0)
                .unwrap()
                .checked_sub(small.process_task_storage(tasks, 0).unwrap())
                .unwrap();
            assert_eq!(
                delta, extra_pool,
                "the same actual request pool, including source Work/report, is funded once"
            );
        }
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
        let config = policy.participation_actor(1).unwrap();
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
        assert_eq!(
            ControlRuntimePolicy::try_new(limits),
            Err(PolicyError::Overflow)
        );
        let policy = ControlRuntimePolicy::try_new(ingress()).unwrap();
        assert_eq!(
            policy.process_task_storage(usize::MAX, 0),
            Err(PolicyError::Overflow)
        );
        assert!(policy.participation_actor(usize::MAX).is_err());
        assert!(policy.participation_actor(0).is_err());
    }

    #[test]
    fn request_geometry_is_checked_independently_of_reply_cell_count() {
        let one = StorageNeed {
            requests: 1,
            ..StorageNeed::default()
        };
        assert_eq!(one.checked_add(one).unwrap().requests, 2);
        assert_eq!(one.checked_mul(3).unwrap().requests, 3);
        assert_eq!(one.checked_sub(one).unwrap(), StorageNeed::default());
        assert_eq!(
            StorageNeed::default().checked_sub(one),
            Err(PolicyError::InvalidStorageGeometry)
        );
        let full = StorageNeed {
            requests: usize::MAX,
            ..StorageNeed::default()
        };
        assert_eq!(full.checked_add(one), Err(PolicyError::Overflow));
        assert_eq!(full.checked_mul(2), Err(PolicyError::Overflow));
        let cells = StorageNeed {
            replies: 3,
            ..StorageNeed::default()
        };
        assert_eq!(
            cells.requests, 0,
            "a reply cell alone is not an external request grant"
        );
        assert_eq!(StorageNeed::causal_cut_storage(false).requests, 0);
        assert_eq!(StorageNeed::causal_cut_storage(true).requests, 1);
        assert_eq!(
            crate::control_runtime::control_request::ESTABLISH_REQUEST_STORAGE.requests,
            1
        );
        assert_eq!(
            crate::control_runtime::control_request::ESTABLISH_REQUEST_STORAGE
                .checked_sub(crate::control_runtime::control_request::CONTROL_REQUEST_STORAGE)
                .unwrap()
                .requests,
            0,
            "Establish's extra source/route storage does not buy a second R"
        );
    }
}
