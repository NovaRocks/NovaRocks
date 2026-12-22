// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! The coordinator's owner of one remote task, with exactly three states.
//!
//! `Creating` accepts domain facts but sends none of them. `Created` is
//! reached by an exact Accepted acknowledgement or a stronger Installed
//! observation; accumulated facts drain only after Installed. `Terminal`
//! discards what was never sent and lets what is already in flight converge
//! on its own retained receipt. An update rejected because the backend task
//! already terminated stops further sends while the owner waits for the
//! terminal status; the rejection itself is not a second terminal authority.
//!
//! The create payload has its own lifecycle, separate from the task's. Until
//! the create is first admitted to a send queue it is a move-only seed whose
//! encoded size is learned at most once; admission freezes it exactly once;
//! every resend reuses those frozen parts; an exact Accepted acknowledgement
//! or Installed observation releases them for good. Status and control never
//! decode the create payload.

use std::collections::VecDeque;
use std::sync::Arc;

use crate::domain_tracker::{
    TaskDomainIntentTracker, TaskDomainReceiptExpectation, verify_task_domain_receipt,
};
use crate::operation::{CoordinatorAction, OperationDispatchResult, coordinator_action};
use novarocks_coordination_types::{
    ObservedTaskTransition, StatusObservation, classify_observation,
    classify_observed_task_transition,
};
use novarocks_execution_types::{
    CancelReason, CancelTask, DomainConflict, DomainProgression, ExchangeEdgeId, NodeExecutionRef,
    OperationEnvelope, OperationKind, OperationOutcome, TaskIdentity, TaskOperationId, TaskState,
    TaskStatus, TerminationDetail,
};

use super::error::TaskExecutionError;
use crate::config::DispatchLane;
use crate::effect::{OperationIntent, TaskDomainIntent as TaskDomainUpdate};
use crate::ids::OperationIds;
use crate::input::{AckPayload, OperationReply as OperationAcknowledgement, UpdateAdmission};
use crate::intent::TaskUpdateRequest as UpdateTask;
use crate::start::{FrozenCreation, PayloadRef};

/// The three states of one remote task.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum RemoteTaskState {
    /// No positive Worker ownership fact has arrived. Domain facts accumulate locally.
    Creating,
    /// Accepted or Installed proved ownership. Domain facts drain after Installed.
    Created,
    /// This task reached a terminal outcome, or an operation for it failed
    /// closed.
    Terminal,
}

/// What a create acknowledgement did to this task.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CreateSettlement {
    /// Worker accepted this task; its installation may still be pending.
    Created,
    /// Normal closure retains identity cleanup but never replays this body.
    Closing,
    /// The outcome was genuinely unknown; the identical request must be resent.
    RetryExactRequest,
    /// Worker did not take ownership; the exact body remains available after
    /// the named prerequisite advances.
    RetryAfterProgress(OperationOutcome),
    /// The operation failed closed and this task is terminal.
    FailedClosed(OperationOutcome),
}

/// What an update acknowledgement did to this task.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum UpdateSettlement {
    /// The domain advanced, or the identical request was already applied.
    Applied,
    /// The outcome was genuinely unknown; the identical request must be resent.
    RetryExactRequest,
    /// An ordinary input request became obsolete after accurate local normal
    /// stand-down; its unknown result cannot block a later exact close.
    DiscardedAfterNormalStandDown,
    /// The task went terminal while this request was in flight, so its
    /// outcome no longer changes anything.
    ConvergedAfterTerminal,
    /// The backend says the task is terminal, but the coordinator has not yet
    /// observed the authoritative terminal status.
    AwaitingTerminalStatus,
    /// The operation failed closed and this task is terminal.
    FailedClosed(OperationOutcome),
}

/// The terminal facts this task's owner needs.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskTerminalReport {
    pub identity: TaskIdentity,
    pub state: TaskState,
    pub termination: Option<TerminationDetail>,
    /// Domain facts that were queued but never sent.
    pub discarded_updates: usize,
}

/// One update this owner has released and must be able to replay verbatim.
#[derive(Clone, Debug)]
struct ReleasedUpdate {
    operation_id: TaskOperationId,
    request: Arc<UpdateTask>,
    expected_receipt: TaskDomainReceiptExpectation,
    /// Whether this request is released and its outcome not yet known.
    ///
    /// A retained request is handed out again only after a genuinely unknown
    /// outcome. While it is merely in flight it must not be queued a second
    /// time: two copies of one immutable request would each expect the
    /// receipt the other consumed.
    awaiting_outcome: bool,
}
#[derive(Debug)]
struct PendingUpdate {
    operation_id: TaskOperationId,
    domain: TaskDomainUpdate,
}

fn is_destination_close(update: &TaskDomainUpdate) -> bool {
    matches!(update, TaskDomainUpdate::CloseExchangeDestination { .. })
}

#[derive(Debug)]
enum CreationReplay {
    Frozen(FrozenCreation),
    Settled,
    Closed,
}

#[derive(Clone, Copy, Debug)]
enum CancelProgress {
    Unrequested,
    Replay(CancelTask),
    Awaiting {
        request: CancelTask,
        prior_unknown: bool,
    },
    Settled,
}

impl CancelProgress {
    fn unknown_request(self) -> Option<CancelTask> {
        match self {
            Self::Replay(request)
            | Self::Awaiting {
                request,
                prior_unknown: true,
            } => Some(request),
            _ => None,
        }
    }

    fn awaiting(self, operation: TaskOperationId) -> Option<(CancelTask, bool)> {
        match self {
            Self::Awaiting {
                request,
                prior_unknown,
            } if request.envelope().operation_id() == operation => Some((request, prior_unknown)),
            _ => None,
        }
    }
}

/// The coordinator's owner of one remote task.
#[derive(Debug)]
pub struct RemoteTask {
    released_payloads: Vec<PayloadRef>,
    identity: TaskIdentity,
    node_execution: NodeExecutionRef,
    wait_caps: novarocks_execution_types::OperationWaitCaps,
    create_envelope: OperationEnvelope,
    creation: CreationReplay,
    state: RemoteTaskState,
    create_in_flight: Option<TaskOperationId>,
    create_remote_unknown: bool,
    create_ownership_proven: bool,
    normal_stand_down: bool,
    fenced_out: bool,
    pending_ordinary: VecDeque<PendingUpdate>,
    pending_control: VecDeque<PendingUpdate>,
    released_ordinary: Option<ReleasedUpdate>,
    released_control: Option<ReleasedUpdate>,
    cancel: CancelProgress,
    status: Option<TaskStatus>,
    domains: TaskDomainIntentTracker,
    awaiting_terminal_status: bool,
    discarded_updates: usize,
    #[cfg(test)]
    converged_after_terminal: usize,
}

/// A split-domain refusal that names the offer it refused.
fn split_regression(
    node: novarocks_execution_types::PlanNodeId,
    offer: novarocks_execution_types::SplitOffer,
    watermark: novarocks_execution_types::SplitWatermark,
    conflict: DomainConflict,
) -> TaskExecutionError {
    TaskExecutionError::DomainRegression {
        domain: "split_assignment",
        // Both halves. A conflict is a relation between the offer and the
        // state it lost against, and reporting only the offer leaves the
        // reader to obtain the other half from a cluster run.
        token: format!(
            "plan_node={} {} against accepted_through={:?} sealed={}",
            node,
            offer,
            watermark.accepted_through().map(|s| s.get()),
            watermark.no_more_splits()
        ),
        conflict,
    }
}

type PricedIntent = (OperationIntent, crate::start::OperationSize);
#[cfg(test)]
pub(crate) type NextTaskUpdateIntent = Option<OperationIntent>;

impl RemoteTask {
    #[cfg(test)]
    fn record_terminal_convergence(&mut self) {
        self.converged_after_terminal += 1;
    }

    #[cfg(not(test))]
    fn record_terminal_convergence(&mut self) {}

    /// Takes ownership of one task's creation seed.
    ///
    /// The create operation id is minted here, once: every send of this
    /// create carries it, so the acknowledgement of any send correlates.
    pub(crate) fn new(
        seed: &crate::graph::TaskNode,
        creation: FrozenCreation,
        wait_caps: novarocks_execution_types::OperationWaitCaps,
        outbound_edges: Vec<ExchangeEdgeId>,
        ids: &mut OperationIds,
        outbound_destinations: Vec<(ExchangeEdgeId, TaskIdentity)>,
    ) -> Result<Self, TaskExecutionError> {
        let identity = seed.identity();
        let node_execution = identity
            .verify_node_execution(seed.node_execution())
            .map(|()| seed.node_execution())
            .map_err(TaskExecutionError::Identity)?;
        let domains =
            TaskDomainIntentTracker::new(seed.split_plan_nodes().iter().copied(), outbound_edges)
                .with_exchange_destinations(outbound_destinations);
        Ok(Self {
            released_payloads: Vec::new(),
            identity,
            node_execution,
            wait_caps,
            create_envelope: OperationEnvelope::new(
                ids.issue(),
                OperationKind::CreateTask,
                wait_caps.for_kind(OperationKind::CreateTask),
            ),
            creation: CreationReplay::Frozen(creation),
            state: RemoteTaskState::Creating,
            create_in_flight: None,
            create_remote_unknown: false,
            create_ownership_proven: false,
            normal_stand_down: false,
            fenced_out: false,
            pending_ordinary: VecDeque::new(),
            pending_control: VecDeque::new(),
            released_ordinary: None,
            released_control: None,
            cancel: CancelProgress::Unrequested,
            status: None,
            domains,
            awaiting_terminal_status: false,
            discarded_updates: 0,
            #[cfg(test)]
            converged_after_terminal: 0,
        })
    }

    pub fn identity(&self) -> TaskIdentity {
        self.identity
    }

    pub fn node_execution(&self) -> NodeExecutionRef {
        self.node_execution
    }

    pub(crate) const fn create_operation(&self) -> TaskOperationId {
        self.create_envelope.operation_id()
    }

    pub(crate) const fn create_result_is_unresolved(&self) -> bool {
        self.create_remote_unknown && !self.create_ownership_proven
    }

    pub const fn state(&self) -> RemoteTaskState {
        self.state
    }

    /// An exact positive Worker fact proves this Task exists even if its
    /// Create acknowledgement was lost or is still in flight.
    pub const fn create_ownership_proven(&self) -> bool {
        self.create_ownership_proven
    }

    /// Exact rejection of creation, independently of terminal status or any
    /// still-unresolved delivery from an earlier send.
    pub(crate) fn create_rejected(&self) -> bool {
        !self.create_ownership_proven
            && (self.fenced_out
                || (self.is_terminal()
                    && self.create_in_flight.is_none()
                    && !self.create_remote_unknown))
    }

    pub const fn fenced_out(&self) -> bool {
        self.fenced_out
    }

    pub(crate) const fn normally_stood_down(&self) -> bool {
        self.normal_stand_down
    }
    pub(crate) fn begin_normal_stand_down(&mut self) {
        self.normal_stand_down = true;
        self.discard_pending(self.create_ownership_proven);
        if !self.create_ownership_proven
            && self.create_in_flight.is_none()
            && !self.create_remote_unknown
        {
            self.fenced_out = true;
            self.enter_terminal();
        }
        if self
            .released_ordinary
            .as_ref()
            .is_some_and(|row| !row.awaiting_outcome)
        {
            self.released_ordinary = None;
        }
    }

    /// Returns coordinator replay backing after the attempt has failed. A sent
    /// transport retains its own carrier until that physical operation exits.
    pub(crate) fn discard_creation_after_attempt_failure(&mut self) {
        self.close_creation();
        self.discard_pending(true);
    }

    fn discard_pending(&mut self, include_destination_close: bool) {
        if !self.pending_ordinary.is_empty() {
            self.discarded_updates += self.pending_ordinary.len();
            self.pending_ordinary.clear();
        }
        if include_destination_close && !self.pending_control.is_empty() {
            self.discarded_updates += self.pending_control.len();
            self.pending_control.clear();
        }
    }

    /// The Worker has published the installation fact for this task. An
    /// Accepted Create receipt alone does not permit domain updates or input.
    pub fn installed(&self) -> bool {
        self.status.as_ref().is_some_and(TaskStatus::installed)
    }

    /// This task's last observed lifecycle state.
    ///
    /// A task whose status has not been published yet is `PLANNED`: that is
    /// what the create acknowledgement's own first snapshot carries, and it is
    /// the only state a stage may assume for a task it has not observed.
    pub fn task_state(&self) -> TaskState {
        if self.fenced_out {
            return TaskState::Canceled;
        }
        self.status
            .as_ref()
            .map_or(TaskState::Planned, TaskStatus::state)
    }

    pub fn status(&self) -> Option<&TaskStatus> {
        self.status.as_ref()
    }

    pub const fn is_terminal(&self) -> bool {
        matches!(self.state, RemoteTaskState::Terminal)
    }

    #[cfg(test)]
    pub fn pending_updates(&self) -> usize {
        self.pending_ordinary.len() + self.pending_control.len()
    }

    #[cfg(test)]
    pub const fn discarded_updates(&self) -> usize {
        self.discarded_updates
    }

    #[cfg(test)]
    pub const fn converged_after_terminal(&self) -> usize {
        self.converged_after_terminal
    }

    /// Whether an operation for this task is currently released.
    #[cfg(test)]
    pub fn has_released_operation(&self) -> bool {
        self.create_in_flight.is_some()
            || matches!(self.cancel, CancelProgress::Awaiting { .. })
            || self.released().any(|r| r.awaiting_outcome)
    }

    /// Whether this task still owes a create send.
    #[cfg(test)]
    pub(crate) fn create_pending(&self) -> bool {
        !self.create_ownership_proven
            && !matches!(self.state, RemoteTaskState::Terminal)
            && matches!(self.creation, CreationReplay::Frozen(_))
    }

    fn create_sendable(&self) -> bool {
        !self.create_ownership_proven
            && self.create_in_flight.is_none()
            && !matches!(self.state, RemoteTaskState::Terminal)
            && matches!(self.creation, CreationReplay::Frozen(_))
    }

    /// What sending this task's create would cost, while it still needs to
    /// be sent, without releasing or freezing anything.
    ///
    /// An unfrozen create is measured the first time it is asked for, and the
    /// measurement is kept: a create that waits behind backpressure for many
    /// turns is measured once and never encoded until it is admitted.
    pub(crate) fn release_create(&mut self) -> Result<OperationIntent, TaskExecutionError> {
        let CreationReplay::Frozen(creation) = self.creation else {
            return Err(TaskExecutionError::UnknownOperation);
        };
        if !self.create_sendable() {
            return Err(TaskExecutionError::UnknownOperation);
        }
        self.create_in_flight = Some(self.create_operation());
        Ok(OperationIntent::CreateTask {
            envelope: self.create_envelope,
            identity: self.identity,
            creation: creation.resource,
        })
    }
    pub(crate) fn creation_size(&self) -> Option<crate::start::OperationSize> {
        if let CreationReplay::Frozen(creation) = self.creation
            && self.create_sendable()
        {
            Some(creation.size)
        } else {
            None
        }
    }
    pub(crate) fn may_contribute(&self) -> bool {
        self.create_ownership_proven
            || self.create_remote_unknown
            || self.create_in_flight.is_some()
    }

    pub fn enqueue_update(
        &mut self,
        operation: TaskOperationId,
        update: TaskDomainUpdate,
    ) -> Result<UpdateAdmission, TaskExecutionError> {
        if let Some(disposition) = self.update_disposition(&update) {
            return Ok(disposition);
        }
        self.admit_domain(&update)?;
        let queue = if is_destination_close(&update) {
            &mut self.pending_control
        } else {
            &mut self.pending_ordinary
        };
        queue.push_back(PendingUpdate {
            operation_id: operation,
            domain: update,
        });
        Ok(UpdateAdmission::Queued)
    }

    fn update_disposition(&self, update: &TaskDomainUpdate) -> Option<UpdateAdmission> {
        if (self.normal_stand_down
            && (self.create_ownership_proven || !is_destination_close(update)))
            || matches!(self.state, RemoteTaskState::Terminal)
            || self.awaiting_terminal_status
        {
            // Only this original Task owner can distinguish withdrawn demand
            // from an observed failure or a terminal outcome still awaiting its
            // status. Normal input withdrawal never replaces a contrary cause.
            let normal_withdrawal = self.normal_stand_down
                && self
                    .status
                    .as_ref()
                    .and_then(TaskStatus::termination)
                    .is_none_or(TerminationDetail::is_success_compatible);
            let normal_terminal = self
                .status
                .as_ref()
                .is_some_and(TaskStatus::is_success_compatible_terminal);
            return Some(if normal_withdrawal || normal_terminal {
                UpdateAdmission::DiscardedNoLongerNeeded
            } else {
                UpdateAdmission::DiscardedTerminal
            });
        }
        None
    }

    fn admit_domain(&mut self, update: &TaskDomainUpdate) -> Result<(), TaskExecutionError> {
        let split_watermark = match update {
            TaskDomainUpdate::SplitAssignment { node, .. } => {
                Some(self.domains.split_watermark(*node))
            }
            _ => None,
        };
        let progression = self.domains.record(update);
        match update {
            TaskDomainUpdate::SplitAssignment { node, offer, .. } => {
                let watermark = split_watermark.expect("a split update has a prior watermark");
                // The same rule the backend applies. Judging by the range
                // alone rejects the terminal marker every task of a plan node
                // receives once its splits already arrived, and that task's
                // scan then waits forever for a seal it was already told
                // about.
                match progression {
                    DomainProgression::Apply => Ok(()),
                    // An offer this owner already applied. ADR-0123 makes the
                    // identical request the recovery for an unknown outcome,
                    // and by then this side's watermark has advanced, so the
                    // resend can only classify as idempotent -- refusing it
                    // made the coordinator reject its own recovery. Observed as a
                    // seal offered twice: `offered=1..=1 no_more=true` against
                    // a watermark already sealed there.
                    //
                    // The producer-bug this used to catch -- a sequence reused
                    // for different content -- is not catchable here either:
                    // ADR-0123 records that only the watermark is kept, so an
                    // exact replay and a reused sequence are indistinguishable
                    // by construction. Nothing advances; the watermark is
                    // already where this update would put it.
                    DomainProgression::Idempotent => Ok(()),
                    DomainProgression::Older => Err(split_regression(
                        *node,
                        *offer,
                        watermark,
                        DomainConflict::NotMonotonic,
                    )),
                    DomainProgression::Conflict(conflict) => {
                        Err(split_regression(*node, *offer, watermark, conflict))
                    }
                }
            }
            TaskDomainUpdate::TaskDynamicFilter { version, .. } => {
                // A same-version re-offer is a replay only when the immutable
                // payload fingerprint is also identical. A producer cannot
                // reuse the token for different content.
                match progression {
                    DomainProgression::Apply | DomainProgression::Idempotent => Ok(()),
                    DomainProgression::Older => Err(TaskExecutionError::DomainRegression {
                        domain: "task_dynamic_filter",
                        token: format!("version={}", version.get()),
                        conflict: DomainConflict::NotMonotonic,
                    }),
                    DomainProgression::Conflict(conflict) => {
                        Err(TaskExecutionError::DomainRegression {
                            domain: "task_dynamic_filter",
                            token: format!("version={}", version.get()),
                            conflict,
                        })
                    }
                }
            }
            TaskDomainUpdate::OpenExchangeEdges { .. }
            | TaskDomainUpdate::CloseExchangeDestination { .. } => match progression {
                DomainProgression::Apply | DomainProgression::Idempotent => Ok(()),
                DomainProgression::Conflict(conflict) => {
                    Err(TaskExecutionError::DomainRegression {
                        domain: if is_destination_close(update) {
                            "close_exchange_destination"
                        } else {
                            "open_exchange_edges"
                        },
                        token: format!("{update:?}"),
                        conflict,
                    })
                }
                DomainProgression::Older => unreachable!("membership has no version"),
            },
        }
    }

    fn released(&self) -> impl Iterator<Item = &ReleasedUpdate> {
        self.released_control
            .iter()
            .chain(self.released_ordinary.iter())
    }
    fn slot_mut(&mut self, id: TaskOperationId) -> Option<&mut Option<ReleasedUpdate>> {
        [&mut self.released_control, &mut self.released_ordinary]
            .into_iter()
            .find(|slot| slot.as_ref().is_some_and(|r| r.operation_id == id))
    }

    pub(crate) fn release_update(
        &mut self,
        lane: DispatchLane,
        edges: &crate::stage::EdgeOpenTracker,
        budget: crate::dispatch::TaskBatchLimits,
    ) -> Result<Option<PricedIntent>, TaskExecutionError> {
        use crate::dispatch::{Geometry, TaskOperationFields};
        if !matches!(self.state, RemoteTaskState::Created)
            || !self.installed()
            || self.awaiting_terminal_status
            || self.normal_stand_down
        {
            return Ok(None);
        }
        let (queue, slot) = match lane {
            DispatchLane::Control => (&mut self.pending_control, &mut self.released_control),
            DispatchLane::Ordinary => (&mut self.pending_ordinary, &mut self.released_ordinary),
        };
        if slot.is_some() || queue.is_empty() {
            return Ok(None);
        }
        // All pending opens are single members until their first release.
        // An unready edge cannot occupy the slot or hold up another scan.
        queue.retain(|item| !matches!(&item.domain,TaskDomainUpdate::OpenExchangeEdges{edges} if !self.domains.has_demand(edges[0])));
        let ready = |item: &PendingUpdate| match &item.domain {
            TaskDomainUpdate::OpenExchangeEdges { edges: members } => {
                members.iter().all(|&e| edges.can_open(e, &self.domains))
            }
            _ => true,
        };
        let Some(index) = queue.iter().position(ready) else {
            return Ok(None);
        };
        let operation_id = queue[index].operation_id;
        let quote = |domain: &TaskDomainUpdate| {
            let cost = (budget.price)(TaskOperationFields::Update {
                identity: self.identity,
                wait: self.wait_caps.for_kind(OperationKind::UpdateTask),
                domain,
            })?;
            Geometry::for_lane(budget.limits, lane).add(cost)?;
            Ok::<_, TaskExecutionError>(cost)
        };
        // No operation number in a following item is published until it
        // becomes the first item of a fitting, immutable prefix.
        let first = &queue[index].domain;
        let mut count = 1;
        if matches!(
            first,
            TaskDomainUpdate::CloseExchangeDestination { .. }
                | TaskDomainUpdate::OpenExchangeEdges { .. }
        ) {
            count += queue
                .iter()
                .skip(index + 1)
                .take_while(|p| p.domain.kind() == first.kind() && ready(p))
                .count();
        }
        let prefix = |length: usize| {
            let mut candidate = first.clone();
            for item in queue.iter().skip(index + 1).take(length - 1) {
                match (&mut candidate, &item.domain) {
                    (
                        TaskDomainUpdate::OpenExchangeEdges { edges },
                        TaskDomainUpdate::OpenExchangeEdges { edges: more },
                    ) => edges.extend_from_slice(more),
                    (
                        TaskDomainUpdate::CloseExchangeDestination { destinations },
                        TaskDomainUpdate::CloseExchangeDestination { destinations: more },
                    ) => destinations.extend_from_slice(more),
                    _ => unreachable!("only adjacent exchange sets were selected"),
                }
            }
            candidate
        };
        let mut domain = prefix(count);
        let cost = match quote(&domain) {
            Ok(size) => size,
            Err(TaskExecutionError::Capacity(_)) if count > 1 => {
                let mut low = 1;
                let mut high = count;
                let mut size = quote(first)?;
                while low + 1 < high {
                    let mid = low + (high - low) / 2;
                    match quote(&prefix(mid)) {
                        Ok(fit) => {
                            size = fit;
                            low = mid
                        }
                        Err(TaskExecutionError::Capacity(_)) => high = mid,
                        Err(error) => return Err(error),
                    }
                }
                count = low;
                domain = prefix(count);
                size
            }
            Err(error) => return Err(error),
        };
        queue.drain(index..index + count);
        let expected_receipt = self.domains.receipt_expectation(&domain);
        let request = Arc::new(UpdateTask::try_new(
            operation_id,
            self.identity,
            domain,
            self.wait_caps,
        )?);
        *slot = Some(ReleasedUpdate {
            operation_id,
            request: Arc::clone(&request),
            expected_receipt,
            awaiting_outcome: true,
        });
        Ok(Some((request.intent(), cost)))
    }

    #[cfg(test)]
    pub(crate) fn next_update_intent(
        &mut self,
    ) -> Result<NextTaskUpdateIntent, TaskExecutionError> {
        let edges = crate::stage::EdgeOpenTracker::installed_for_test(&self.domains);
        for lane in [DispatchLane::Control, DispatchLane::Ordinary] {
            if let Some((intent, _)) =
                self.release_update(lane, &edges, crate::test_support::test_budget())?
            {
                return Ok(Some(intent));
            }
        }
        let retry = self
            .released()
            .find(|r| !r.awaiting_outcome)
            .map(|r| r.request.intent());
        if let Some(intent) = &retry {
            self.resume_update_receipt(intent.operation_id());
        }
        Ok(retry)
    }

    /// Rolls back a request that never crossed process queue admission.
    ///
    /// An unresolved original request survives a definitely-unsent replay.
    /// A Cancel with no prior send can clear its local marker.
    pub(crate) fn rollback_unsent(&mut self, operation_id: TaskOperationId) {
        if self.create_in_flight == Some(operation_id) {
            self.create_in_flight = None;
            return;
        }
        let stopped = self.normal_stand_down || self.is_terminal();
        if let Some(slot) = self.slot_mut(operation_id) {
            if stopped {
                *slot = None;
            } else {
                slot.as_mut().unwrap().awaiting_outcome = false;
            }
            return;
        }
        if let Some((request, prior_unknown)) = self.cancel.awaiting(operation_id) {
            self.cancel = if prior_unknown {
                CancelProgress::Replay(request)
            } else {
                CancelProgress::Unrequested
            };
        }
    }

    /// Stands this task down normally, replaying the exact unresolved request.
    pub fn cancel_intent(
        &mut self,
        reason: CancelReason,
        ids: &mut OperationIds,
    ) -> Option<OperationIntent> {
        if (self.normal_stand_down && !self.create_ownership_proven)
            || self.is_terminal()
            || self.awaiting_terminal_status
        {
            return None;
        }
        let (request, prior_unknown) = match self.cancel {
            CancelProgress::Unrequested => (
                CancelTask::new(ids.issue(), self.identity(), reason)
                    .with_max_wait(self.wait_caps.for_kind(OperationKind::CancelTask)),
                false,
            ),
            CancelProgress::Replay(request) => (request, true),
            CancelProgress::Awaiting { .. } | CancelProgress::Settled => return None,
        };
        self.cancel = CancelProgress::Awaiting {
            request,
            prior_unknown,
        };
        Some(OperationIntent::CancelTask(request))
    }

    pub(crate) fn tracks_unknown_cancel(&self, operation: TaskOperationId) -> bool {
        self.cancel
            .unknown_request()
            .is_some_and(|request| request.envelope().operation_id() == operation)
    }

    pub(crate) fn resume_cancel_receipt(&mut self, operation: TaskOperationId) {
        let request = self
            .cancel
            .unknown_request()
            .expect("original unresolved Cancel");
        debug_assert_eq!(request.envelope().operation_id(), operation);
        self.cancel = CancelProgress::Awaiting {
            request,
            prior_unknown: true,
        };
    }

    #[cfg(test)]
    pub const fn cancel_requested(&self) -> bool {
        !matches!(self.cancel, CancelProgress::Unrequested)
    }

    /// Settles the create acknowledgement.
    ///
    /// Only an exactly correlated success -- this send's operation, an applied
    /// outcome, a receipt for this very task, and a status this owner can
    /// adopt -- settles the create and releases its payload for good. An
    /// unknown outcome keeps the frozen parts for the identical resend; a
    /// definitive refusal closes the create.
    pub(crate) fn on_create_ack(
        &mut self,
        ack: &OperationAcknowledgement,
    ) -> Result<CreateSettlement, TaskExecutionError> {
        if ack.kind() != OperationKind::CreateTask
            || self.create_in_flight != Some(ack.operation_id())
        {
            return Err(TaskExecutionError::UnknownOperation);
        }
        self.apply_create_ack(ack)
    }

    /// Fold a Source-correlated definitive reply while the newer replay is
    /// still waiting for input admission. The original remote-unknown marker
    /// belongs to the operation and survives the gap between sends.
    pub(crate) fn on_prior_create_ack(
        &mut self,
        ack: &OperationAcknowledgement,
    ) -> Result<CreateSettlement, TaskExecutionError> {
        if ack.kind() != OperationKind::CreateTask
            || ack.operation_id() != self.create_envelope.operation_id()
            || ack.dispatch_result() == OperationDispatchResult::TransportUnknown
            || !self.create_remote_unknown
            || self.create_in_flight.is_some()
        {
            return Err(TaskExecutionError::UnknownOperation);
        }
        self.apply_create_ack(ack)
    }

    fn apply_create_ack(
        &mut self,
        ack: &OperationAcknowledgement,
    ) -> Result<CreateSettlement, TaskExecutionError> {
        self.create_in_flight = None;
        if matches!(
            ack.dispatch_result(),
            OperationDispatchResult::ApplyReplyContractViolation
        ) || ack.is_applied()
            || ack.worker_outcome() == Some(OperationOutcome::OwnerFailed)
        {
            self.create_remote_unknown = true;
        }
        if ack.worker_outcome() == Some(OperationOutcome::OwnerFailed) {
            self.stand_down_after_owner_failure();
            return Ok(CreateSettlement::FailedClosed(
                OperationOutcome::OwnerFailed,
            ));
        }
        if self.fenced_out {
            if ack.is_applied() {
                return Err(TaskExecutionError::DomainReceipt(format!(
                    "accepted Create contradicts the proven non-delivery for task {}",
                    self.identity
                )));
            }
            return Ok(CreateSettlement::Closing);
        }
        if ack.is_applied() {
            let AckPayload::Create(receipt) = ack.payload() else {
                return Err(TaskExecutionError::MissingReceipt(
                    OperationKind::CreateTask,
                ));
            };
            self.identity().verify_matches(receipt.identity())?;
            // Settled before the status is adopted: the task exists on the
            // backend from here on whatever the snapshot says, and no create
            // may follow an applied one.
            self.settle_creation();
            self.create_ownership_proven = true;
            if !matches!(self.state, RemoteTaskState::Terminal) {
                self.state = RemoteTaskState::Created;
            }
            // The acknowledgement carries the task's own first snapshot, which
            // closes the window between creating a task and observing it.
            //
            // It is classified exactly like a subscribed snapshot rather than
            // adopted outright. The create response and the status stream are
            // two independent transports, so the stream can already have
            // delivered a newer version by the time this response is settled;
            // adopting version 1 over a held version 2 regressed a running
            // task back to PLANNED and failed the attempt on an illegal
            // transition. One classification owns whether a snapshot is
            // adoptable, whichever channel carried it.
            self.observe_status(receipt.current_status())?;
            return Ok(CreateSettlement::Created);
        }
        match coordinator_action(ack.kind(), ack.dispatch_result()) {
            CoordinatorAction::RetryExactRequest => {
                if self.create_ownership_proven {
                    return Ok(CreateSettlement::Created);
                }
                // A busy ingress proves only this send did not reach the
                // Worker. Keep uncertainty from any earlier dispatch.
                self.create_remote_unknown |=
                    ack.dispatch_result() == OperationDispatchResult::TransportUnknown;
                Ok(CreateSettlement::RetryExactRequest)
            }
            CoordinatorAction::RetryAfterProgress => Ok(CreateSettlement::RetryAfterProgress(
                OperationOutcome::NotReady,
            )),
            _ => {
                let Some(outcome) = ack.worker_outcome() else {
                    // A permanent failure may still follow submission. Keep
                    // both this generation's possible effects and all history.
                    self.create_remote_unknown |= match ack.dispatch_result() {
                        OperationDispatchResult::IngressRejected(reason) => {
                            !reason.proves_non_admission()
                        }
                        OperationDispatchResult::UnclassifiedRejection => true,
                        _ => false,
                    };
                    if !self.create_ownership_proven {
                        if self.create_remote_unknown {
                            // Stop replay, but keep observing the original Task.
                            self.close_creation();
                        } else {
                            self.enter_terminal();
                        }
                    }
                    return Err(crate::error::dispatch_rejection(
                        ack,
                        OperationKind::CreateTask,
                    ));
                };
                if !self.create_remote_unknown && !self.create_ownership_proven {
                    self.enter_terminal();
                } else {
                    self.close_creation();
                }
                Ok(CreateSettlement::FailedClosed(outcome))
            }
        }
    }

    /// Settles one update acknowledgement.
    pub fn on_update_ack(
        &mut self,
        ack: &OperationAcknowledgement,
    ) -> Result<UpdateSettlement, TaskExecutionError> {
        let id = ack.operation_id();
        let mut released = self
            .slot_mut(id)
            .and_then(Option::take)
            .filter(|r| r.awaiting_outcome)
            .ok_or(TaskExecutionError::UnknownOperation)?;
        released.awaiting_outcome = false;
        if ack.worker_outcome() == Some(OperationOutcome::OwnerFailed) {
            self.stand_down_after_owner_failure();
            return Ok(UpdateSettlement::FailedClosed(
                OperationOutcome::OwnerFailed,
            ));
        }
        let identity = released.request.identity();
        let obsolete_input =
            self.normal_stand_down && !is_destination_close(released.request.domain());
        if ack.is_applied() {
            let AckPayload::Update(receipt) = ack.payload() else {
                return Err(TaskExecutionError::MissingReceipt(
                    OperationKind::UpdateTask,
                ));
            };
            identity.verify_matches(receipt.identity())?;
            verify_task_domain_receipt(
                released.request.domain(),
                &released.expected_receipt,
                receipt.receipt(),
            )
            .map_err(|error| TaskExecutionError::DomainReceipt(error.to_string()))?;
            if let TaskDomainUpdate::CloseExchangeDestination { destinations } =
                released.request.domain()
            {
                self.domains.confirm_withdrawal(destinations);
            }
            return Ok(UpdateSettlement::Applied);
        }
        match coordinator_action(ack.kind(), ack.dispatch_result()) {
            CoordinatorAction::RetryExactRequest => {
                if obsolete_input {
                    return Ok(UpdateSettlement::DiscardedAfterNormalStandDown);
                }
                if matches!(self.state, RemoteTaskState::Terminal) {
                    // A terminal task owes nothing further, so an unknown
                    // outcome is abandoned rather than replayed at a task that
                    // can no longer apply it.
                    self.record_terminal_convergence();
                    return Ok(UpdateSettlement::ConvergedAfterTerminal);
                }
                if is_destination_close(released.request.domain()) {
                    self.released_control = Some(released)
                } else {
                    self.released_ordinary = Some(released)
                }
                return Ok(UpdateSettlement::RetryExactRequest);
            }
            CoordinatorAction::StopSendingAndReconcile | CoordinatorAction::Settled => {
                self.record_terminal_convergence();
                if obsolete_input {
                    return Ok(UpdateSettlement::DiscardedAfterNormalStandDown);
                }
                if !matches!(self.state, RemoteTaskState::Terminal) {
                    self.await_terminal_status();
                    return Ok(UpdateSettlement::AwaitingTerminalStatus);
                }
                return Ok(UpdateSettlement::ConvergedAfterTerminal);
            }
            CoordinatorAction::FailOperationClosed
            | CoordinatorAction::FailAttempt
            | CoordinatorAction::RetryAfterProgress => {}
        }
        let Some(outcome) = ack.worker_outcome() else {
            // An ingress refusal says nothing about the already accepted
            // task's terminal state. Failure cleanup must still stop it.
            return Err(crate::error::dispatch_rejection(
                ack,
                OperationKind::UpdateTask,
            ));
        };
        if outcome != OperationOutcome::ReplyCapacityExceeded {
            self.enter_terminal();
        }
        Ok(UpdateSettlement::FailedClosed(outcome))
    }

    pub(crate) fn update_request_matches(&self, operation: TaskOperationId) -> bool {
        self.released().any(|r| r.operation_id == operation)
    }

    pub(crate) fn resume_update_receipt(&mut self, operation: TaskOperationId) {
        let row = self
            .slot_mut(operation)
            .and_then(Option::as_mut)
            .expect("original unresolved update");
        row.awaiting_outcome = true;
    }

    /// Settles one cancel acknowledgement.
    ///
    /// A cancel is a request to stand down, not a terminal fact: the terminal
    /// state still arrives as a published status.
    pub fn on_cancel_ack(
        &mut self,
        ack: &OperationAcknowledgement,
    ) -> Result<(), TaskExecutionError> {
        let (request, _) = self
            .cancel
            .awaiting(ack.operation_id())
            .ok_or(TaskExecutionError::UnknownOperation)?;
        if matches!(ack.dispatch_result(), OperationDispatchResult::IngressRejected(reason) if reason.is_busy())
        {
            // Keep the exact outstanding cancel while Dispatch backs off.
            return Ok(());
        }
        self.cancel = if ack.dispatch_result() == OperationDispatchResult::TransportUnknown {
            CancelProgress::Replay(request)
        } else {
            CancelProgress::Settled
        };
        let outcome = ack.worker_outcome();
        if matches!(
            outcome,
            Some(OperationOutcome::OwnerFailed | OperationOutcome::ReplyCapacityExceeded)
        ) {
            if outcome == Some(OperationOutcome::OwnerFailed) {
                self.stand_down_after_owner_failure();
            }
            return Err(TaskExecutionError::OperationFailed {
                task: Some(self.identity),
                create_rejected_without_custody: false,
                node_execution: self.node_execution,
                operation_id: ack.operation_id(),
                kind: OperationKind::CancelTask,
                rejection: ack
                    .worker_header()
                    .expect("known failure is a checked Worker verdict"),
            });
        }
        if ack.worker_outcome().is_none()
            && ack.dispatch_result() != OperationDispatchResult::TransportUnknown
        {
            return Err(crate::error::dispatch_rejection(
                ack,
                OperationKind::CancelTask,
            ));
        }
        Ok(())
    }

    pub(crate) fn note_split_release(
        &mut self,
        node: novarocks_execution_types::PlanNodeId,
        offer: novarocks_execution_types::SplitOffer,
    ) {
        self.domains.note_release(node, offer);
    }

    /// Applies one published status snapshot.
    pub fn observe_status(
        &mut self,
        observed: &TaskStatus,
    ) -> Result<StatusObservation, TaskExecutionError> {
        if self.fenced_out {
            return Err(TaskExecutionError::DomainReceipt(format!(
                "status contradicts the proven non-delivery for task {}",
                self.identity
            )));
        }
        let observation = classify_observation(self.identity, self.status.as_ref(), observed);
        match observation {
            StatusObservation::Accept => {
                if !self.domains.accepts_snapshot(observed) {
                    return Err(TaskExecutionError::DomainReceipt(format!(
                        "split progress differs from the bound nodes or released sequences of {}",
                        self.identity
                    )));
                }
                self.adopt_status(observed)?;
                Ok(StatusObservation::Accept)
            }
            StatusObservation::Idempotent | StatusObservation::Ignore => Ok(observation),
            fatal => Err(TaskExecutionError::Observation(fatal)),
        }
    }

    fn adopt_status(&mut self, observed: &TaskStatus) -> Result<(), TaskExecutionError> {
        // Transition legality is a statement about consecutive versions, so it
        // may only be asked of consecutive versions. A status is an immutable
        // versioned snapshot rather than an event. Catch-up delivers the
        // latest value for a changed Task, so this owner may observe several
        // versions at once without seeing the intervening states.
        //
        // Judging such a jump by the adjacent-transition table refuses it:
        // PLANNED to FINISHED is illegal between neighbours and unremarkable
        // across a gap. That refusal failed the whole query, so a dropped
        // status stream -- a recoverable observation problem by construction --
        // became a lost query.
        //
        // What is deliberately still enforced across a gap: a terminal state
        // never becomes anything else, which the observed-transition
        // classifier reports separately from `Illegal`, and the terminal
        // content agreement the final-info acceptance checks. Neither depends
        // on adjacency.
        let adjacent = self
            .status
            .as_ref()
            .and_then(|held| held.version().next())
            .is_some_and(|next| next == observed.version());
        if adjacent
            && let Some(held) = &self.status
            && matches!(
                classify_observed_task_transition(held.state(), observed.state()),
                ObservedTaskTransition::Illegal
            )
        {
            return Err(TaskExecutionError::IllegalTaskTransition {
                from: held.state(),
                to: observed.state(),
            });
        }
        let terminal = observed.is_terminal();
        self.status = Some(observed.clone());
        self.create_ownership_proven = true;
        self.settle_creation();
        if observed.installed() && !terminal && matches!(self.state, RemoteTaskState::Creating) {
            self.state = RemoteTaskState::Created;
        }
        if terminal {
            self.enter_terminal();
        } else if observed.termination().is_some() {
            self.await_terminal_status();
        }
        Ok(())
    }

    /// Stops business sends after owner failure without inventing terminal
    /// evidence. Existing published status and physical convergence remain
    /// owned by the status/node execution channels.
    fn stand_down_after_owner_failure(&mut self) {
        self.discard_creation_after_attempt_failure();
        if !self.is_terminal() {
            self.await_terminal_status();
        }
    }

    fn enter_terminal(&mut self) {
        for slot in [&mut self.released_control, &mut self.released_ordinary] {
            if slot.as_ref().is_some_and(|row| !row.awaiting_outcome) {
                *slot = None;
            }
        }
        self.state = RemoteTaskState::Terminal;
        self.awaiting_terminal_status = false;
        self.discard_pending(true);
        // A terminal task is never created again, so neither its seed nor its
        // frozen parts can be needed. A send already in flight keeps its own
        // handle until it settles.
        if !matches!(self.creation, CreationReplay::Settled) {
            self.close_creation();
        }
    }

    fn await_terminal_status(&mut self) {
        self.awaiting_terminal_status = true;
        self.discard_pending(true);
    }

    fn close_creation(&mut self) {
        self.retire_creation(CreationReplay::Closed);
    }
    fn settle_creation(&mut self) {
        self.retire_creation(CreationReplay::Settled);
    }
    fn retire_creation(&mut self, next: CreationReplay) {
        if let CreationReplay::Frozen(c) = std::mem::replace(&mut self.creation, next) {
            self.released_payloads.push(c.resource);
        }
    }
    pub(crate) fn take_released_payload(&mut self) -> Option<PayloadRef> {
        self.released_payloads.pop()
    }
    /// The caller charges one cleanup item before consuming this original ref.
    pub fn terminal_report(&self) -> Option<TaskTerminalReport> {
        if self.fenced_out || !matches!(self.state, RemoteTaskState::Terminal) {
            return None;
        }
        let status = self.status.as_ref();
        Some(TaskTerminalReport {
            identity: self.identity(),
            state: status.map_or(TaskState::Planned, TaskStatus::state),
            termination: status.and_then(|status| status.termination().cloned()),
            discarded_updates: self.discarded_updates,
        })
    }

    /// Whether this task's output responsibility is complete.
    pub fn output_released(&self) -> bool {
        self.status
            .as_ref()
            .is_some_and(|status| status.output().responsibility_complete())
    }
}

#[cfg(test)]
mod tests;
