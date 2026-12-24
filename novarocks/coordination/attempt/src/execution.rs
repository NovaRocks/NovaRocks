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

//! Per-Task protocol decisions and the exact graph's incremental demand indexes.
mod dynamic_feedback;
mod split;
mod subscription_request;
use crate::{
    conclusion::{LatchOutcome, TerminationLatch},
    effect::{OperationIntent, TaskDomainIntent},
    error::TaskExecutionError,
    graph::TaskGraph,
    ids::OperationIds,
    input::{
        ObservationEvent, ObservationFact as CoveredStatusStreamFact,
        OperationReply as OperationAcknowledgement, UpdateAdmission,
    },
    remote_node_execution::RemoteNodeExecution,
    remote_task::{CreateSettlement, RemoteTask, TaskTerminalReport, UpdateSettlement},
    stage::{EdgeOpenTracker, StageExecution},
    start::PayloadRef,
};
use novarocks_coordination_types::{
    AttemptRequestToken as AcceptedRootControlRequest, MonotonicInstant, StatusObservation,
};
use novarocks_execution_types::{
    CancelReason, NodeExecutionRef, OperationKind, OperationWaitCaps, StageId, TaskFinalCounters,
    TaskId, TaskIdentity, TaskOperationId, TaskState, TaskStatus, TerminationDetail,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
    sync::Arc,
    time::Duration,
};
struct CoveredStatusStreamEvent {
    source_revision: Option<u64>,
    fact: CoveredStatusStreamFact,
}

#[derive(Debug, Default)]
struct CoveredNodeExecutionObservation {
    required_tasks: usize,
    generation: u64,
    initial_complete: bool,
    entity_application_failed: bool,
    bookmark_sequence: u64,
    applied_prefix: u64,
    source_cut: u64,
    actual_stopped: BTreeMap<TaskIdentity, TaskFinalCounters>,
}
impl CoveredNodeExecutionObservation {
    fn begin_generation(&mut self, generation: u64) {
        if generation <= self.generation {
            return;
        }
        self.generation = generation;
        self.initial_complete = false;
        self.entity_application_failed = false;
        self.bookmark_sequence = 0;
        self.source_cut = 0;
    }
}
/// What applying intake changed.
#[derive(Debug, Default)]
pub struct StatusReport {
    pub accepted: usize,
    pub ignored: usize,
    pub terminal: Vec<TaskTerminalReport>,
    /// The status transport must be resubscribed with the per-task cursors.
    pub resubscribe: bool,
    /// The first success-seal request in the same intake order. Entries after
    /// it remain queued as residual status work.
    pub root_control: Option<AcceptedRootControlRequest>,
}
/// The task protocol of one query execution attempt.
#[derive(Debug)]
pub struct QueryTaskExecution {
    graph: TaskGraph,
    stages: BTreeMap<StageId, StageExecution>,
    stage_of_task: BTreeMap<TaskId, StageId>,
    remote_node_executions: BTreeMap<NodeExecutionRef, RemoteNodeExecution>,
    diagnostics: Option<crate::diagnostics::controller::DiagnosticCollector>,
    pub(crate) diagnostic_sources: crate::diagnostics::sources::DiagnosticSourcesState,
    edges: EdgeOpenTracker,
    now: MonotonicInstant,
    ids: OperationIds,
    covered_observation: BTreeMap<NodeExecutionRef, CoveredNodeExecutionObservation>,
    retired_observation_tasks: BTreeSet<TaskId>,
    strict_pending: BTreeSet<TaskIdentity>,
    tasks_by_node_execution: BTreeMap<NodeExecutionRef, Vec<TaskIdentity>>,
    split: split::SplitDeliveries,
    split_operation_limit: usize,
    split_update_wait: novarocks_execution_types::MaxWait,
    dynamic_feedback: dynamic_feedback::DynamicFeedback,
    status_reconciliations: BTreeSet<NodeExecutionRef>,
    normal_drain_requested: bool,
    normal_drain_started: bool,
    terminal_cleanup_started: bool,
    failure: TerminationLatch,
    accepted_protocol_revision: u64,
    // One ordinal per frozen Task, appended only on its first accepted terminal.
    // Diagnostic readers keep their own cursor; no idle graph scan is needed.
    accepted_protocol_dirty_tasks: BTreeSet<TaskId>,
    accepted_protocol_writer_evidence: BTreeMap<TaskId, Arc<TaskStatus>>,
    required_result_terminal_control_deadline: Option<MonotonicInstant>,
    /// Tasks whose output lost its last reader and still await that decision.
    unneeded: BTreeSet<TaskIdentity>,

    dirty: BTreeSet<TaskIdentity>,
    pub(crate) retired_timers: Vec<crate::remote_task::RetiredTimer>,
    counter_changes: Vec<TaskFinalCounters>,
}
impl QueryTaskExecution {
    pub(crate) fn new(
        graph: TaskGraph,
        now: MonotonicInstant,
        mut ids: OperationIds,
        wait_caps: OperationWaitCaps,
        split_source: Option<PayloadRef>,
        split_operation_limit: usize,
    ) -> Result<Self, TaskExecutionError> {
        let diagnostic_sources = crate::diagnostics::sources::DiagnosticSourcesState::new(
            graph.node_executions().copied(),
            split_source,
        );
        let edges = EdgeOpenTracker::from_graph(&graph);
        let mut exchange_destinations = BTreeMap::<
            TaskId,
            Vec<(novarocks_execution_types::ExchangeEdgeId, TaskIdentity)>,
        >::new();
        for edge in graph.edges() {
            for producer in edge.producers() {
                let destinations = exchange_destinations.entry(producer.task_id()).or_default();
                destinations.extend(
                    edge.destinations()
                        .iter()
                        .copied()
                        .map(|destination| (edge.edge_id(), destination)),
                );
            }
        }
        let mut remote_node_executions = BTreeMap::<NodeExecutionRef, RemoteNodeExecution>::new();
        let mut tasks_per_node_execution = BTreeMap::<NodeExecutionRef, usize>::new();
        let mut tasks_by_node_execution = BTreeMap::<NodeExecutionRef, Vec<TaskIdentity>>::new();
        for task in graph.tasks() {
            *tasks_per_node_execution
                .entry(task.node_execution())
                .or_default() += 1;
            tasks_by_node_execution
                .entry(task.node_execution())
                .or_default()
                .push(task.identity());
        }
        // Preserve the original stage/task traversal, including the first
        // membership contradiction and the mutations preceding that error.
        for tasks in tasks_by_node_execution.values_mut() {
            tasks.sort_unstable_by_key(|task| (task.stage_id(), task.task_id()));
        }
        for &node_execution in tasks_per_node_execution.keys() {
            remote_node_executions.insert(node_execution, RemoteNodeExecution::new(node_execution));
        }
        let (graph, seeds) = graph.into_seeds();
        let mut stage_tasks = BTreeMap::<StageId, BTreeMap<TaskId, RemoteTask>>::new();
        let mut stage_of_task = BTreeMap::<TaskId, StageId>::new();
        for (task_id, seed) in seeds {
            let node = graph
                .task(task_id)
                .ok_or_else(|| TaskExecutionError::Schedule(format!("task {task_id} is absent")))?;
            stage_of_task.insert(task_id, node.stage_id());
            stage_tasks.entry(node.stage_id()).or_default().insert(
                task_id,
                RemoteTask::new(
                    node,
                    seed,
                    wait_caps,
                    graph.outbound(node.identity()).to_vec(),
                    &mut ids,
                    exchange_destinations.remove(&task_id).unwrap_or_default(),
                )?,
            );
        }

        let mut stages = BTreeMap::<StageId, StageExecution>::new();
        for (stage_id, tasks) in stage_tasks {
            let node = graph.stage(stage_id).ok_or_else(|| {
                TaskExecutionError::Schedule(format!("stage {stage_id} is absent"))
            })?;
            stages.insert(stage_id, StageExecution::new(node.stage(), tasks)?);
        }

        let strict_pending = graph
            .tasks()
            .map(|task| task.identity())
            .filter(|&identity| edges.requires_drain(identity))
            .collect();
        let covered_observation = tasks_by_node_execution
            .iter()
            .map(|(&node_execution, tasks)| {
                (
                    node_execution,
                    CoveredNodeExecutionObservation {
                        required_tasks: tasks.len(),
                        ..Default::default()
                    },
                )
            })
            .collect();

        Ok(Self {
            graph,
            stages,
            stage_of_task,
            remote_node_executions,
            diagnostics: None,
            diagnostic_sources,
            edges,
            now,
            ids,
            covered_observation,
            retired_observation_tasks: BTreeSet::new(),
            strict_pending,
            tasks_by_node_execution,
            split: Default::default(),
            split_operation_limit,
            split_update_wait: wait_caps.for_kind(OperationKind::UpdateTask),
            dynamic_feedback: Default::default(),
            status_reconciliations: BTreeSet::new(),
            normal_drain_requested: false,
            normal_drain_started: false,
            terminal_cleanup_started: false,
            failure: TerminationLatch::open(),
            accepted_protocol_revision: 0,
            accepted_protocol_dirty_tasks: BTreeSet::new(),
            accepted_protocol_writer_evidence: BTreeMap::new(),
            required_result_terminal_control_deadline: None,
            unneeded: BTreeSet::new(),

            dirty: BTreeSet::new(),
            retired_timers: Vec::new(),
            counter_changes: Vec::new(),
        })
    }

    pub const fn graph(&self) -> &TaskGraph {
        &self.graph
    }

    pub(crate) fn set_now(&mut self, now: MonotonicInstant) -> Result<(), TaskExecutionError> {
        if now < self.now {
            return Err(TaskExecutionError::Schedule(
                "attempt time regressed".into(),
            ));
        }
        self.now = now;
        Ok(())
    }
    pub(crate) fn issue_operation_id(&mut self) -> TaskOperationId {
        self.ids.issue()
    }

    pub fn stage(&self, stage_id: StageId) -> Option<&StageExecution> {
        self.stages.get(&stage_id)
    }

    pub fn remote_node_execution(
        &self,
        node_execution: NodeExecutionRef,
    ) -> Option<&RemoteNodeExecution> {
        self.remote_node_executions.get(&node_execution)
    }

    /// Takes node executions whose task-operation acknowledgement requires an
    /// immediate resubscription from the applied bookmark.
    pub fn take_status_reconciliations(&mut self) -> BTreeSet<NodeExecutionRef> {
        std::mem::take(&mut self.status_reconciliations)
    }

    pub(crate) const fn accepted_protocol_revision(&self) -> u64 {
        self.accepted_protocol_revision
    }

    pub(crate) fn accepted_protocol_task_changes(&self) -> &BTreeSet<TaskId> {
        &self.accepted_protocol_dirty_tasks
    }

    /// Transfer this original dirty root at the publication point. The Core
    /// must hold its primary-input barrier until the batch is actually applied.
    /// No second Task snapshot store is created by this transfer.
    pub(crate) fn take_accepted_protocol_task_changes(&mut self) -> BTreeSet<TaskId> {
        std::mem::take(&mut self.accepted_protocol_dirty_tasks)
    }

    pub(crate) fn accepted_task_counters(
        &self,
        identity: TaskIdentity,
    ) -> Option<TaskFinalCounters> {
        let node_execution = self.task_by_identity_ref(identity)?.node_execution();
        self.covered_observation
            .get(&node_execution)?
            .actual_stopped
            .get(&identity)
            .copied()
    }

    pub(crate) fn accepted_protocol_writer_witness(
        &self,
        task: TaskId,
    ) -> Option<&Arc<TaskStatus>> {
        self.accepted_protocol_writer_evidence.get(&task)
    }

    fn note_accepted_protocol_task(
        &mut self,
        identity: TaskIdentity,
    ) -> Result<(), TaskExecutionError> {
        let task_id = identity.task_id();
        let advertised = self
            .task(task_id)
            .and_then(RemoteTask::status)
            .and_then(TaskStatus::dynamic_filters)
            .map(|advertisement| advertisement.version());
        self.note_dynamic_advertisement(identity, advertised);
        self.note_split_snapshot(identity);
        if !self
            .accepted_protocol_writer_evidence
            .contains_key(&task_id)
            && let Some(status) = self
                .task(task_id)
                .and_then(RemoteTask::status)
                .filter(|status| status.writer().is_some())
        {
            // One original accepted writer witness per frozen Task. A later
            // coalesced status cannot erase the undeclared-writer evidence.
            let witness = Arc::new(status.clone());
            self.accepted_protocol_writer_evidence
                .insert(task_id, witness);
        }
        self.note_accepted_protocol_observation(identity)
    }

    fn note_accepted_protocol_observation(
        &mut self,
        identity: TaskIdentity,
    ) -> Result<(), TaskExecutionError> {
        self.accepted_protocol_dirty_tasks
            .insert(identity.task_id());
        self.note_accepted_protocol_change()
    }

    fn note_accepted_protocol_change(&mut self) -> Result<(), TaskExecutionError> {
        self.accepted_protocol_revision = self
            .accepted_protocol_revision
            .checked_add(1)
            .ok_or_else(|| {
                TaskExecutionError::Schedule(
                    "accepted protocol owner revision exhausted".to_owned(),
                )
            })?;
        Ok(())
    }

    fn latch_accepted_task_failure(
        &mut self,
        identity: TaskIdentity,
        detail: TerminationDetail,
    ) -> Result<(), TaskExecutionError> {
        match self.failure.latch(identity, detail) {
            LatchOutcome::Won | LatchOutcome::Refined(_) => self.note_accepted_protocol_change(),
            LatchOutcome::Lost(_) => Ok(()),
        }
    }

    pub fn task(&self, task_id: TaskId) -> Option<&RemoteTask> {
        self.stage_of_task
            .get(&task_id)
            .and_then(|stage_id| self.stages.get(stage_id))
            .and_then(|stage| stage.task(task_id))
    }

    pub(crate) fn require_all_task_terminals(&mut self) {
        self.strict_pending
            .extend(self.graph.tasks().map(|task| task.identity()));
    }

    pub(crate) fn begin_normal_drain(&mut self) {
        self.normal_drain_requested = true;
        self.try_begin_normal_drain();
    }

    pub(crate) fn normal_drain_started(&self) -> bool {
        self.normal_drain_started
    }

    pub(crate) fn root_seal_facts(
        &self,
        current_turn_failed: bool,
    ) -> crate::root_control::SealFacts {
        use crate::root_control::{FailureReadiness, RootCompletion, SealFacts};
        let root = self.graph.root_identity();
        let status = self.task_by_identity_ref(root).and_then(RemoteTask::status);
        let root = match status {
            Some(status) if status.identity() == root && status.state() == TaskState::Finished => {
                RootCompletion::ExactFinished
            }
            Some(status) if status.is_terminal() => RootCompletion::TerminalWithoutSuccess,
            _ => RootCompletion::Pending,
        };
        let failure = match self.failure_cause() {
            None => FailureReadiness::Empty,
            Some(cause) if cause.is_derived() => FailureReadiness::DerivedPending,
            Some(_) => FailureReadiness::Authoritative,
        };
        SealFacts {
            root,
            failure,
            current_turn_failed,
            terminal_control_required: self.result_terminal_control_required(),
            normal_drain_can_start: !self.terminal_cleanup_started
                && failure == FailureReadiness::Empty
                && !current_turn_failed
                && self.strict_pending.is_empty(),
        }
    }
    pub(crate) fn try_begin_normal_drain(&mut self) {
        if !self.normal_drain_requested
            || self.normal_drain_started
            || self.terminal_cleanup_started
            || self.failure_cause().is_some()
            || !self.strict_pending.is_empty()
        {
            return;
        }
        // At the whole-graph cut the Root has released its result and
        // strict consumers have reached their terminals.
        // Demand-driven tails no longer have to reach a physical terminal.
        self.normal_drain_started = true;
    }
    pub(crate) fn begin_terminal_cleanup(&mut self) {
        self.terminal_cleanup_started = true;
    }
    pub(crate) fn task_by_identity(&mut self, identity: TaskIdentity) -> Option<&mut RemoteTask> {
        let (stage, id) = self.locate(identity)?;
        self.stages.get_mut(&stage)?.task_mut(id)
    }
    pub(crate) fn remote_node_execution_mut(
        &mut self,
        p: NodeExecutionRef,
    ) -> Option<&mut RemoteNodeExecution> {
        self.remote_node_executions.get_mut(&p)
    }
    pub(crate) fn tasks_for_node_execution(&self, p: NodeExecutionRef) -> &[TaskIdentity] {
        &self.tasks_by_node_execution[&p]
    }
    pub(crate) fn take_counter_changes(&mut self) -> Vec<TaskFinalCounters> {
        std::mem::take(&mut self.counter_changes)
    }
    pub(crate) fn withdrawn_nodes(&self) -> BTreeSet<NodeExecutionRef> {
        self.dirty
            .iter()
            .filter_map(|&identity| {
                let task = self.task_by_identity_ref(identity)?;
                let p = task.node_execution();
                (task.normally_stood_down()
                    && !self.requires_task_observation(p)
                    && !self.remote_node_executions[&p].acknowledged())
                .then_some(p)
            })
            .collect()
    }
    pub(crate) fn take_dirty(&mut self) -> BTreeSet<TaskIdentity> {
        std::mem::take(&mut self.dirty)
    }
    pub(crate) fn enqueue(
        &mut self,
        identity: TaskIdentity,
        domain: TaskDomainIntent,
    ) -> Result<(TaskOperationId, UpdateAdmission), TaskExecutionError> {
        let operation = self.ids.issue();
        let result = self
            .task_by_identity(identity)
            .ok_or(TaskExecutionError::UnknownOperation)?
            .enqueue_update(operation, domain)?;
        self.dirty.insert(identity);
        Ok((operation, result))
    }
    #[cfg(test)]
    pub(crate) fn next_intents(
        &mut self,
        identity: TaskIdentity,
    ) -> Result<Vec<OperationIntent>, TaskExecutionError> {
        let mut out = Vec::new();
        for (op, _) in self.priced_intents(identity, crate::test_support::test_budget())? {
            self.task_by_identity(identity).unwrap().mark_sent(&op);
            out.push(op);
        }
        Ok(out)
    }
    pub(crate) fn priced_intents(
        &mut self,
        identity: TaskIdentity,
        budget: crate::dispatch::TaskBatchLimits,
    ) -> Result<Vec<(OperationIntent, crate::start::OperationSize)>, TaskExecutionError> {
        let task = self
            .stages
            .get_mut(&identity.stage_id())
            .and_then(|s| s.task_mut(identity.task_id()))
            .ok_or(TaskExecutionError::UnknownOperation)?;
        let mut out = Vec::new();
        if task.normally_stood_down()
            && let Some(cancel) =
                task.cancel_intent(CancelReason::UpstreamNoLongerNeeded, &mut self.ids)
        {
            let OperationIntent::CancelTask(request) = &cancel else {
                unreachable!()
            };
            let price = (budget.price)(crate::dispatch::TaskOperationFields::Cancel(*request))?;
            out.push((cancel, price));
        }
        use crate::config::DispatchLane::{Control, Ordinary};
        for lane in [Control, Ordinary] {
            if let Some(intent) = task.release_update(lane, &self.edges, budget)? {
                out.push(intent)
            }
        }
        Ok(out)
    }

    /// Stop every Task whose output nobody reads any more. Stopping one closes
    /// its own inputs, so the whole upstream chain settles in this call.
    pub(crate) fn propagate_demand(&mut self) -> Result<(), TaskExecutionError> {
        while let Some(task) = self.unneeded.pop_first() {
            if !self.edges.requires_drain(task) {
                self.stand_down_task_normally(task)?;
            }
        }
        Ok(())
    }
    fn edge_unneeded(&self, edge: novarocks_execution_types::ExchangeEdgeId) -> bool {
        self.graph.edge(edge).is_some_and(|definition| {
            self.edges.closed_destinations(edge) == definition.destinations().len()
        })
    }
    /// Whether every destination of every outbound edge has closed. A Task
    /// without an outbound edge, such as the Root, always stays needed.
    fn output_unneeded(&self, task: TaskIdentity) -> bool {
        let outbound = self.graph.outbound(task);
        !outbound.is_empty() && outbound.iter().all(|&edge| self.edge_unneeded(edge))
    }
    pub(crate) fn stand_down_task_normally(
        &mut self,
        identity: TaskIdentity,
    ) -> Result<(), TaskExecutionError> {
        let task = self
            .task_by_identity_ref(identity)
            .ok_or(TaskExecutionError::UnknownOperation)?;
        // A locally fenced, never-created Task cannot supply a required
        // terminal. Preserve its original creation until the Worker owns it.
        if task.normally_stood_down()
            || (self.strict_pending.contains(&identity) && !task.create_ownership_proven())
            || (self.edges.requires_drain(identity) && !task.is_terminal())
        {
            return Ok(());
        }
        if task
            .status()
            .and_then(TaskStatus::termination)
            .is_none_or(TerminationDetail::is_success_compatible)
        {
            self.close_destination_normally(identity)?;
        }
        let task = self
            .task_by_identity(identity)
            .ok_or(TaskExecutionError::UnknownOperation)?;
        let rejected = task.create_rejected();
        task.begin_normal_stand_down();
        let changed = task.create_rejected() != rejected;
        if changed {
            self.note_accepted_protocol_observation(identity)?;
        }
        self.settle_task_drain(identity.stage_id(), identity.task_id());
        Ok(())
    }
    pub(crate) fn retire_unneeded_creation(
        &mut self,
        task: TaskIdentity,
    ) -> Result<(), TaskExecutionError> {
        if self
            .task_by_identity(task)
            .ok_or(TaskExecutionError::UnknownOperation)?
            .retire_unneeded_creation()
        {
            self.note_accepted_protocol_observation(task)?;
            self.settle_task_drain(task.stage_id(), task.task_id());
        }
        Ok(())
    }

    fn close_destination_normally(
        &mut self,
        destination: TaskIdentity,
    ) -> Result<(), TaskExecutionError> {
        use crate::stage::derivation::{DerivedEdgeEffect, destination as resolve};
        let effects = resolve(&mut self.edges, destination, true);
        for effect in &effects {
            // Only the last reader of an edge can end the need for a producer.
            if let DerivedEdgeEffect::Close { edge, producer, .. } = *effect
                && self.edge_unneeded(edge)
                && self.output_unneeded(producer)
            {
                self.unneeded.insert(producer);
            }
        }
        self.apply_edges(effects)
    }
    fn open_ready_edges(&mut self, destination: TaskIdentity) -> Result<(), TaskExecutionError> {
        self.dirty.extend(self.edges.waiting_producers(destination));
        let effects = crate::stage::derivation::destination(&mut self.edges, destination, false);
        self.apply_edges(effects)
    }
    fn apply_edges(
        &mut self,
        effects: Vec<crate::stage::derivation::DerivedEdgeEffect>,
    ) -> Result<(), TaskExecutionError> {
        use crate::stage::derivation::DerivedEdgeEffect::*;
        for effect in effects {
            let producer = effect.producer();
            let update = match effect {
                Close {
                    edge, destination, ..
                } => TaskDomainIntent::CloseExchangeDestination {
                    destinations: vec![(edge, destination)],
                },
                Open { edge, .. } => TaskDomainIntent::OpenExchangeEdges { edges: vec![edge] },
            };
            self.enqueue(producer, update)?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn acknowledge_task_reply(
        &mut self,
        stage_id: StageId,
        task_id: TaskId,
        ack: &OperationAcknowledgement,
    ) -> Result<(), TaskExecutionError> {
        self.acknowledge_send_member(stage_id, task_id, ack, false)
    }

    pub(crate) fn acknowledge_send_member(
        &mut self,
        stage_id: StageId,
        task_id: TaskId,
        ack: &OperationAcknowledgement,
        early_abort_header_rejected: bool,
    ) -> Result<(), TaskExecutionError> {
        let result =
            self.acknowledge_task_inner(stage_id, task_id, ack, early_abort_header_rejected);
        if ack.kind() == OperationKind::UpdateTask {
            // A terminal can overtake its final split reply. The checked
            // reply consumes the released update, so settle its delivery
            // before drain treats the empty update slot as withdrawn demand.
            self.note_split_reply(ack, result.as_ref().err());
        }
        // Local FailedClosed can become terminal without a TaskStatus or Task
        // failure latch. Count it even on Err before the outer failure policy
        // selects its original cause or a sealed result's residual cleanup.
        self.settle_task_drain(stage_id, task_id);
        result
    }

    fn acknowledge_task_inner(
        &mut self,
        stage_id: StageId,
        task_id: TaskId,
        ack: &OperationAcknowledgement,
        early_abort_header_rejected: bool,
    ) -> Result<(), TaskExecutionError> {
        let stage = self
            .stages
            .get_mut(&stage_id)
            .ok_or(TaskExecutionError::UnknownOperation)?;
        let task = stage
            .task_mut(task_id)
            .ok_or(TaskExecutionError::UnknownOperation)?;
        let node_execution = task.node_execution();
        let identity = task.identity();
        match ack.kind() {
            OperationKind::CreateTask => {
                let node_execution = task.node_execution();
                let was_owned = task.create_ownership_proven();
                let was_rejected = task.create_rejected();
                let previous_status = task.status().map(TaskStatus::version);
                let result = task.on_create_ack(ack);
                let became_owned = !was_owned && task.create_ownership_proven();
                let create_rejected_without_custody = task.create_rejected();
                let became_rejected = !was_rejected && create_rejected_without_custody;
                let accepted_status_changed =
                    previous_status != task.status().map(TaskStatus::version);
                if !matches!(result, Ok(CreateSettlement::Created)) {
                    if became_owned || became_rejected {
                        self.note_accepted_protocol_observation(identity)?;
                    }
                    let settlement = result?;
                    // Only the rejection caused by this send's own rejected
                    // header is expected. The Task already applied its verdict.
                    if early_abort_header_rejected && matches!(settlement,CreateSettlement::FailedClosed(novarocks_execution_types::OperationOutcome::NodeExecutionNotEstablished)){
                        return Ok(());
                    }
                    if let CreateSettlement::FailedClosed(_) = settlement {
                        return Err(TaskExecutionError::OperationFailed {
                            task: Some(identity),
                            create_rejected_without_custody,
                            node_execution,
                            operation_id: ack.operation_id(),
                            kind: OperationKind::CreateTask,
                            rejection: ack
                                .worker_header()
                                .expect("a checked Worker verdict has its original branch"),
                        });
                    }
                    // A genuinely unknown outcome leaves the identical request
                    // to be handed out again by the next pump.
                    return Ok(());
                }
                // An applied Create ACK can adopt its original TaskStatus;
                // this path does not contribute to StatusReport.accepted.
                if accepted_status_changed {
                    self.note_accepted_protocol_task(identity)?;
                } else if became_owned {
                    self.note_accepted_protocol_observation(identity)?;
                }
                self.reconcile_destination_input(identity)?;
                self.settle_task_drain(stage_id, task_id);
                self.accept_task_failure(identity)?;
                Ok(())
            }
            OperationKind::UpdateTask => match task.on_update_ack(ack)? {
                UpdateSettlement::FailedClosed(_) => Err(TaskExecutionError::OperationFailed {
                    task: Some(identity),
                    create_rejected_without_custody: false,
                    node_execution,
                    operation_id: ack.operation_id(),
                    kind: OperationKind::UpdateTask,
                    rejection: ack
                        .worker_header()
                        .expect("a checked Worker verdict has its original branch"),
                }),
                UpdateSettlement::AwaitingTerminalStatus => {
                    self.status_reconciliations.insert(node_execution);
                    Ok(())
                }
                _ => Ok(()),
            },
            OperationKind::CancelTask => task.on_cancel_ack(ack),
            kind => Err(TaskExecutionError::MissingReceipt(kind)),
        }
    }

    pub(crate) fn bind_diagnostic_collector(
        &mut self,
        diagnostics: crate::diagnostics::controller::DiagnosticCollector,
    ) {
        self.diagnostics = Some(diagnostics);
    }

    pub(crate) fn diagnostics(&self) -> &crate::diagnostics::controller::DiagnosticCollector {
        self.diagnostics
            .as_ref()
            .expect("registered original diagnostic collector")
    }

    pub(crate) fn with_diagnostics<T>(
        &mut self,
        apply: impl FnOnce(
            &mut crate::diagnostics::controller::DiagnosticCollector,
            &crate::diagnostics::sources::DiagnosticSourcesState,
        ) -> T,
    ) -> T {
        apply(
            self.diagnostics
                .as_mut()
                .expect("registered original diagnostic collector"),
            &self.diagnostic_sources,
        )
    }

    pub(crate) fn observe_split_diagnostic(
        &mut self,
        source: PayloadRef,
        observation: crate::publication::SplitDiagnosticObservation,
    ) -> Result<(), TaskExecutionError> {
        self.diagnostic_sources.observe_split(source, observation)
    }
    fn reconcile_destination_input(
        &mut self,
        destination: TaskIdentity,
    ) -> Result<(), TaskExecutionError> {
        if self.normal_drain_started || self.terminal_cleanup_started {
            return Ok(());
        }
        let task = self
            .task_by_identity_ref(destination)
            .ok_or(TaskExecutionError::UnknownOperation)?;
        if !task.installed() {
            return Ok(());
        }
        if let Some(status) = task.status()
            && status.is_terminal()
        {
            if status
                .termination()
                .is_none_or(|detail| detail.is_success_compatible())
            {
                self.close_destination_normally(destination)?;
                // Strict edges ignored the demand withdrawal above. This
                // installed Task still supplies their real opening fact.
                self.open_ready_edges(destination)?;
            }
        } else {
            self.open_ready_edges(destination)?;
        }
        Ok(())
    }

    pub(crate) fn next_covered_generation(
        &self,
        p: NodeExecutionRef,
    ) -> Result<NonZeroU64, TaskExecutionError> {
        self.covered_observation[&p]
            .generation
            .checked_add(1)
            .and_then(NonZeroU64::new)
            .ok_or(TaskExecutionError::UnknownOperation)
    }
    pub(crate) fn requires_task_observation(&self, node_execution: NodeExecutionRef) -> bool {
        self.covered_observation
            .get(&node_execution)
            .is_some_and(|observation| observation.required_tasks != 0)
    }
    /// Entity facts can enter this owner only after the current/old generation's
    /// immutable opening witness has passed the subscription policy. The
    /// value moves here without cloning its decoded frame on the poller.
    pub(crate) fn apply_covered_observation(
        &mut self,
        accepted: crate::observation::controller::AcceptedObservation,
    ) -> Result<StatusReport, TaskExecutionError> {
        let observation = accepted.into_observation();
        let ObservationEvent::Fact {
            source_revision,
            fact,
        } = observation.event
        else {
            return Err(TaskExecutionError::Schedule(
                "subscription policy admitted a non-entity observation".into(),
            ));
        };
        let mut report = StatusReport::default();
        self.apply_covered_frame(
            observation.node_execution,
            observation.generation.get(),
            CoveredStatusStreamEvent {
                source_revision,
                fact,
            },
            &mut report,
        )?;
        Ok(report)
    }

    fn apply_covered_frame(
        &mut self,
        node_execution: NodeExecutionRef,
        generation: u64,
        event: CoveredStatusStreamEvent,
        report: &mut StatusReport,
    ) -> Result<(), TaskExecutionError> {
        let entity = !matches!(
            event.fact,
            CoveredStatusStreamFact::CatchUpComplete { .. }
                | CoveredStatusStreamFact::Bookmark { .. }
        );
        let result = self.apply_covered_frame_inner(node_execution, generation, event, report);
        if entity
            && result.is_err()
            && let Some(state) = self.covered_observation.get_mut(&node_execution)
            && state.generation == generation
        {
            state.entity_application_failed = true;
        }
        result
    }

    fn apply_covered_frame_inner(
        &mut self,
        node_execution: NodeExecutionRef,
        generation: u64,
        event: CoveredStatusStreamEvent,
        report: &mut StatusReport,
    ) -> Result<(), TaskExecutionError> {
        if generation == 0 {
            return Err(TaskExecutionError::Schedule(
                "covered observation generation must be nonzero".to_owned(),
            ));
        }
        let state = self
            .covered_observation
            .get_mut(&node_execution)
            .ok_or(TaskExecutionError::UnknownOperation)?;
        if generation != state.generation {
            report.ignored += 1;
            return Ok(());
        }
        let current_generation = generation == state.generation;
        if current_generation && event.source_revision.is_some() && !state.initial_complete {
            return Err(TaskExecutionError::Schedule(
                "live covered observation preceded its catch-up boundary".to_owned(),
            ));
        }
        if current_generation
            && state.initial_complete
            && event.source_revision.is_none()
            && !matches!(
                &event.fact,
                CoveredStatusStreamFact::CatchUpComplete { .. }
                    | CoveredStatusStreamFact::Bookmark { .. }
            )
        {
            return Err(TaskExecutionError::Schedule(
                "catch-up fact followed the completed covered boundary".to_owned(),
            ));
        }
        match event.fact {
            CoveredStatusStreamFact::Status(status) => {
                let identity = status.identity();
                self.verify_covered_task(node_execution, identity)?;
                self.apply_published(&status, report)?;
            }
            CoveredStatusStreamFact::FinalCounters(receipt) => {
                self.verify_covered_task(node_execution, receipt.identity())?;
                let state = self.covered_observation.get_mut(&node_execution).unwrap();
                if let Some(previous) = state.actual_stopped.get(&receipt.identity()) {
                    if previous != &receipt {
                        return Err(TaskExecutionError::Schedule(
                            "Task actual-stopped receipt changed after application".to_owned(),
                        ));
                    }
                } else {
                    state.actual_stopped.insert(receipt.identity(), receipt);
                    self.counter_changes.push(receipt);
                    self.note_accepted_protocol_observation(receipt.identity())?;
                    if let Some(diagnostics) = &mut self.diagnostics {
                        diagnostics.observe_actual_stop(receipt)?;
                    }
                }
                report.ignored += 1;
            }
            CoveredStatusStreamFact::CatchUpComplete {
                generation: marker_generation,
                initial_cut,
            } => {
                if marker_generation != generation {
                    return Err(TaskExecutionError::Schedule(
                        "catch-up boundary names another stream generation".to_owned(),
                    ));
                }
                if current_generation {
                    let state = self.covered_observation.get_mut(&node_execution).unwrap();
                    if state.initial_complete {
                        return Err(TaskExecutionError::Schedule(
                            "covered catch-up boundary repeated".to_owned(),
                        ));
                    }
                    if initial_cut < state.applied_prefix {
                        return Err(TaskExecutionError::Schedule(
                            "covered catch-up cut preceded its resume revision".to_owned(),
                        ));
                    }
                    state.initial_complete = true;
                    state.source_cut = state.source_cut.max(initial_cut);
                }
                report.ignored += 1;
            }
            CoveredStatusStreamFact::Bookmark {
                generation: marker_generation,
                sequence,
                covered_prefix,
                source_cut,
            } => {
                if marker_generation != generation {
                    return Err(TaskExecutionError::Schedule(
                        "bookmark names another stream generation".to_owned(),
                    ));
                }
                if current_generation {
                    let state = self.covered_observation.get_mut(&node_execution).unwrap();
                    if sequence <= state.bookmark_sequence {
                        report.ignored += 1;
                        return Ok(());
                    }
                    if covered_prefix > source_cut
                        || source_cut < state.source_cut
                        || covered_prefix < state.applied_prefix
                        || (!state.initial_complete && covered_prefix != state.applied_prefix)
                    {
                        return Err(TaskExecutionError::Schedule(
                            "covered bookmark regressed or crossed an unfinished catch-up"
                                .to_owned(),
                        ));
                    }
                    state.bookmark_sequence = sequence;
                    state.source_cut = source_cut;
                    if !state.entity_application_failed {
                        state.applied_prefix = covered_prefix;
                    }
                }
                report.ignored += 1;
            }
        }
        Ok(())
    }

    fn verify_covered_task(
        &self,
        node_execution: NodeExecutionRef,
        identity: TaskIdentity,
    ) -> Result<(), TaskExecutionError> {
        identity
            .verify_node_execution(node_execution)
            .map_err(TaskExecutionError::Identity)?;
        self.locate(identity)
            .ok_or(TaskExecutionError::UnknownOperation)?;
        Ok(())
    }

    fn apply_published(
        &mut self,
        status: &TaskStatus,
        report: &mut StatusReport,
    ) -> Result<(), TaskExecutionError> {
        let identity = status.identity();
        let result = self.apply_published_inner(status, report);
        if self.locate(identity).is_some() {
            self.settle_task_drain(identity.stage_id(), identity.task_id());
        }
        result
    }

    fn apply_published_inner(
        &mut self,
        status: &TaskStatus,
        report: &mut StatusReport,
    ) -> Result<(), TaskExecutionError> {
        let identity = status.identity();
        let Some((stage_id, task_id)) = self.locate(identity) else {
            return Err(TaskExecutionError::UnknownOperation);
        };
        let stage = self
            .stages
            .get_mut(&stage_id)
            .expect("the stage was just located");
        let task = stage.task_mut(task_id).expect("the task was just located");
        let accepted = match task.observe_status(status)? {
            StatusObservation::Accept => {
                report.accepted += 1;
                true
            }
            _ => {
                report.ignored += 1;
                false
            }
        };
        let installed = task.installed();
        let terminal = task.terminal_report();
        if accepted {
            self.note_accepted_protocol_task(identity)?;
        }
        if let Some(terminal) = terminal {
            if let Some(detail) = &terminal.termination
                && !detail.is_success_compatible()
            {
                self.latch_accepted_task_failure(identity, detail.clone())?;
            }
            report.terminal.push(terminal);
        }
        if installed {
            self.reconcile_destination_input(identity)?;
        }
        self.settle_task_drain(stage_id, task_id);
        self.accept_task_failure(identity)?;
        Ok(())
    }

    fn accept_task_failure(&mut self, identity: TaskIdentity) -> Result<(), TaskExecutionError> {
        let detail = self
            .task_by_identity_ref(identity)
            .and_then(|task| task.status())
            .and_then(|status| status.termination())
            .filter(|detail| !detail.is_success_compatible())
            .cloned();
        if let Some(detail) = detail {
            self.latch_accepted_task_failure(identity, detail)?;
            // Freeze normal admission in the fact's own serial turn. Returning
            // W cannot authorize another Create after the attempt has failed.
            self.begin_terminal_cleanup();
        }
        Ok(())
    }

    /// Publishes one task's drain facts to its node execution owner, once each.
    fn settle_task_drain(&mut self, stage_id: StageId, task_id: TaskId) {
        if let Some(row) = self
            .stages
            .get_mut(&stage_id)
            .and_then(|s| s.task_mut(task_id))
        {
            self.retired_timers.extend(row.take_retired());
        }
        let Some(stage) = self.stages.get(&stage_id) else {
            return;
        };
        let Some(task) = stage.task(task_id) else {
            return;
        };

        let identity = task.identity();
        self.dirty.insert(identity);
        if task.is_terminal()
            && task
                .status()
                .is_some_and(TaskStatus::is_success_compatible_terminal)
        {
            self.strict_pending.remove(&identity);
        }
        // Demand withdrawal can stop data production while the result
        // consumer still needs the original success-compatible terminal.
        if (task.is_terminal()
            || (task.normally_stood_down() && !self.strict_pending.contains(&identity)))
            && self.retired_observation_tasks.insert(task_id)
        {
            let row = self
                .covered_observation
                .get_mut(&task.node_execution())
                .expect("original node execution");
            row.required_tasks -= 1;
        }
        if (task.is_terminal() || task.normally_stood_down())
            && let Some(operation) = self.split_operation_for(identity)
        {
            self.finish_stopped_split(operation);
        }
        self.reconsider_after_custody(identity);
    }

    /// A Task that still owes its terminal waits for the Worker to own it
    /// before it can stop. That proof can arrive after its last reader left.
    fn reconsider_after_custody(&mut self, identity: TaskIdentity) {
        if self.strict_pending.contains(&identity)
            && self
                .task_by_identity_ref(identity)
                .is_some_and(|task| task.create_ownership_proven() && !task.normally_stood_down())
            && self.output_unneeded(identity)
        {
            self.unneeded.insert(identity);
        }
    }

    pub(crate) fn require_result_terminal_control(
        &mut self,
        root: TaskIdentity,
    ) -> Result<(), TaskExecutionError> {
        if root != self.graph.root_identity() {
            return Err(TaskExecutionError::UnknownOperation);
        }
        let deadline = self.now.saturating_add(Duration::from_secs(30));
        self.required_result_terminal_control_deadline
            .get_or_insert(deadline);
        Ok(())
    }

    pub(crate) fn result_terminal_control_required(&self) -> bool {
        self.required_result_terminal_control_deadline.is_some()
    }

    pub(crate) fn result_terminal_control_recovery_deadline(&self) -> Option<MonotonicInstant> {
        self.required_result_terminal_control_deadline
            .filter(|_| self.failure.cause().is_none_or(|cause| cause.is_derived()))
    }

    pub fn failure_cause(&self) -> Option<&TerminationDetail> {
        self.failure.cause()
    }

    pub(crate) fn selected_task_failure(
        &self,
    ) -> Option<&novarocks_coordination_types::SelectedTaskTermination> {
        self.failure.selected()
    }

    fn locate(&self, identity: TaskIdentity) -> Option<(StageId, TaskId)> {
        let stage_id = *self.stage_of_task.get(&identity.task_id())?;
        if stage_id != identity.stage_id() {
            return None;
        }
        let stage = self.stages.get(&stage_id)?;
        let task = stage.task(identity.task_id())?;
        task.identity().verify_matches(identity).ok()?;
        Some((stage_id, identity.task_id()))
    }

    fn task_by_identity_ref(&self, identity: TaskIdentity) -> Option<&RemoteTask> {
        let (stage_id, task_id) = self.locate(identity)?;
        self.stages.get(&stage_id)?.task(task_id)
    }
}

#[cfg(test)]
mod tests;
