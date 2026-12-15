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

//! One activation's bounded, coalesced accepted Task-protocol projection.

use super::completion::{WriteCompletionTracker, WriteVerdict};
use super::error::TaskExecutionError;
use super::graph::TaskGraph;
use novarocks_coordination_types::{AttemptActivationIdentity, SelectedTaskTermination};
use novarocks_execution_types::{QueryExecutionId, TaskId};
use novarocks_execution_types::{TaskIdentity, TaskStatus};
use novarocks_query::api::PlanSeal;
use novarocks_query::query_control::{
    StatementExecutionWriter, StatementTaskAcceptance, StatementTaskObservation,
};
use novarocks_result_types::PerKind;
#[cfg(test)]
use novarocks_result_types::SummaryKind;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

pub(super) fn apply_reply_contract_violation()
-> novarocks_query::execution_error::ExecutionFailureInput {
    use novarocks_execution_types::{
        SafeDetail,
        failure::{FailureClass, FailureFact, FailureReason, domain},
    };
    use novarocks_query::execution_error::{ExecutionFailureInput, ExecutionFailureSite};
    let reason = FailureReason::new(domain::QUERY, std::num::NonZeroU16::new(106).unwrap());
    ExecutionFailureInput::new(
        FailureFact::new(FailureClass::Invariant, reason),
        SafeDetail::truncating("Apply response violated the negotiated reply limit"),
        ExecutionFailureSite::Coordinator,
    )
}

#[derive(Debug)]
struct FrozenAttemptProtocol {
    execution: QueryExecutionId,
    plan: PlanSeal,
    root: TaskIdentity,
    tasks: Box<[TaskIdentity]>,
    indices: BTreeMap<TaskId, usize>,
    writers: BTreeSet<TaskIdentity>,
    summary_sources: PerKind<BTreeSet<TaskIdentity>>,
}
impl FrozenAttemptProtocol {
    fn from_graph(
        plan: PlanSeal,
        graph: &TaskGraph,
        writers: &BTreeSet<TaskIdentity>,
        summary_sources: &PerKind<BTreeSet<TaskIdentity>>,
    ) -> Result<Self, TaskExecutionError> {
        Self::from_tasks(
            plan,
            graph.root_identity(),
            graph.tasks().map(|task| task.identity()).collect(),
            writers.clone(),
            summary_sources.clone(),
        )
    }
    fn from_tasks(
        plan: PlanSeal,
        root: TaskIdentity,
        tasks: Box<[TaskIdentity]>,
        writers: BTreeSet<TaskIdentity>,
        summary_sources: PerKind<BTreeSet<TaskIdentity>>,
    ) -> Result<Self, TaskExecutionError> {
        let indices = tasks
            .iter()
            .enumerate()
            .map(|(index, task)| (task.task_id(), index))
            .collect::<BTreeMap<_, _>>();
        let identities = tasks.iter().copied().collect::<BTreeSet<_>>();
        if indices.len() != tasks.len()
            || !identities.contains(&root)
            || !writers.is_subset(&identities)
            || summary_sources
                .iter()
                .any(|(_, sources)| sources.is_empty() || !sources.is_subset(&identities))
            || tasks
                .iter()
                .any(|task| task.query_execution_id() != root.query_execution_id())
        {
            return Err(protocol_error(
                "frozen protocol Tasks, writers, or summary sources do not match one graph",
            ));
        }
        Ok(Self {
            execution: root.query_execution_id(),
            plan,
            root,
            tasks,
            indices,
            writers,
            summary_sources,
        })
    }
    fn index(&self, identity: TaskIdentity) -> Result<usize, TaskExecutionError> {
        self.indices
            .get(&identity.task_id())
            .copied()
            .filter(|&index| self.tasks[index] == identity)
            .ok_or_else(|| protocol_error("accepted protocol fact names a foreign Task"))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct AttemptProtocolBinding {
    activation: AttemptActivationIdentity,
    root: TaskIdentity,
    plan: PlanSeal,
}
impl AttemptProtocolBinding {
    fn verify(
        self,
        activation: AttemptActivationIdentity,
        root: TaskIdentity,
        plan: PlanSeal,
    ) -> Result<(), TaskExecutionError> {
        if self.activation != activation || self.root != root || self.plan != plan {
            return Err(protocol_error(
                "protocol facts belong to another activation, root or plan",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Default)]
struct Slot {
    status: Option<Arc<TaskStatus>>,
    // One exact accepted witness, not an event history. Coalescing may not
    // hide an earlier writer report before the consumer inspects this Task.
    writer_witness: Option<Arc<TaskStatus>>,
}
#[derive(Debug)]
struct SlotStore {
    binding: Option<AttemptProtocolBinding>,
    revision: u64,
    slots: Box<[Slot]>,
    dirty: BTreeSet<usize>,
    failure: Option<SelectedTaskTermination>,
    #[cfg(test)]
    root_success_sealed: bool,
}
#[derive(Debug)]
struct Shared {
    frozen: Arc<FrozenAttemptProtocol>,
    store: Mutex<SlotStore>,
}

/// Latest exact status of one changed frozen slot. Missing stays explicit.
#[derive(Debug)]
pub(crate) struct AcceptedTaskProtocolChange {
    index: usize,
    identity: TaskIdentity,
    status: Option<Arc<TaskStatus>>,
    writer_witness: Option<Arc<TaskStatus>>,
}
impl AcceptedTaskProtocolChange {
    pub(crate) const fn index(&self) -> usize {
        self.index
    }
    pub(crate) const fn identity(&self) -> TaskIdentity {
        self.identity
    }
    pub(crate) fn status(&self) -> Option<&TaskStatus> {
        self.status.as_deref()
    }
}

/// Full first read, then only coalesced changed slots. All metadata is sampled
/// under the same private lock and belongs to this one exact revision.
#[derive(Debug)]
pub(crate) struct AcceptedAttemptProtocolChanges {
    frozen: Arc<FrozenAttemptProtocol>,
    binding: AttemptProtocolBinding,
    revision: u64,
    initial: bool,
    tasks: Box<[AcceptedTaskProtocolChange]>,
    failure: Option<SelectedTaskTermination>,
    #[cfg(test)]
    root_success_sealed: bool,
}
impl AcceptedAttemptProtocolChanges {
    pub(crate) const fn revision(&self) -> u64 {
        self.revision
    }
    pub(crate) const fn is_initial(&self) -> bool {
        self.initial
    }
    pub(crate) fn tasks(&self) -> &[AcceptedTaskProtocolChange] {
        &self.tasks
    }
    pub(crate) fn selected_failure(&self) -> Option<&SelectedTaskTermination> {
        self.failure.as_ref()
    }
    #[cfg(test)]
    pub(crate) const fn root_success_sealed(&self) -> bool {
        self.root_success_sealed
    }
}

/// Exact source identity retained by a domain's incremental protocol observer.
/// Correlation values cannot substitute for this original frozen allocation.
#[derive(Clone, Debug)]
pub(crate) struct AttemptProtocolProvenance {
    frozen: Arc<FrozenAttemptProtocol>,
    binding: AttemptProtocolBinding,
}
impl AttemptProtocolProvenance {
    pub(crate) fn from_initial(
        changes: &AcceptedAttemptProtocolChanges,
    ) -> Result<Self, TaskExecutionError> {
        if !changes.is_initial() {
            return Err(protocol_error(
                "domain observation requires the original complete first read",
            ));
        }
        Ok(Self {
            frozen: Arc::clone(&changes.frozen),
            binding: changes.binding,
        })
    }
    pub(crate) fn verify(
        &self,
        changes: &AcceptedAttemptProtocolChanges,
    ) -> Result<(), TaskExecutionError> {
        if !Arc::ptr_eq(&self.frozen, &changes.frozen) || self.binding != changes.binding {
            return Err(protocol_error(
                "domain protocol changes belong to another original source",
            ));
        }
        Ok(())
    }
    pub(crate) fn tasks(&self) -> &[TaskIdentity] {
        &self.frozen.tasks
    }
}

/// The attempt's original accepted-protocol publisher.
#[derive(Debug)]
pub(super) struct AttemptProtocolFactsPublisher {
    shared: Arc<Shared>,
    activation: Option<AttemptActivationIdentity>,
    last_owner_revision: Option<u64>,
    last_sealed: bool,
    revisions: watch::Sender<u64>,
    statement_execution: Option<StatementExecutionWriter>,
}
/// Move-only: exactly one consumer drains the bounded coalesced dirty set.
/// It retains its real current facts/tracker outside the transfer lock.
#[derive(Debug)]
pub(crate) struct AttemptProtocolFactsReceiver {
    shared: Arc<Shared>,
    revisions: watch::Receiver<u64>,
    last_read: Option<u64>,
}
/// Passive test view of the SAME accepted AP publication store. It never
/// consumes/reset the only receiver's dirty frontier and never keeps it alive.
#[cfg(all(test, novarocks_dev_controls))]
#[derive(Clone)]
pub(crate) struct AttemptProtocolObservation {
    shared: std::sync::Weak<Shared>,
}
#[cfg(all(test, novarocks_dev_controls))]
pub(crate) struct AttemptProtocolObservationSnapshot {
    pub(crate) tasks: Vec<(TaskIdentity, Option<Arc<TaskStatus>>)>,
}
#[cfg(all(test, novarocks_dev_controls))]
impl AttemptProtocolObservation {
    pub(crate) fn snapshot(
        &self,
        activation: AttemptActivationIdentity,
        root: TaskIdentity,
        plan: PlanSeal,
    ) -> Result<Option<AttemptProtocolObservationSnapshot>, TaskExecutionError> {
        let Some(shared) = self.shared.upgrade() else {
            return Ok(None);
        };
        let store = shared
            .store
            .lock()
            .map_err(|_| protocol_error("Task protocol observation lock was poisoned"))?;
        let Some(binding) = store.binding else {
            return Ok(None);
        };
        binding.verify(activation, root, plan)?;
        Ok(Some(AttemptProtocolObservationSnapshot {
            tasks: shared
                .frozen
                .tasks
                .iter()
                .copied()
                .zip(store.slots.iter().map(|slot| slot.status.clone()))
                .collect(),
        }))
    }
}
struct Update {
    index: usize,
    status: Option<Arc<TaskStatus>>,
    writer_witness: Option<Arc<TaskStatus>>,
}
impl AttemptProtocolFactsPublisher {
    /// Freeze only the original captured diagnostic Task roster. This
    /// component author owns no creation seed, Worker fact or Ready capability.
    #[cfg(all(test, novarocks_dev_controls))]
    pub(super) fn for_diagnostic_metadata(
        plan: PlanSeal,
        root: TaskIdentity,
        tasks: &[TaskIdentity],
    ) -> Result<(Self, AttemptProtocolFactsReceiver), TaskExecutionError> {
        Ok(Self::pair(FrozenAttemptProtocol::from_tasks(
            plan,
            root,
            tasks.into(),
            BTreeSet::new(),
            PerKind::default(),
        )?))
    }

    pub(super) fn for_graph(
        plan: PlanSeal,
        graph: &TaskGraph,
        writers: &BTreeSet<TaskIdentity>,
        summary_sources: &PerKind<BTreeSet<TaskIdentity>>,
    ) -> Result<(Self, AttemptProtocolFactsReceiver), TaskExecutionError> {
        Ok(Self::pair(FrozenAttemptProtocol::from_graph(
            plan,
            graph,
            writers,
            summary_sources,
        )?))
    }
    fn pair(frozen: FrozenAttemptProtocol) -> (Self, AttemptProtocolFactsReceiver) {
        let slots = (0..frozen.tasks.len()).map(|_| Slot::default()).collect();
        let shared = Arc::new(Shared {
            frozen: Arc::new(frozen),
            store: Mutex::new(SlotStore {
                binding: None,
                revision: 0,
                slots,
                dirty: BTreeSet::new(),
                failure: None,
                #[cfg(test)]
                root_success_sealed: false,
            }),
        });
        let (revisions, receiver) = watch::channel(0);
        (
            Self {
                shared: Arc::clone(&shared),
                activation: None,
                last_owner_revision: None,
                last_sealed: false,
                revisions,
                statement_execution: None,
            },
            AttemptProtocolFactsReceiver {
                shared,
                revisions: receiver,
                last_read: None,
            },
        )
    }

    pub(super) fn bind_statement_execution(&mut self, writer: StatementExecutionWriter) {
        assert!(
            self.statement_execution.replace(writer).is_none(),
            "one observation writer for the original attempt"
        );
    }

    pub(super) fn statement_execution(&self) -> Option<&StatementExecutionWriter> {
        self.statement_execution.as_ref()
    }

    fn bind_identity(
        &mut self,
        activation: AttemptActivationIdentity,
    ) -> Result<(), TaskExecutionError> {
        if activation.execution() != self.shared.frozen.execution
            || self.activation.is_some_and(|held| held != activation)
        {
            return Err(protocol_error(
                "protocol facts differ from this frozen activation",
            ));
        }
        self.activation = Some(activation);
        Ok(())
    }
    fn unchanged(&self, owner_revision: u64, sealed: bool) -> bool {
        self.last_owner_revision == Some(owner_revision) && self.last_sealed == sealed
    }
    /// Apply one core-authored accepted batch through the original publisher.
    /// The original frozen allocation, PlanSeal, slot map, lock and notification
    /// remain the only publication author; this method makes no protocol decision.
    pub(super) fn publish_core_batch(
        &mut self,
        activation: AttemptActivationIdentity,
        batch: &novarocks_attempt::publication::ProtocolPublication,
    ) -> Result<bool, TaskExecutionError> {
        let frozen = &self.shared.frozen;
        match &batch.initial_membership {
            Some(membership)
                if membership.writers == frozen.writers
                    && membership.summary_sources == frozen.summary_sources => {}
            None if self.last_owner_revision.is_some() => {}
            _ => {
                return Err(protocol_error(
                    "core publication differs from the frozen writer or summary membership",
                ));
            }
        }
        self.bind_identity(activation)?;
        let mut seen = BTreeSet::new();
        let mut updates = Vec::with_capacity(batch.changes.len());
        let mut statement_updates = self
            .statement_execution
            .as_ref()
            .map(|_| Vec::with_capacity(batch.changes.len()));
        for change in &batch.changes {
            let index = self.shared.frozen.index(change.identity)?;
            if !seen.insert(index) {
                return Err(protocol_error(
                    "core publication repeats a frozen Task slot",
                ));
            }
            let status = change.status.clone().map(Arc::new);
            if let Some(observations) = &mut statement_updates {
                let acceptance = match (change.create_ownership_proven, change.create_rejected) {
                    (true, false) => Some(StatementTaskAcceptance::Accepted),
                    (false, true) => Some(StatementTaskAcceptance::Rejected),
                    (false, false) => None,
                    (true, true) => {
                        return Err(protocol_error(
                            "core publication both accepts and rejects a Task",
                        ));
                    }
                };
                observations.push(StatementTaskObservation {
                    identity: change.identity,
                    acceptance,
                    status: status.clone(),
                    convergence: change.convergence,
                });
            }
            updates.push(Update {
                index,
                status,
                writer_witness: change.first_writer_witness.clone().map(Arc::new),
            });
        }
        let applied = self.publish_updates_with_statement(
            batch.owner_revision,
            updates,
            batch.selected_failure.as_ref(),
            batch.root_success_sealed,
            statement_updates,
        )?;
        #[cfg(novarocks_dev_controls)]
        if applied && self.statement_execution.is_some() && batch.selected_failure.is_some() {
            for receipt in batch.changes.iter().filter_map(|change| change.convergence) {
                let identity = receipt.identity();
                let execution = identity.query_execution_id();
                eprintln!(
                    "{} execution_id={}:{}:{} stage={} task={} backend={} version={}",
                    novarocks_observation_markers::TASK_CONVERGENCE_OBSERVED,
                    execution.query_id().high(),
                    execution.query_id().low(),
                    execution.attempt_id().get(),
                    identity.stage_id().get(),
                    identity.task_id().get(),
                    identity.worker_process_id(),
                    receipt.version().get(),
                );
            }
        }
        Ok(applied)
    }

    #[cfg(test)]
    fn publish_updates(
        &mut self,
        owner_revision: u64,
        updates: Vec<Update>,
        failure: Option<&SelectedTaskTermination>,
        sealed: bool,
    ) -> Result<bool, TaskExecutionError> {
        self.publish_updates_with_statement(owner_revision, updates, failure, sealed, None)
    }

    fn publish_updates_with_statement(
        &mut self,
        owner_revision: u64,
        updates: Vec<Update>,
        failure: Option<&SelectedTaskTermination>,
        sealed: bool,
        statement_updates: Option<Vec<StatementTaskObservation>>,
    ) -> Result<bool, TaskExecutionError> {
        if self.unchanged(owner_revision, sealed) {
            return Ok(false);
        }
        let activation = self.activation.ok_or_else(|| {
            protocol_error("protocol facts are not bound to the actual backend drive")
        })?;
        if self
            .last_owner_revision
            .is_some_and(|previous| owner_revision < previous)
        {
            return Err(protocol_error("accepted protocol owner revision regressed"));
        }
        if let Some(failure) = failure {
            self.shared.frozen.index(failure.identity())?;
        }
        for update in &updates {
            let expected = self
                .shared
                .frozen
                .tasks
                .get(update.index)
                .ok_or_else(|| protocol_error("protocol update exceeds the frozen slot set"))?;
            if update
                .status
                .as_ref()
                .is_some_and(|status| status.identity() != *expected)
                || update.writer_witness.as_ref().is_some_and(|status| {
                    status.identity() != *expected || status.writer().is_none()
                })
            {
                return Err(protocol_error(
                    "protocol update contradicts its exact frozen Task slot",
                ));
            }
        }
        let revision = {
            let mut store = self
                .shared
                .store
                .lock()
                .map_err(|_| protocol_error("Task protocol slot transfer lock was poisoned"))?;
            let revision = store
                .revision
                .checked_add(1)
                .ok_or_else(|| protocol_error("accepted protocol revision exhausted"))?;
            if let Some((writer, changes)) =
                self.statement_execution.as_ref().zip(statement_updates)
            {
                writer
                    .observe_tasks(changes)
                    .map_err(|error| TaskExecutionError::Schedule(error.to_string()))?;
            }
            for update in updates {
                let slot = &mut store.slots[update.index];
                slot.status = update.status;
                if slot.writer_witness.is_none() {
                    slot.writer_witness = update.writer_witness;
                }
                store.dirty.insert(update.index);
            }
            store.binding = Some(AttemptProtocolBinding {
                activation,
                root: self.shared.frozen.root,
                plan: self.shared.frozen.plan,
            });
            store.failure = failure.cloned();
            #[cfg(test)]
            {
                store.root_success_sealed = sealed;
            }
            store.revision = revision;
            revision
        };
        self.last_owner_revision = Some(owner_revision);
        self.last_sealed = sealed;
        self.revisions.send_replace(revision);
        Ok(true)
    }
}
impl AttemptProtocolFactsReceiver {
    #[cfg(all(test, novarocks_dev_controls))]
    pub(crate) fn for_handoff_fixture(plan: PlanSeal, root: TaskIdentity) -> Self {
        AttemptProtocolFactsPublisher::for_diagnostic_metadata(plan, root, &[root])
            .unwrap()
            .1
    }
    #[cfg(all(test, novarocks_dev_controls))]
    pub(crate) fn observation_for_fixture(&self) -> AttemptProtocolObservation {
        AttemptProtocolObservation {
            shared: Arc::downgrade(&self.shared),
        }
    }
    pub(crate) fn take_changes(
        &mut self,
        activation: AttemptActivationIdentity,
        root: TaskIdentity,
        plan: PlanSeal,
    ) -> Result<Option<AcceptedAttemptProtocolChanges>, TaskExecutionError> {
        let mut store = self
            .shared
            .store
            .lock()
            .map_err(|_| protocol_error("Task protocol slot transfer lock was poisoned"))?;
        let Some(binding) = store.binding else {
            return Ok(None);
        };
        // Validate before touching the only consumer's dirty frontier.
        binding.verify(activation, root, plan)?;
        if self.last_read == Some(store.revision) {
            return Ok(None);
        }
        let initial = self.last_read.is_none();
        let indices = if initial {
            (0..store.slots.len()).collect::<Vec<_>>()
        } else {
            store.dirty.iter().copied().collect()
        };
        let tasks = indices
            .into_iter()
            .map(|index| {
                let slot = &store.slots[index];
                AcceptedTaskProtocolChange {
                    index,
                    identity: self.shared.frozen.tasks[index],
                    status: slot.status.clone(),
                    writer_witness: slot.writer_witness.clone(),
                }
            })
            .collect();
        let changes = AcceptedAttemptProtocolChanges {
            frozen: Arc::clone(&self.shared.frozen),
            binding,
            revision: store.revision,
            initial,
            tasks,
            failure: store.failure.clone(),
            #[cfg(test)]
            root_success_sealed: store.root_success_sealed,
        };
        store.dirty.clear();
        self.last_read = Some(store.revision);
        Ok(Some(changes))
    }
    pub(crate) async fn changed(
        &mut self,
        activation: AttemptActivationIdentity,
        root: TaskIdentity,
        plan: PlanSeal,
    ) -> Result<AcceptedAttemptProtocolChanges, TaskExecutionError> {
        loop {
            if let Some(changes) = self.take_changes(activation, root, plan)? {
                return Ok(changes);
            }
            // No lock or borrowed data crosses this await. Duplicate/coalesced
            // notification wakes simply recheck the scalar store revision.
            self.revisions
                .changed()
                .await
                .map_err(|_| protocol_error("the exact Task protocol fact publisher exited"))?;
        }
    }
}

/// Consumer-owned adapter around the original writer rules. It applies only
/// transferred deltas and never holds the protocol lock during validation.
#[derive(Debug)]
pub(crate) struct WriteProtocolTracker {
    frozen: Arc<FrozenAttemptProtocol>,
    binding: AttemptProtocolBinding,
    revision: u64,
    failure: Option<SelectedTaskTermination>,
    tracker: WriteCompletionTracker,
}
impl WriteProtocolTracker {
    pub(crate) fn from_initial(
        changes: &AcceptedAttemptProtocolChanges,
    ) -> Result<Self, TaskExecutionError> {
        if !changes.initial {
            return Err(protocol_error(
                "writer observation requires the original complete first read",
            ));
        }
        let mut tracker = Self {
            frozen: Arc::clone(&changes.frozen),
            binding: changes.binding,
            revision: 0,
            failure: None,
            tracker: WriteCompletionTracker::try_new(
                changes.frozen.root,
                changes.frozen.writers.iter().copied(),
                changes.frozen.summary_sources.clone(),
            )?,
        };
        tracker.observe(changes)?;
        Ok(tracker)
    }
    pub(crate) fn observe(
        &mut self,
        changes: &AcceptedAttemptProtocolChanges,
    ) -> Result<(), TaskExecutionError> {
        if !Arc::ptr_eq(&self.frozen, &changes.frozen)
            || self.binding != changes.binding
            || changes.revision < self.revision
        {
            return Err(protocol_error(
                "writer protocol changes belong to another source or an older revision",
            ));
        }
        if changes.revision == self.revision {
            return Ok(());
        }
        for task in &changes.tasks {
            // Preserve the original undeclared-writer check even if a
            // contradictory later metric snapshot omitted its earlier facts.
            if let Some(witness) = &task.writer_witness {
                self.tracker.observe_status(witness);
            }
            if let Some(status) = &task.status {
                self.tracker.observe_status(status);
            }
        }
        self.failure = changes.failure.clone();
        self.revision = changes.revision;
        Ok(())
    }
    pub(crate) fn selected_failure(&self) -> Option<&SelectedTaskTermination> {
        self.failure.as_ref()
    }
    pub(crate) fn execution_verdict(&self) -> WriteVerdict {
        self.tracker.execution_verdict(self.failure.is_some())
    }
}
fn protocol_error(message: &'static str) -> TaskExecutionError {
    TaskExecutionError::Schedule(message.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_cluster_types::WorkerProcessId;
    use novarocks_execution_types::{
        AbortCause, TaskOutputFacts, TaskState, TaskStatusVersion, TaskWriterFacts,
        TerminationDetail,
    };
    use novarocks_execution_types::{AttemptId, QueryId, StageId};
    use novarocks_physical_plan::PlanVersionId;
    fn identity(task: u32) -> TaskIdentity {
        TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(91, 7), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(1).unwrap(),
            TaskId::new(task).unwrap(),
            WorkerProcessId::try_from_bytes([1, 1, 1, 1, 1, 1, 0x71, 1, 0x81, 1, 1, 1, 1, 1, 1, 1])
                .unwrap(),
        )
    }
    fn plan() -> PlanSeal {
        PlanSeal::Version(PlanVersionId::try_new([2; 16]).unwrap())
    }
    fn activation(generation: u64) -> AttemptActivationIdentity {
        AttemptActivationIdentity::from_parts(71, identity(1).query_execution_id(), generation)
    }
    fn status(task: u32, version: u64) -> TaskStatus {
        TaskStatus::try_new(
            identity(task),
            TaskStatusVersion::new(version).unwrap(),
            TaskState::Finished,
            None,
            TaskOutputFacts::new(true),
        )
        .unwrap()
    }
    fn running(task: u32, version: u64) -> TaskStatus {
        TaskStatus::try_new(
            identity(task),
            TaskStatusVersion::new(version).unwrap(),
            TaskState::Running,
            None,
            TaskOutputFacts::default(),
        )
        .unwrap()
    }
    fn pair(writers: &[u32]) -> (AttemptProtocolFactsPublisher, AttemptProtocolFactsReceiver) {
        pair_with_summary_sources(writers, &[])
    }
    fn pair_with_summary_sources(
        writers: &[u32],
        summary_sources: &[u32],
    ) -> (AttemptProtocolFactsPublisher, AttemptProtocolFactsReceiver) {
        AttemptProtocolFactsPublisher::pair(
            FrozenAttemptProtocol::from_tasks(
                plan(),
                identity(1),
                [identity(1), identity(2), identity(3)].into(),
                writers.iter().map(|task| identity(*task)).collect(),
                PerKind {
                    write_counts: (!summary_sources.is_empty())
                        .then(|| summary_sources.iter().map(|task| identity(*task)).collect()),
                    delete_verification: None,
                },
            )
            .unwrap(),
        )
    }
    fn update(task: u32, status: TaskStatus) -> Update {
        let status = Arc::new(status);
        Update {
            index: task as usize - 1,
            writer_witness: status.writer().map(|_| Arc::clone(&status)),
            status: Some(status),
        }
    }
    fn take(receiver: &mut AttemptProtocolFactsReceiver) -> AcceptedAttemptProtocolChanges {
        receiver
            .take_changes(activation(1), identity(1), plan())
            .unwrap()
            .unwrap()
    }
    #[test]
    fn summary_sources_are_an_independent_frozen_task_obligation() {
        let (mut publisher, mut receiver) = pair_with_summary_sources(&[2], &[3]);
        publisher.bind_identity(activation(1)).unwrap();
        publisher
            .publish_updates(
                1,
                vec![update(1, status(1, 2)), update(2, status(2, 2))],
                None,
                false,
            )
            .unwrap();
        let mut tracker = WriteProtocolTracker::from_initial(&take(&mut receiver)).unwrap();
        assert_eq!(
            tracker.execution_verdict(),
            WriteVerdict::TaskNotFinished {
                task: identity(3),
                state: TaskState::Planned,
                summary_kind: Some(SummaryKind::WriteCounts),
            }
        );
        publisher
            .publish_updates(2, vec![update(3, running(3, 2))], None, false)
            .unwrap();
        publisher
            .publish_updates(3, vec![update(3, status(3, 3))], None, false)
            .unwrap();
        tracker.observe(&take(&mut receiver)).unwrap();
        assert_eq!(tracker.execution_verdict(), WriteVerdict::Complete);
    }

    #[test]
    fn summary_source_membership_does_not_authorize_writer_facts() {
        let (mut publisher, mut receiver) = pair_with_summary_sources(&[2], &[3]);
        publisher.bind_identity(activation(1)).unwrap();
        publisher
            .publish_updates(
                1,
                vec![
                    update(1, status(1, 2)),
                    update(2, status(2, 2)),
                    update(3, running(3, 2).with_writer(TaskWriterFacts::empty())),
                ],
                None,
                false,
            )
            .unwrap();
        publisher
            .publish_updates(2, vec![update(3, status(3, 3))], None, false)
            .unwrap();
        let tracker = WriteProtocolTracker::from_initial(&take(&mut receiver)).unwrap();
        assert_eq!(
            tracker.execution_verdict(),
            WriteVerdict::UndeclaredWriter(identity(3))
        );
    }

    #[test]
    fn frozen_summary_sources_must_belong_to_the_exact_task_graph() {
        assert!(
            FrozenAttemptProtocol::from_tasks(
                plan(),
                identity(1),
                [identity(1), identity(2)].into(),
                [identity(2)].into(),
                PerKind {
                    write_counts: Some([identity(3)].into()),
                    delete_verification: None
                },
            )
            .is_err()
        );
        let original = identity(2);
        let foreign = TaskIdentity::new(
            original.query_execution_id(),
            original.stage_id(),
            original.task_id(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        assert!(
            FrozenAttemptProtocol::from_tasks(
                plan(),
                identity(1),
                [identity(1), identity(2)].into(),
                [identity(2)].into(),
                PerKind {
                    write_counts: None,
                    delete_verification: Some([foreign].into())
                },
            )
            .is_err()
        );
    }

    #[test]
    fn stale_binding_cannot_rebind_or_consume_the_current_dirty_frontier() {
        let (mut publisher, mut receiver) = pair(&[2]);
        assert!(publisher.publish_updates(0, vec![], None, false).is_err());
        publisher.bind_identity(activation(1)).unwrap();
        publisher.publish_updates(0, vec![], None, false).unwrap();
        assert!(
            receiver
                .take_changes(activation(2), identity(1), plan())
                .is_err()
        );
        assert!(
            receiver
                .take_changes(activation(1), identity(2), plan())
                .is_err()
        );
        assert!(
            receiver
                .take_changes(
                    activation(1),
                    identity(1),
                    PlanSeal::Version(PlanVersionId::try_new([3; 16]).unwrap())
                )
                .is_err()
        );
        assert_eq!(take(&mut receiver).tasks.len(), 3);
        assert!(publisher.bind_identity(activation(2)).is_err());
    }
    #[test]
    fn first_read_covers_missing_writers_and_deltas_preserve_undeclared_evidence() {
        let (mut publisher, mut receiver) = pair(&[2]);
        publisher.bind_identity(activation(1)).unwrap();
        publisher
            .publish_updates(1, vec![update(1, status(1, 2))], None, false)
            .unwrap();
        let initial = take(&mut receiver);
        let mut tracker = WriteProtocolTracker::from_initial(&initial).unwrap();
        assert_eq!(
            tracker.execution_verdict(),
            WriteVerdict::TaskNotFinished {
                task: identity(2),
                state: TaskState::Planned,
                summary_kind: None,
            }
        );
        publisher
            .publish_updates(
                2,
                vec![
                    update(2, status(2, 2)),
                    update(3, running(3, 2).with_writer(TaskWriterFacts::empty())),
                ],
                None,
                false,
            )
            .unwrap();
        // Coalescing cannot erase the exact accepted writer witness.
        publisher
            .publish_updates(3, vec![update(3, status(3, 3))], None, false)
            .unwrap();
        let delta = take(&mut receiver);
        assert_eq!(delta.tasks.len(), 2);
        tracker.observe(&delta).unwrap();
        assert_eq!(
            tracker.execution_verdict(),
            WriteVerdict::UndeclaredWriter(identity(3))
        );
        let (mut publisher, mut receiver) = pair(&[]);
        publisher.bind_identity(activation(1)).unwrap();
        publisher.publish_updates(0, vec![], None, false).unwrap();
        assert!(WriteProtocolTracker::from_initial(&take(&mut receiver)).is_err());
    }
    #[test]
    fn failure_only_refinement_and_true_seal_are_in_the_same_revision_as_changes() {
        let (mut publisher, mut receiver) = pair(&[2]);
        publisher.bind_identity(activation(1)).unwrap();
        publisher
            .publish_updates(
                1,
                vec![update(1, status(1, 2)), update(2, status(2, 2))],
                None,
                false,
            )
            .unwrap();
        let mut tracker = WriteProtocolTracker::from_initial(&take(&mut receiver)).unwrap();
        assert!(tracker.execution_verdict() == WriteVerdict::Complete);
        publisher.publish_updates(1, vec![], None, true).unwrap();
        let sealed = take(&mut receiver);
        assert!(sealed.tasks.is_empty());
        assert!(sealed.root_success_sealed());
        let derived = SelectedTaskTermination::new(
            identity(3),
            TerminationDetail::Aborted(AbortCause::PeerTaskFailed),
        );
        publisher
            .publish_updates(2, vec![], Some(&derived), true)
            .unwrap();
        let origin = SelectedTaskTermination::new(
            identity(3),
            TerminationDetail::Aborted(AbortCause::QueryFailed),
        );
        publisher
            .publish_updates(3, vec![], Some(&origin), true)
            .unwrap();
        let delta = take(&mut receiver);
        assert!(delta.tasks.is_empty());
        assert_eq!(delta.selected_failure(), Some(&origin));
        assert!(delta.root_success_sealed());
        tracker.observe(&delta).unwrap();
        assert_eq!(tracker.execution_verdict(), WriteVerdict::AttemptFailed);
    }
    #[test]
    fn idle_has_no_slot_copy_and_many_changes_coalesce_to_one_latest_slot() {
        let (mut publisher, mut receiver) = pair(&[2]);
        publisher.bind_identity(activation(1)).unwrap();
        publisher.publish_updates(0, vec![], None, false).unwrap();
        take(&mut receiver);
        assert!(!publisher.publish_updates(0, vec![], None, false).unwrap());
        assert!(
            receiver
                .take_changes(activation(1), identity(1), plan())
                .unwrap()
                .is_none()
        );
        for revision in 1..=10 {
            publisher
                .publish_updates(
                    revision,
                    vec![update(2, running(2, revision + 1))],
                    None,
                    false,
                )
                .unwrap();
        }
        let delta = take(&mut receiver);
        assert_eq!(delta.tasks.len(), 1);
        assert_eq!(
            delta.tasks[0].status().unwrap().version(),
            TaskStatusVersion::new(11).unwrap()
        );
        assert!(publisher.shared.store.lock().unwrap().dirty.is_empty());
    }
    #[test]
    fn statistics_observer_keeps_complete_frontier_and_original_success_rules() {
        use crate::query_execution::statistics::completion::StatisticsProtocolTracker;
        use novarocks_execution_types::CancelReason;
        let (mut publisher, mut receiver) = pair(&[]);
        publisher.bind_identity(activation(1)).unwrap();
        publisher
            .publish_updates(1, vec![update(1, status(1, 2))], None, false)
            .unwrap();
        let initial = take(&mut receiver);
        let mut tracker = StatisticsProtocolTracker::from_initial(&initial).unwrap();
        assert!(!tracker.all_terminal());
        assert!(!tracker.all_success_compatible());
        let canceling = TaskStatus::try_new(
            identity(2),
            TaskStatusVersion::new(2).unwrap(),
            TaskState::Canceling,
            Some(TerminationDetail::Canceled(
                CancelReason::UpstreamNoLongerNeeded,
            )),
            TaskOutputFacts::default(),
        )
        .unwrap();
        publisher
            .publish_updates(
                2,
                vec![update(2, canceling), update(3, status(3, 2))],
                None,
                false,
            )
            .unwrap();
        tracker.observe(&take(&mut receiver)).unwrap();
        assert!(!tracker.all_terminal());
        let cancelled = TaskStatus::try_new(
            identity(2),
            TaskStatusVersion::new(3).unwrap(),
            TaskState::Canceled,
            Some(TerminationDetail::Canceled(
                CancelReason::UpstreamNoLongerNeeded,
            )),
            TaskOutputFacts::default(),
        )
        .unwrap();
        publisher
            .publish_updates(3, vec![update(2, cancelled)], None, false)
            .unwrap();
        let compatible = take(&mut receiver);
        tracker.observe(&compatible).unwrap();
        tracker.observe(&compatible).unwrap();
        assert!(tracker.all_terminal());
        assert!(tracker.all_success_compatible());
        assert!(tracker.observe(&initial).is_err());
        let failure = SelectedTaskTermination::new(
            identity(3),
            TerminationDetail::Aborted(AbortCause::QueryFailed),
        );
        publisher
            .publish_updates(4, vec![], Some(&failure), false)
            .unwrap();
        tracker.observe(&take(&mut receiver)).unwrap();
        assert!(tracker.all_terminal());
        assert!(!tracker.all_success_compatible());
        assert_eq!(tracker.selected_failure(), Some(&failure));
        let (mut foreign, mut foreign_receiver) = pair(&[]);
        foreign.bind_identity(activation(1)).unwrap();
        foreign.publish_updates(0, vec![], None, false).unwrap();
        assert!(tracker.observe(&take(&mut foreign_receiver)).is_err());
    }

    #[test]
    fn statistics_incompatible_terminal_tasks_refuse_without_a_selected_failure() {
        use crate::query_execution::statistics::completion::StatisticsProtocolTracker;
        use novarocks_execution_types::{SafeDetail, TaskFailure};

        for termination in [
            TerminationDetail::Aborted(AbortCause::QueryFailed),
            TerminationDetail::Failed(TaskFailure::new(
                novarocks_execution_types::failure::FailureFact::new(
                    novarocks_execution_types::failure::FailureClass::Resource,
                    novarocks_execution_types::failure::FailureReason::new(
                        std::num::NonZeroU16::new(u16::MAX).unwrap(),
                        std::num::NonZeroU16::new(5).unwrap(),
                    ),
                ),
                SafeDetail::new("memory pool exhausted").unwrap(),
            )),
        ] {
            let (mut publisher, mut receiver) = pair(&[]);
            publisher.bind_identity(activation(1)).unwrap();
            publisher
                .publish_updates(
                    1,
                    vec![
                        update(1, status(1, 2)),
                        update(2, running(2, 2)),
                        update(3, status(3, 2)),
                    ],
                    None,
                    false,
                )
                .unwrap();
            let mut tracker =
                StatisticsProtocolTracker::from_initial(&take(&mut receiver)).unwrap();
            assert!(!tracker.all_terminal());
            assert!(!tracker.all_success_compatible());

            let state = match &termination {
                TerminationDetail::Aborted(_) => TaskState::Aborted,
                TerminationDetail::Failed(_) => TaskState::Failed,
                _ => unreachable!("only incompatible terminal cases"),
            };
            let terminal = TaskStatus::try_new(
                identity(2),
                TaskStatusVersion::new(3).unwrap(),
                state,
                Some(termination.clone()),
                TaskOutputFacts::default(),
            )
            .unwrap();
            publisher
                .publish_updates(2, vec![update(2, terminal)], None, false)
                .unwrap();
            let terminal = take(&mut receiver);
            assert_eq!(terminal.tasks().len(), 1);
            assert_eq!(terminal.tasks()[0].identity(), identity(2));
            assert_eq!(
                terminal.tasks()[0].status().unwrap().termination(),
                Some(&termination),
            );
            tracker.observe(&terminal).unwrap();
            assert!(tracker.all_terminal());
            assert_eq!(tracker.selected_failure(), None);
            assert!(!tracker.all_success_compatible());
        }
    }

    #[test]
    fn replacement_pair_cannot_update_an_original_consumer_tracker() {
        let (mut first, mut original) = pair(&[2]);
        first.bind_identity(activation(1)).unwrap();
        first.publish_updates(0, vec![], None, false).unwrap();
        let mut tracker = WriteProtocolTracker::from_initial(&take(&mut original)).unwrap();
        let (mut next, mut replacement) = pair(&[2]);
        next.bind_identity(activation(1)).unwrap();
        next.publish_updates(0, vec![], None, false).unwrap();
        assert!(tracker.observe(&take(&mut replacement)).is_err());
    }

    #[test]
    fn frozen_protocol_keeps_kind_specific_sources_through_delta_coalescing() {
        use novarocks_attempt::publication::{
            ProtocolMembership, ProtocolPublication, ProtocolTaskChange,
        };
        let sources = PerKind {
            write_counts: Some([identity(2)].into()),
            delete_verification: Some([identity(3)].into()),
        };
        let (mut publisher, mut receiver) = AttemptProtocolFactsPublisher::pair(
            FrozenAttemptProtocol::from_tasks(
                plan(),
                identity(1),
                [identity(1), identity(2), identity(3)].into(),
                [identity(2)].into(),
                sources.clone(),
            )
            .unwrap(),
        );
        let batch = |summary_sources| ProtocolPublication {
            owner_revision: 1,
            initial_membership: Some(Arc::new(ProtocolMembership {
                writers: [identity(2)].into(),
                summary_sources,
            })),
            changes: [identity(1), identity(2)]
                .into_iter()
                .map(|identity| ProtocolTaskChange {
                    identity,
                    create_ownership_proven: false,
                    create_rejected: false,
                    convergence: None,
                    status: Some(status(identity.task_id().get(), 2)),
                    first_writer_witness: None,
                })
                .collect(),
            selected_failure: None,
            root_success_sealed: false,
        };
        let swapped = PerKind {
            write_counts: sources.delete_verification.clone(),
            delete_verification: sources.write_counts.clone(),
        };
        assert!(
            publisher
                .publish_core_batch(activation(1), &batch(swapped))
                .is_err()
        );
        assert!(
            receiver
                .take_changes(activation(1), identity(1), plan())
                .unwrap()
                .is_none()
        );
        publisher
            .publish_core_batch(activation(1), &batch(sources))
            .unwrap();
        let mut tracker = WriteProtocolTracker::from_initial(&take(&mut receiver)).unwrap();
        assert_eq!(
            tracker.execution_verdict(),
            WriteVerdict::TaskNotFinished {
                task: identity(3),
                state: TaskState::Planned,
                summary_kind: Some(SummaryKind::DeleteVerification),
            }
        );
        publisher
            .publish_updates(2, vec![update(3, running(3, 2))], None, false)
            .unwrap();
        publisher
            .publish_updates(3, vec![update(3, status(3, 3))], None, false)
            .unwrap();
        tracker.observe(&take(&mut receiver)).unwrap();
        assert_eq!(tracker.execution_verdict(), WriteVerdict::Complete);
    }

    #[test]
    fn frozen_protocol_refuses_a_kind_with_no_source_instead_of_vacuous_completion() {
        for kind in SummaryKind::ALL {
            let mut sources = PerKind::empty();
            sources.insert(kind, BTreeSet::new());
            assert!(
                FrozenAttemptProtocol::from_tasks(
                    plan(),
                    identity(1),
                    [identity(1), identity(2)].into(),
                    [identity(2)].into(),
                    sources,
                )
                .is_err()
            );
        }
        assert!(
            FrozenAttemptProtocol::from_tasks(
                plan(),
                identity(1),
                [identity(1), identity(2)].into(),
                [identity(2)].into(),
                PerKind::empty(),
            )
            .is_ok()
        );
    }
    #[test]
    fn core_publication_rejects_duplicate_and_foreign_slots_before_atomic_transfer() {
        use novarocks_attempt::publication::{
            ProtocolMembership, ProtocolPublication, ProtocolTaskChange,
        };
        let (mut publisher, mut receiver) = pair(&[2]);
        let batch = |changes| ProtocolPublication {
            owner_revision: 1,
            initial_membership: None,
            changes,
            selected_failure: None,
            root_success_sealed: false,
        };
        publisher
            .publish_core_batch(
                activation(1),
                &ProtocolPublication {
                    owner_revision: 0,
                    initial_membership: Some(Arc::new(ProtocolMembership {
                        writers: [identity(2)].into(),
                        ..Default::default()
                    })),
                    changes: Vec::new(),
                    selected_failure: None,
                    root_success_sealed: false,
                },
            )
            .unwrap();
        take(&mut receiver);
        let original_revision = *publisher.revisions.borrow();
        for bad in [
            vec![
                ProtocolTaskChange {
                    identity: identity(1),
                    create_ownership_proven: false,
                    create_rejected: false,
                    convergence: None,
                    status: Some(status(1, 2)),
                    first_writer_witness: None,
                },
                ProtocolTaskChange {
                    identity: identity(1),
                    create_ownership_proven: false,
                    create_rejected: false,
                    convergence: None,
                    status: Some(status(1, 3)),
                    first_writer_witness: None,
                },
            ],
            vec![
                ProtocolTaskChange {
                    identity: identity(1),
                    create_ownership_proven: false,
                    create_rejected: false,
                    convergence: None,
                    status: Some(status(1, 2)),
                    first_writer_witness: None,
                },
                ProtocolTaskChange {
                    identity: identity(4),
                    create_ownership_proven: false,
                    create_rejected: false,
                    convergence: None,
                    status: Some(status(4, 2)),
                    first_writer_witness: None,
                },
            ],
            vec![ProtocolTaskChange {
                identity: identity(1),
                create_ownership_proven: false,
                create_rejected: false,
                convergence: None,
                status: Some(status(2, 2)),
                first_writer_witness: None,
            }],
        ] {
            assert!(
                publisher
                    .publish_core_batch(activation(1), &batch(bad))
                    .is_err()
            );
            assert_eq!(*publisher.revisions.borrow(), original_revision);
            assert!(
                receiver
                    .take_changes(activation(1), identity(1), plan())
                    .unwrap()
                    .is_none()
            );
        }
        assert!(
            publisher
                .publish_core_batch(activation(2), &batch(Vec::new()))
                .is_err()
        );
        assert_eq!(*publisher.revisions.borrow(), original_revision);
        assert_eq!(publisher.activation, Some(activation(1)));
    }

    #[test]
    fn core_publication_transfers_status_failure_witness_and_seal_in_one_revision() {
        use novarocks_attempt::publication::{
            ProtocolMembership, ProtocolPublication, ProtocolTaskChange,
        };
        let (mut publisher, mut receiver) = pair(&[2]);
        publisher
            .publish_core_batch(
                activation(1),
                &ProtocolPublication {
                    owner_revision: 0,
                    initial_membership: Some(Arc::new(ProtocolMembership {
                        writers: [identity(2)].into(),
                        ..Default::default()
                    })),
                    changes: Vec::new(),
                    selected_failure: None,
                    root_success_sealed: false,
                },
            )
            .unwrap();
        take(&mut receiver);
        let previous = *publisher.revisions.borrow();
        let witness = running(2, 2).with_writer(TaskWriterFacts::empty());
        let failure = SelectedTaskTermination::new(
            identity(3),
            TerminationDetail::Aborted(AbortCause::PeerTaskFailed),
        );
        publisher
            .publish_core_batch(
                activation(1),
                &ProtocolPublication {
                    owner_revision: 1,
                    initial_membership: None,
                    changes: vec![
                        ProtocolTaskChange {
                            identity: identity(1),
                            create_ownership_proven: false,
                            create_rejected: false,
                            convergence: None,
                            status: Some(status(1, 2)),
                            first_writer_witness: None,
                        },
                        ProtocolTaskChange {
                            identity: identity(2),
                            create_ownership_proven: false,
                            create_rejected: false,
                            convergence: None,
                            status: Some(status(2, 3)),
                            first_writer_witness: Some(witness.clone()),
                        },
                    ],
                    selected_failure: Some(failure.clone()),
                    root_success_sealed: true,
                },
            )
            .unwrap();
        assert_eq!(*publisher.revisions.borrow(), previous + 1);
        let delta = take(&mut receiver);
        assert_eq!(delta.tasks.len(), 2);
        assert_eq!(delta.selected_failure(), Some(&failure));
        assert!(delta.root_success_sealed());
        let writer = delta
            .tasks
            .iter()
            .find(|task| task.identity == identity(2))
            .unwrap();
        assert_eq!(writer.status.as_deref(), Some(&status(2, 3)));
        assert_eq!(writer.writer_witness.as_deref(), Some(&witness));
        assert!(
            receiver
                .take_changes(activation(1), identity(1), plan())
                .unwrap()
                .is_none()
        );
    }
}
