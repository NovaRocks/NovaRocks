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
use novarocks_execution_types::{
    QueryExecutionId, TaskExecutionCounters, TaskFinalCounters, TaskId, TaskIdentity, TaskStatus,
};
use novarocks_query::api::PlanSeal;
use novarocks_query::query_control::{
    StatementExecutionWriter, StatementTaskAcceptance, StatementTaskObservation,
};
use novarocks_query::statement_usage::StatementUsageWriter;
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

// Design: ADR-0415 (docs/adr/ADR-0415-accumulate-task-cpu-and-physical-input-on-the-original-statement.md)
/// Private to the attempt writer. Both publication paths use the exact
/// frozen Task index, without retaining histories or a second identity map.
struct AttemptUsage {
    writer: StatementUsageWriter,
    tasks: Box<[TaskUsage]>,
}

#[derive(Clone, Copy, Default)]
struct TaskUsage {
    cpu_nanos: u64,
    input_bytes: u64,
    stopped: bool,
}

impl TaskUsage {
    fn next(
        self,
        counters: TaskExecutionCounters,
        stopped: bool,
    ) -> Result<Option<Self>, TaskExecutionError> {
        if self.stopped {
            return Ok(None);
        }
        // Missing observations leave the previous contribution intact.
        let cpu_nanos = counters.cpu_time_nanos.unwrap_or(self.cpu_nanos);
        let input_bytes = counters.physical_input_bytes.unwrap_or(self.input_bytes);
        if cpu_nanos < self.cpu_nanos {
            return Err(protocol_error("Task execution CPU time regressed"));
        }
        if input_bytes < self.input_bytes {
            return Err(protocol_error("Task physical input bytes regressed"));
        }
        Ok(Some(Self {
            cpu_nanos,
            input_bytes,
            stopped,
        }))
    }
}

impl AttemptUsage {
    /// The batch contains each slot at most once, and no other writer can
    /// advance it between checking the counters and committing the delta.
    fn commit(&mut self, index: usize, next: TaskUsage) {
        let previous = &mut self.tasks[index];
        self.writer.add(
            next.cpu_nanos - previous.cpu_nanos,
            next.input_bytes - previous.input_bytes,
        );
        *previous = next;
    }
}

/// The attempt's original accepted-protocol publisher.
pub(super) struct AttemptProtocolFactsPublisher {
    shared: Arc<Shared>,
    activation: Option<AttemptActivationIdentity>,
    last_owner_revision: Option<u64>,
    last_sealed: bool,
    revisions: watch::Sender<u64>,
    statement_execution: Option<StatementExecutionWriter>,
    usage: Option<AttemptUsage>,
    #[cfg(novarocks_dev_controls)]
    pub(super) usage_observation: Option<crate::preparation_diagnostics::UsageObservation>,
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
    next_usage: Option<TaskUsage>,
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
                usage: None,
                #[cfg(novarocks_dev_controls)]
                usage_observation: None,
            },
            AttemptProtocolFactsReceiver {
                shared,
                revisions: receiver,
                last_read: None,
            },
        )
    }

    pub(super) fn bind_statement_usage(&mut self, writer: StatementUsageWriter) {
        self.usage = Some(AttemptUsage {
            writer,
            tasks: vec![TaskUsage::default(); self.shared.frozen.tasks.len()].into_boxed_slice(),
        });
    }

    /// A stop with no values still closes both dimensions to later statuses.
    pub(super) fn observe_stop(
        &mut self,
        receipt: TaskFinalCounters,
    ) -> Result<(), TaskExecutionError> {
        if let Some(usage) = &mut self.usage {
            let index = self.shared.frozen.index(receipt.identity())?;
            if let Some(next) = usage.tasks[index].next(receipt.final_counters(), true)? {
                usage.commit(index, next);
            }
        }
        Ok(())
    }

    pub(super) fn bind_statement_execution(&mut self, writer: StatementExecutionWriter) {
        assert!(
            self.statement_execution.replace(writer).is_none(),
            "one observation writer for the original attempt"
        );
    }

    #[cfg(novarocks_dev_controls)]
    pub(super) fn has_selected_failure(&self) -> bool {
        self.shared
            .store
            .lock()
            .is_ok_and(|store| store.failure.is_some())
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
                });
            }
            updates.push(Update {
                index,
                next_usage: None,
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
        mut updates: Vec<Update>,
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
        for update in &mut updates {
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
            // Check the entire batch before either projection changes. The
            // mirrored stop and the writer witness are not status samples.
            if let Some(usage) = &self.usage
                && let Some(counters) = update.status.as_ref().and_then(|s| s.execution_counters())
            {
                update.next_usage = usage.tasks[update.index].next(counters, false)?;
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
                if let Some(usage) = &mut self.usage
                    && let Some(next) = update.next_usage
                {
                    usage.commit(update.index, next);
                }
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
mod tests;
