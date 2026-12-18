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

//! One original serial diagnostic collector. Business readiness, closing new
//! reads, selecting the immutable full cut, publication, and actual read exit
//! remain independent facts. No transport, timer or clock is owned here.

use super::sources::{DiagnosticSourceAssembly, DiagnosticSourcesState};
use crate::{
    error::TaskExecutionError,
    input::DiagnosticRead,
    publication::{
        DiagnosticClosure, DiagnosticMissing, DiagnosticPublication, DiagnosticTaskObservation,
    },
    status_validation::verify_final_info_key,
};
use novarocks_coordination_types::{
    AttemptActivationIdentity, AttemptComputationCut, AttemptRequestToken, MonotonicInstant,
};
use novarocks_execution_types::TaskId;
use novarocks_execution_types::{FinalTaskInfoKey, TaskFinalCounters, TaskIdentity};
use std::collections::{BTreeMap, VecDeque};

#[derive(Debug)]
struct TaskRow {
    identity: TaskIdentity,
    stop: Option<FinalTaskInfoKey>,
    observation: DiagnosticTaskObservation,
    started: bool,
}
#[derive(Debug)]
struct PendingRead {
    request: AttemptRequestToken,
    key: FinalTaskInfoKey,
    result_received: bool,
    exited: bool,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct DiagnosticReadRequest {
    pub(crate) request: AttemptRequestToken,
    pub(crate) task: TaskIdentity,
    pub(crate) key: FinalTaskInfoKey,
    pub(crate) deadline: Option<MonotonicInstant>,
}
/// Selection of the original Source allocation for credentialed disposal.
/// The reference transfers no allocation, Work, capacity, disposal authority,
/// or actual-exit proof. The same Source's Cleanup leg resolves it.
#[must_use = "original diagnostic data must be handed to credentialed disposal"]
#[derive(Debug)]
pub(crate) struct DiagnosticDisposal {
    request: AttemptRequestToken,
    task: TaskIdentity,
    information: crate::input::FinalTaskInfoRef,
}
impl DiagnosticDisposal {
    pub(crate) fn into_effect(self) -> crate::effect::EffectBody {
        crate::effect::EffectBody::DisposeDiagnosticInfo {
            request: self.request,
            task: self.task,
            information: self.information,
        }
    }
}
/// Correlation rejection preserves the separate disposal selection. The actual
/// allocation stays with its original Source even if the pure Core unwinds.
/// Deliberately no From conversion: callers must handle error and disposition.
#[must_use = "preserve both the protocol error and original diagnostic disposition"]
#[derive(Debug)]
pub(crate) struct DiagnosticReadRejection {
    error: TaskExecutionError,
    disposal: Option<DiagnosticDisposal>,
}
impl DiagnosticReadRejection {
    pub(crate) fn into_parts(self) -> (TaskExecutionError, Option<DiagnosticDisposal>) {
        (self.error, self.disposal)
    }
}
#[derive(Debug)]
struct FrozenDiagnostic {
    ready: AttemptComputationCut,
    closure: DiagnosticClosure,
    after: Option<TaskId>,
    tasks: Vec<(TaskIdentity, DiagnosticTaskObservation)>,
    sources: DiagnosticSourceAssembly,
}
#[derive(Debug)]
pub(crate) struct DiagnosticCollector {
    activation: AttemptActivationIdentity,
    root: TaskIdentity,
    enabled: bool,
    details: bool,
    task_summary: Option<crate::effect::TaskSummaryPublication>,
    ready: Option<AttemptComputationCut>,
    rows: BTreeMap<TaskId, TaskRow>,
    candidates: VecDeque<TaskIdentity>,
    unread: usize,
    pending: Option<PendingRead>,
    reads_closed: bool,
    selected: bool,
    frozen: Option<FrozenDiagnostic>,
}
impl DiagnosticCollector {
    #[cfg(test)]
    pub(crate) fn new(
        activation: AttemptActivationIdentity,
        root: TaskIdentity,
        enabled: bool,
        tasks: impl IntoIterator<Item = TaskIdentity>,
    ) -> Self {
        Self::with_details(activation, root, enabled, false, tasks)
    }

    pub(crate) fn with_details(
        activation: AttemptActivationIdentity,
        root: TaskIdentity,
        enabled: bool,
        details: bool,
        tasks: impl IntoIterator<Item = TaskIdentity>,
    ) -> Self {
        let rows = tasks
            .into_iter()
            .filter(|_| enabled || details)
            .map(|task| {
                (
                    task.task_id(),
                    TaskRow {
                        identity: task,
                        stop: None,
                        observation: DiagnosticTaskObservation::Missing(
                            DiagnosticMissing::TaskNotTerminal,
                        ),
                        started: false,
                    },
                )
            })
            .collect::<BTreeMap<_, _>>();
        let task_count = rows.len();
        Self {
            activation,
            root,
            enabled,
            details,
            task_summary: None,
            ready: None,
            unread: task_count,
            rows,
            candidates: VecDeque::with_capacity(task_count),
            pending: None,
            reads_closed: false,
            selected: false,
            frozen: None,
        }
    }
    pub(crate) fn begin(&mut self, ready: AttemptComputationCut) -> Result<(), TaskExecutionError> {
        if !self.enabled
            || ready.activation != self.activation
            || ready.root != self.root
            || self.ready.is_some_and(|original| original != ready)
        {
            return Err(TaskExecutionError::Schedule(
                "diagnostic readiness differs from its original activation, root or immutable cut"
                    .into(),
            ));
        }
        // Bind only. The first original convergence turn must supply its
        // actual cancellation fact before testing the diagnostic deadline.
        self.ready = Some(ready);
        Ok(())
    }
    /// Invoke before adopting this input's diagnostic result. A Ready RPC at
    /// the deadline cannot enter the immutable cut selected by that same turn.
    pub(crate) fn before_input(
        &mut self,
        now: MonotonicInstant,
        cancelled: bool,
        sources: &DiagnosticSourcesState,
    ) {
        let Some(ready) = self.ready else {
            return;
        };
        if self.selected {
            return;
        }
        let closure = if cancelled {
            Some(DiagnosticClosure::Cancelled)
        } else if now.has_reached(ready.diagnostic_deadline) {
            Some(DiagnosticClosure::ObservationDeadline)
        } else {
            None
        };
        if let Some(closure) = closure {
            self.freeze(now, closure, sources);
        }
    }
    /// Admit only the first actual-stop observation from the original stream.
    pub(crate) fn observe_actual_stop(
        &mut self,
        receipt: TaskFinalCounters,
    ) -> Result<(), TaskExecutionError> {
        if (!self.enabled && !self.details) || self.reads_closed {
            return Ok(());
        }
        let identity = receipt.identity();
        let row = self
            .rows
            .get_mut(&identity.task_id())
            .ok_or(TaskExecutionError::UnknownOperation)?;
        if row.identity != identity {
            return Err(TaskExecutionError::UnknownOperation);
        }
        if row.started && row.stop.is_none() {
            return Ok(());
        }
        let key = receipt.final_info_key();
        match row.stop {
            Some(original) if original != key => {
                return Err(TaskExecutionError::Schedule(
                    "the Task changed its first actual-stop diagnostic address".into(),
                ));
            }
            Some(_) => return Ok(()),
            None => {}
        }
        row.stop = Some(key);
        self.candidates.push_back(identity);
        if !self.selected {
            row.observation = DiagnosticTaskObservation::Missing(DiagnosticMissing::NotRead);
        }
        Ok(())
    }

    pub(crate) fn unavailable(&mut self, task: TaskIdentity) {
        if let Some(row) = self.rows.get_mut(&task.task_id())
            && row.stop.is_none()
            && !row.started
        {
            row.started = true;
            self.unread -= 1;
        }
    }
    pub(crate) fn profile_requested(&self) -> bool {
        self.enabled
    }
    pub(crate) fn observes_statement_details(&self) -> bool {
        self.details
    }

    pub(crate) fn read_ready(&self) -> bool {
        (self.details || self.ready.is_some())
            && !self.reads_closed
            && self.pending.is_none()
            && !self.candidates.is_empty()
    }

    pub(crate) fn take_task_summary(&mut self) -> Option<crate::effect::TaskSummaryPublication> {
        self.task_summary.take()
    }

    pub(crate) fn deadline(&self) -> Option<MonotonicInstant> {
        if self.selected {
            return None;
        }
        self.ready.map(|ready| ready.diagnostic_deadline)
    }

    #[cfg(test)]
    pub(crate) fn requires_snapshot(&self) -> bool {
        self.ready.is_some()
    }

    pub(crate) fn next_read(
        &mut self,
        request: AttemptRequestToken,
    ) -> Option<DiagnosticReadRequest> {
        if !self.read_ready() {
            return None;
        }
        let deadline = self
            .ready
            .filter(|_| !self.selected)
            .map(|ready| ready.diagnostic_deadline);
        let task = self
            .candidates
            .pop_front()
            .expect("original actual-stop candidate");
        let row = self.rows.get_mut(&task.task_id()).expect("frozen Task row");
        assert!(!row.started, "each original Task is read once");
        row.started = true;
        if !self.selected {
            row.observation = DiagnosticTaskObservation::Missing(DiagnosticMissing::ReadPending);
        }
        let key = row.stop.expect("original actual-stop address");
        self.unread -= 1;
        self.pending = Some(PendingRead {
            request,
            key,
            result_received: false,
            exited: false,
        });
        Some(DiagnosticReadRequest {
            request,
            task,
            key,
            deadline,
        })
    }
    fn disposal(
        &self,
        request: AttemptRequestToken,
        task: TaskIdentity,
        result: DiagnosticRead,
    ) -> Option<DiagnosticDisposal> {
        let DiagnosticRead::Available(info) = result else {
            return None;
        };
        let adopted = self
            .rows
            .get(&info.reference.task().task_id())
            .is_some_and(|row| {
                row.identity == info.reference.task()
                    && row.observation == DiagnosticTaskObservation::Available(info.reference)
            });
        (!adopted).then_some(DiagnosticDisposal {
            request,
            task,
            information: info.reference,
        })
    }
    pub(crate) fn result(
        &mut self,
        request: AttemptRequestToken,
        task: TaskIdentity,
        result: DiagnosticRead,
    ) -> Result<Option<DiagnosticDisposal>, DiagnosticReadRejection> {
        let reference_matches = match &result {
            DiagnosticRead::Available(info) => {
                info.reference.request() == request && info.reference.task() == task
            }
            _ => true,
        };
        let matches = reference_matches
            && self.pending.as_ref().is_some_and(|pending| {
                pending.request == request
                    && pending.key.identity() == task
                    && !pending.result_received
            });
        if !matches {
            return Err(DiagnosticReadRejection {
                error: TaskExecutionError::UnknownOperation,
                disposal: self.disposal(request, task, result),
            });
        }
        use crate::effect::TaskSummaryPublication;
        let key = self
            .pending
            .as_ref()
            .expect("original read correlation")
            .key;
        let keep_for_profile = self.enabled && !self.selected;
        let (observation, publication, discarded) = match result {
            DiagnosticRead::Available(info) if verify_final_info_key(key, info.key).is_ok() => {
                let reference = info.reference;
                (
                    DiagnosticTaskObservation::Available(reference),
                    self.details.then_some(TaskSummaryPublication::Available {
                        reference,
                        retain_for_profile: keep_for_profile,
                    }),
                    (!self.details && !keep_for_profile).then_some(DiagnosticDisposal {
                        request,
                        task,
                        information: reference,
                    }),
                )
            }
            DiagnosticRead::Available(info) => (
                DiagnosticTaskObservation::Missing(DiagnosticMissing::StopVersionMismatch),
                self.details.then_some(TaskSummaryPublication::Missing {
                    task,
                    reason: DiagnosticMissing::StopVersionMismatch,
                }),
                Some(DiagnosticDisposal {
                    request,
                    task,
                    information: info.reference,
                }),
            ),
            DiagnosticRead::Unavailable(outcome) => (
                DiagnosticTaskObservation::Missing(DiagnosticMissing::Unavailable(outcome)),
                self.details.then_some(TaskSummaryPublication::Missing {
                    task,
                    reason: DiagnosticMissing::Unavailable(outcome),
                }),
                None,
            ),
            DiagnosticRead::Failed(_) => (
                DiagnosticTaskObservation::Missing(DiagnosticMissing::ReadFailed),
                self.details.then_some(TaskSummaryPublication::Missing {
                    task,
                    reason: DiagnosticMissing::ReadFailed,
                }),
                None,
            ),
        };
        if !self.selected {
            self.rows
                .get_mut(&task.task_id())
                .expect("original Task remains until full cut")
                .observation = observation;
        }
        assert!(
            self.task_summary.is_none(),
            "only one original result awaits publication"
        );
        self.task_summary = publication;
        // A selected full cut ignores late data, while retaining the original
        // request correlation until its real capture exit is independently seen.
        let pending = self
            .pending
            .as_mut()
            .expect("same original read correlation");
        pending.result_received = true;
        if pending.exited {
            self.pending = None;
        }
        self.settle_reads();
        Ok(discarded)
    }
    pub(crate) fn actual_exit(
        &mut self,
        request: AttemptRequestToken,
    ) -> Result<(), TaskExecutionError> {
        let pending = self
            .pending
            .as_mut()
            .ok_or(TaskExecutionError::UnknownOperation)?;
        if pending.request != request || pending.exited {
            return Err(TaskExecutionError::UnknownOperation);
        }
        pending.exited = true;
        if pending.result_received {
            self.pending = None;
        }
        self.settle_reads();
        Ok(())
    }
    fn settle_reads(&mut self) {
        if self.enabled
            && self.unread == 0
            && self
                .pending
                .as_ref()
                .is_none_or(|read| read.result_received)
        {
            self.reads_closed = true;
        }
    }
    /// FrontierSettled is the full original snapshot condition, not merely
    /// the point at which the final-info reader stops accepting new reads.
    pub(crate) fn after_input(&mut self, now: MonotonicInstant, sources: &DiagnosticSourcesState) {
        self.settle_reads();
        if !self.selected
            && self.ready.is_some()
            && self.reads_closed
            && sources.info_resolved()
            && !sources.split_pending()
        {
            self.freeze(now, DiagnosticClosure::FrontierSettled, sources);
        }
    }
    fn freeze(
        &mut self,
        now: MonotonicInstant,
        closure: DiagnosticClosure,
        sources: &DiagnosticSourcesState,
    ) {
        assert!(!self.selected);
        self.selected = true;
        if !self.details {
            self.reads_closed = true;
        }
        // Retain the original metadata rows after selection/publication. A
        // duplicate reference cannot dispose an already adopted allocation.
        self.frozen = Some(FrozenDiagnostic {
            ready: self.ready.expect("original accepted readiness"),
            closure,
            tasks: Vec::with_capacity(self.rows.len()),
            after: None,
            sources: DiagnosticSourceAssembly::new(sources.freeze(now)),
        });
    }
    /// Failed/unstarted convergence has no readiness window to invent.
    /// Existing reads, if any, keep their original result and actual-exit legs.
    pub(crate) fn stop_starting(&mut self) {
        if !self.details {
            self.reads_closed = true;
        }
    }
    #[cfg(test)]
    pub(crate) fn reads_closed(&self) -> bool {
        self.reads_closed
    }
    #[cfg(test)]
    pub(crate) fn actual_reads_exited(&self) -> bool {
        self.pending.is_none()
    }
    #[cfg(test)]
    pub(crate) fn selected(&self) -> bool {
        self.selected
    }
    pub(crate) fn has_assembly_work(&self) -> bool {
        self.frozen
            .as_ref()
            .is_some_and(|cut| cut.tasks.len() < self.rows.len() || !cut.sources.complete())
    }
    pub(crate) fn advance(&mut self, sources: &DiagnosticSourcesState) -> bool {
        let Some(cut) = self.frozen.as_mut() else {
            return false;
        };
        if cut.tasks.len() < self.rows.len() {
            let (&task, row) = match cut.after {
                None => self.rows.first_key_value(),
                Some(after) => self
                    .rows
                    .range((std::ops::Bound::Excluded(after), std::ops::Bound::Unbounded))
                    .next(),
            }
            .expect("selected original Task row");
            cut.after = Some(task);
            cut.tasks.push((row.identity, row.observation));
            return true;
        }
        cut.sources.advance(sources)
    }
    pub(crate) fn take_publication(&mut self) -> Option<DiagnosticPublication> {
        if self.has_assembly_work() {
            return None;
        }
        let cut = self.frozen.take()?;
        Some(DiagnosticPublication {
            ready: cut.ready,
            closure: cut.closure,
            tasks: cut.tasks,
            sources: cut
                .sources
                .finish()
                .expect("charged Source assembly is complete"),
        })
    }
}

#[cfg(test)]
mod tests;
