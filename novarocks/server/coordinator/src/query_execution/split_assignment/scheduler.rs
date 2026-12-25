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

//! The per-round split-assignment scheduler.
//!
//! Each scan keeps the splits it has not placed yet. A split goes to the task
//! with the least outstanding weight among those with window space. Tasks are
//! sent to and sealed independently, with at most one update in flight each.
//! Every admitted task — including one that receives no work at all — is told
//! no-more-splits so it can finish.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::query_execution::artifact::FragmentId;
use novarocks_cluster_types::UniqueId;
use novarocks_execution_types::QueryId;
use novarocks_rpc_codec::connector_read::{ConnectorReadCodecError, quote_target};
use novarocks_rpc_codec::lifecycle::QueryExecutionId;

use novarocks_connector_api::connector::ConnectorReadWireEncoder;

use super::super::connector_domain::{
    MeasuredSplit, PlanNodeAssignmentState, SplitAssignmentError, SplitUpdateSource,
};
use super::transport::{TaskUpdateOutcome, TaskUpdateTicket, TaskUpdateTransport};

mod target;

use target::{Seal, TargetScan};

/// Which scan of a plan a split source, its admitted tasks and its encoder
/// belong to.
///
/// A node id alone names a scan only while node ids are unique across a whole
/// plan. They are unique within a fragment, and a plan that numbers its nodes
/// per fragment -- every completed physical plan -- has one node 0 per
/// fragment, so keying by the node alone merges two scans into one entry and
/// hands one of them no work at all.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct ScanNodeKey {
    fragment_id: FragmentId,
    plan_node_id: i32,
}

impl ScanNodeKey {
    pub(crate) const fn new(fragment_id: FragmentId, plan_node_id: i32) -> Self {
        Self {
            fragment_id,
            plan_node_id,
        }
    }

    /// The node id this scan carries inside its own fragment, which is what a
    /// task update names.
    pub(crate) const fn plan_node_id(&self) -> i32 {
        self.plan_node_id
    }
}

impl fmt::Display for ScanNodeKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "fragment {} node {}",
            self.fragment_id, self.plan_node_id
        )
    }
}

/// The one round-owned stop authority. Its atomic keeps every event-driven
/// owner on the same monotonic stop fact without adding a blocking waiter.
#[derive(Clone, Default)]
pub(crate) struct SplitAssignmentStop {
    stopped: Arc<AtomicBool>,
}

impl SplitAssignmentStop {
    pub(crate) fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
    }

    pub(crate) fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }
}

/// One admitted task this scheduler may assign work to.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct AssignmentTarget {
    pub(crate) worker_index: usize,
    pub(crate) task_key: UniqueId,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum SplitAssignmentSchedulerError {
    /// The scheduler was closed; a caller must not keep assigning.
    Closed,
    DeferredOpen {
        scan: ScanNodeKey,
        cause: crate::query_execution::contract::DistributedQueryError,
    },
    /// One original source's close author projected this fact before retiring
    /// its raw error/panic payload on the original protected job.
    SourceClose {
        scan: ScanNodeKey,
        fact: novarocks_execution_types::failure::FailureFact,
        detail: novarocks_execution_types::SafeDetail,
    },
    /// Neutral facts projected before the original enumeration job retires
    /// its raw Connector error or panic payload.
    SourceEnumeration {
        scan: ScanNodeKey,
        fact: novarocks_execution_types::failure::FailureFact,
        detail: novarocks_execution_types::SafeDetail,
    },
    /// The original executor refused or lost its worker. Preserve the same
    /// typed thread creation, source contract, or worker failure.
    Executor(novarocks_failure_types::SharedFailureCause),
    /// No admitted task exists for this plan node, so a split has nowhere to
    /// go. Failing closed is required: silently dropping it would produce a
    /// query that returns fewer rows than it should.
    NoAdmittedTask {
        scan: ScanNodeKey,
    },
    Assignment(SplitAssignmentError),
    Codec(ConnectorReadCodecError),
    Transport {
        target: AssignmentTarget,
        detail: String,
    },
    Rejected {
        target: AssignmentTarget,
        reason: String,
        detail: String,
    },
    /// The connector's own enumeration failed. It is never retried blindly:
    /// re-enumerating could produce a different split set for the same pinned
    /// snapshot only if something is wrong, and silently continuing would drop
    /// work.
    SplitSource {
        /// Which scan failed, or none when the round itself did.
        scan: Option<ScanNodeKey>,
        detail: String,
    },
}

impl fmt::Display for SplitAssignmentSchedulerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DeferredOpen { scan, cause } => {
                write!(formatter, "opening split source at {scan}: {cause}")
            }
            Self::SourceEnumeration { scan, detail, .. } => write!(
                formatter,
                "enumerating split source at {scan}: {}",
                detail.as_str()
            ),
            Self::SourceClose { scan, detail, .. } => write!(
                formatter,
                "closing split source at {scan}: {}",
                detail.as_str()
            ),
            Self::Executor(cause) => write!(formatter, "split executor: {cause}"),
            Self::Closed => formatter.write_str("split assignment scheduler is closed"),
            Self::NoAdmittedTask { scan } => write!(
                formatter,
                "scan at {scan} has no admitted task to receive splits"
            ),
            Self::Codec(error) => write!(formatter, "{error}"),
            Self::Assignment(error) => write!(formatter, "{error}"),
            Self::Transport { target, detail } => write!(
                formatter,
                "task update to backend {} failed: {detail}",
                target.worker_index
            ),
            Self::Rejected {
                target,
                reason,
                detail,
            } => write!(
                formatter,
                "backend {} rejected a task update ({reason}): {detail}",
                target.worker_index
            ),
            Self::SplitSource { scan, detail } => match scan {
                Some(scan) => write!(
                    formatter,
                    "split enumeration for the scan at {scan} failed: {detail}"
                ),
                None => write!(formatter, "split assignment failed: {detail}"),
            },
        }
    }
}

impl std::error::Error for SplitAssignmentSchedulerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::DeferredOpen { cause, .. } => Some(cause),
            Self::Executor(cause) => Some(cause),
            Self::Codec(cause) => Some(cause),
            _ => None,
        }
    }
}

impl SplitAssignmentSchedulerError {
    pub(crate) fn execution_failure(
        &self,
    ) -> Option<novarocks_query::execution_error::ExecutionFailureInput> {
        use novarocks_query::execution_error::{ExecutionFailureInput, ExecutionFailureSite};
        match self {
            Self::DeferredOpen { cause, .. } => Some(cause.clone().into_execution_failure_input()),
            Self::Codec(error) => {
                use novarocks_failure_types::FailureProjection;
                Some(ExecutionFailureInput::new(
                    error.failure_fact(),
                    novarocks_execution_types::SafeDetail::truncating(&error.to_string()),
                    ExecutionFailureSite::Coordinator,
                ))
            }
            Self::Executor(cause) => {
                use novarocks_failure_types::FailureProjection;
                Some(ExecutionFailureInput::new(
                    cause.failure_fact(),
                    novarocks_execution_types::SafeDetail::truncating(cause.detail()),
                    ExecutionFailureSite::Coordinator,
                ))
            }
            Self::SourceClose { fact, detail, .. }
            | Self::SourceEnumeration { fact, detail, .. } => Some(ExecutionFailureInput::new(
                *fact,
                detail.clone(),
                ExecutionFailureSite::Coordinator,
            )),
            _ => None,
        }
    }
}

impl From<SplitAssignmentError> for SplitAssignmentSchedulerError {
    fn from(error: SplitAssignmentError) -> Self {
        Self::Assignment(error)
    }
}

/// One scan's undelivered input, before any task was chosen for it.
struct ScanAssignment {
    /// Admitted tasks, frozen before the first round.
    targets: Vec<AssignmentTarget>,
    /// Enumerated splits that no target had room for yet.
    suffix: VecDeque<MeasuredSplit>,
    /// The source is exhausted and its close succeeded.
    source_ended: bool,
    /// Where the search for the lightest target starts, so ties rotate.
    next_target: usize,
}

impl ScanAssignment {
    fn is_exhausted(&self) -> bool {
        self.source_ended && self.suffix.is_empty()
    }
}

struct InFlight {
    ticket: TaskUpdateTicket,
    scan: ScanNodeKey,
    sealed: bool,
}

/// One task's scans share a single update slot.
#[derive(Default)]
struct TaskSplitState {
    scans: BTreeMap<ScanNodeKey, TargetScan>,
    /// Placed and not yet reported dequeued, over every scan of this task.
    outstanding_weight: u64,
    sequences: PlanNodeAssignmentState,
    in_flight: Option<InFlight>,
    /// The scan that sent last. The next update starts looking after it.
    last_sent: Option<ScanNodeKey>,
}

impl TaskSplitState {
    fn retire(&mut self, scan: ScanNodeKey) {
        let state = self.scans.get_mut(&scan).expect("frozen target scan");
        self.outstanding_weight -= state.retire();
    }

    fn retire_all(&mut self) {
        for state in self.scans.values_mut() {
            self.outstanding_weight -= state.retire();
        }
    }

    fn place(
        &mut self,
        scan: ScanNodeKey,
        split: MeasuredSplit,
    ) -> Result<&mut TargetScan, SplitAssignmentSchedulerError> {
        let state = self.scans.get_mut(&scan).expect("frozen target scan");
        self.outstanding_weight += state.place(split)?;
        Ok(state)
    }

    /// The next scan with something to send, after the one that sent last.
    fn next_to_send(
        &self,
        assignments: &BTreeMap<ScanNodeKey, ScanAssignment>,
    ) -> Option<ScanNodeKey> {
        use std::ops::Bound::{Excluded, Unbounded};
        let ready = |(scan, state): (&ScanNodeKey, &TargetScan)| {
            (state.is_needed()
                && state.latest.is_some()
                && (!state.pending().is_empty()
                    || (state.seal == Seal::Open && assignments[scan].is_exhausted())))
            .then_some(*scan)
        };
        let Some(last) = self.last_sent else {
            return self.scans.iter().find_map(ready);
        };
        self.scans
            .range((Excluded(last), Unbounded))
            .chain(self.scans.range(..=last))
            .find_map(ready)
    }
}

/// The coordinator-side scheduler for one execution round.
pub(crate) struct SplitAssignmentScheduler {
    execution_id: QueryExecutionId,
    transport: Arc<dyn TaskUpdateTransport>,
    scans: BTreeMap<ScanNodeKey, ScanAssignment>,
    tasks: BTreeMap<AssignmentTarget, TaskSplitState>,
    encoders: BTreeMap<ScanNodeKey, Arc<dyn ConnectorReadWireEncoder>>,
    closed: bool,
    stop: SplitAssignmentStop,
}

impl SplitAssignmentScheduler {
    pub(crate) fn new(
        execution_id: QueryExecutionId,
        transport: Arc<dyn TaskUpdateTransport>,
        targets: BTreeMap<ScanNodeKey, Vec<AssignmentTarget>>,
        encoders: BTreeMap<ScanNodeKey, Arc<dyn ConnectorReadWireEncoder>>,
        stop: SplitAssignmentStop,
    ) -> Self {
        let mut tasks = BTreeMap::<_, TaskSplitState>::new();
        for (scan, targets) in &targets {
            for target in targets {
                tasks
                    .entry(target.clone())
                    .or_default()
                    .scans
                    .insert(*scan, TargetScan::default());
            }
        }
        let scans = targets
            .into_iter()
            .map(|(scan, targets)| {
                let assignment = ScanAssignment {
                    next_target: first_target(execution_id.query_id(), scan, targets.len()),
                    targets,
                    suffix: VecDeque::new(),
                    source_ended: false,
                };
                (scan, assignment)
            })
            .collect();
        Self {
            execution_id,
            transport,
            scans,
            tasks,
            encoders,
            closed: false,
            stop,
        }
    }

    fn target_scans(&self, scan: ScanNodeKey) -> impl Iterator<Item = &TargetScan> {
        self.scans
            .get(&scan)
            .into_iter()
            .flat_map(|assignment| &assignment.targets)
            .map(move |target| &self.tasks[target].scans[&scan])
    }

    /// Whether an update is in flight or a scan still holds something to place,
    /// send or seal. A source that is merely quiet does not count.
    pub(crate) fn delivery_in_progress(&self) -> bool {
        self.tasks.values().any(|task| task.in_flight.is_some())
            || self.scans.keys().any(|scan| self.has_undelivered(*scan))
    }

    fn has_undelivered(&self, scan: ScanNodeKey) -> bool {
        let Some(assignment) = self.scans.get(&scan) else {
            return false;
        };
        !assignment.suffix.is_empty()
            || self
                .target_scans(scan)
                .any(|state| !state.pending().is_empty())
            || (assignment.source_ended && !self.is_terminal_for(scan))
    }

    /// Whether every target of this scan confirmed its seal or stopped needing
    /// the scan, so there is nothing left to pump.
    pub(crate) fn is_terminal_for(&self, scan: ScanNodeKey) -> bool {
        self.scans
            .get(&scan)
            .is_some_and(ScanAssignment::is_exhausted)
            && self.target_scans(scan).all(TargetScan::is_settled)
    }

    /// A closed queue stops only its own scan, even when other scans share the
    /// same task. A scan without targets keeps its demand and fails on arrival.
    pub(crate) fn has_demand(&self, scan: ScanNodeKey) -> bool {
        self.scans
            .get(&scan)
            .is_none_or(|assignment| assignment.targets.is_empty())
            || self.target_scans(scan).any(TargetScan::is_needed)
    }

    /// Whether the next batch of this scan may be requested. At most one batch
    /// waits with the scan while every window is full.
    pub(crate) fn can_fetch(&self, scan: ScanNodeKey) -> bool {
        self.has_demand(scan)
            && self
                .scans
                .get(&scan)
                .is_none_or(|assignment| assignment.suffix.is_empty() && !assignment.source_ended)
    }

    pub(crate) fn install_deferred_encoder(
        &mut self,
        scan: ScanNodeKey,
        encoder: Arc<dyn ConnectorReadWireEncoder>,
    ) {
        assert!(
            self.scans
                .get(&scan)
                .is_some_and(|assignment| !assignment.targets.is_empty())
        );
        assert!(self.encoders.insert(scan, encoder).is_none());
    }

    pub(crate) fn start_empty_scope_delivery(
        &mut self,
        scan: ScanNodeKey,
    ) -> Result<(), SplitAssignmentSchedulerError> {
        self.accept_batch(scan, Vec::new(), true)?;
        let query = self.execution_id.query_id();
        let attempt = self.execution_id.attempt_id();
        tracing::info!(
            marker = novarocks_observation_markers::MV_AGGREGATE_SCOPE_SCAN_SKIPPED,
            execution_id = %format_args!("{}:{}:{}", query.high(), query.low(), attempt.get()),
            fragment_id = scan.fragment_id,
            plan_node_id = scan.plan_node_id,
            "the authorized empty scope skipped opening the scan"
        );
        Ok(())
    }

    /// Takes over one enumerated batch. `source_ended` means the source is
    /// exhausted and its close succeeded.
    pub(crate) fn accept_batch(
        &mut self,
        scan: ScanNodeKey,
        splits: Vec<MeasuredSplit>,
        source_ended: bool,
    ) -> Result<(), SplitAssignmentSchedulerError> {
        if self.closed {
            return Err(SplitAssignmentSchedulerError::Closed);
        }
        let assignment = self
            .scans
            .get_mut(&scan)
            .filter(|assignment| !assignment.targets.is_empty())
            .ok_or(SplitAssignmentSchedulerError::NoAdmittedTask { scan })?;
        if assignment.source_ended {
            return Err(SplitAssignmentError::AlreadyTerminal {
                plan_node_id: scan.plan_node_id(),
            }
            .into());
        }
        assignment.suffix.extend(splits);
        assignment.source_ended = source_ended;
        Ok(())
    }

    /// Runs one round without blocking and reports whether anything moved.
    ///
    /// Accepted progress matters even when nothing is outstanding: it frees
    /// window space and reveals targets that stopped needing a scan.
    pub(crate) fn drive_delivery(&mut self) -> Result<bool, SplitAssignmentSchedulerError> {
        if self.closed || self.stop.is_stopped() {
            return Err(SplitAssignmentSchedulerError::Closed);
        }
        let settled = self.settle_updates()?;
        let progressed = self.adopt_progress()?;
        let placed = self.place_suffixes()?;
        let sent = self.send_updates()?;
        #[cfg(novarocks_dev_controls)]
        self.report_pauses();
        Ok(settled || progressed || placed || sent)
    }

    fn settle_updates(&mut self) -> Result<bool, SplitAssignmentSchedulerError> {
        let mut changed = false;
        for (target, task) in &mut self.tasks {
            // The attempt still owns an unsettled update. Its submission may be
            // queued or backing off before any RPC is active.
            let Some(outcome) = task
                .in_flight
                .as_ref()
                .and_then(|update| self.transport.poll(update.ticket, &self.stop))
            else {
                continue;
            };
            let update = task.in_flight.take().expect("the polled update");
            changed = true;
            match outcome {
                Ok(TaskUpdateOutcome::Accepted(answer)) if answer.no_demand => {
                    task.retire(update.scan);
                }
                Ok(TaskUpdateOutcome::Accepted(_)) => {
                    if update.sealed {
                        task.scans
                            .get_mut(&update.scan)
                            .expect("frozen target scan")
                            .seal = Seal::Confirmed;
                    }
                }
                Ok(TaskUpdateOutcome::Rejected { reason, detail }) => {
                    return Err(SplitAssignmentSchedulerError::Rejected {
                        target: target.clone(),
                        reason,
                        detail,
                    });
                }
                Ok(TaskUpdateOutcome::DestinationFinished { detail }) => {
                    tracing::debug!(
                        target = ?target,
                        detail = %detail,
                        "split delivery stopped for a destination that already finished"
                    );
                    task.retire_all();
                }
                Err(error) => {
                    return Err(SplitAssignmentSchedulerError::Transport {
                        target: target.clone(),
                        detail: error.detail().to_owned(),
                    });
                }
            }
        }
        Ok(changed)
    }

    fn adopt_progress(&mut self) -> Result<bool, SplitAssignmentSchedulerError> {
        let mut changed = false;
        for (target, task) in &mut self.tasks {
            let mut finished = false;
            for (scan, state) in &mut task.scans {
                if !state.is_needed() {
                    continue;
                }
                let node = scan.plan_node_id();
                let Some(progress) = self.transport.progress(target, node) else {
                    continue;
                };
                if progress.terminal {
                    finished = true;
                    break;
                }
                let queue = *progress
                    .queues
                    .iter()
                    .find(|queue| queue.plan_node_id.get() == node)
                    .ok_or_else(|| SplitAssignmentSchedulerError::SplitSource {
                        scan: Some(*scan),
                        detail: "installed split target omitted a bound scan node".into(),
                    })?;
                let released = if queue.closed {
                    changed = true;
                    state.retire()
                } else {
                    state.release_through(queue.dequeued_through)
                };
                changed |= released > 0;
                task.outstanding_weight -= released;
                state.latest = Some((progress, queue));
            }
            if finished {
                task.retire_all();
                changed = true;
            }
        }
        Ok(changed)
    }

    /// Gives each split of every suffix to the target with the least
    /// outstanding weight among those with room. A target whose update is
    /// unacknowledged stays eligible: the query needs it to finish anyway.
    fn place_suffixes(&mut self) -> Result<bool, SplitAssignmentSchedulerError> {
        let mut changed = false;
        for (scan, assignment) in &mut self.scans {
            if assignment.suffix.is_empty() {
                continue;
            }
            let count = assignment.targets.len();
            if !assignment
                .targets
                .iter()
                .any(|target| self.tasks[target].scans[scan].is_needed())
            {
                assignment.suffix.clear();
                changed = true;
                continue;
            }
            while !assignment.suffix.is_empty() {
                let lightest = (0..count)
                    .map(|offset| (assignment.next_target + offset) % count)
                    .filter_map(|index| {
                        let task = &self.tasks[&assignment.targets[index]];
                        let state = &task.scans[scan];
                        (state.is_needed() && state.has_room())
                            .then_some((task.outstanding_weight, index))
                    })
                    // The first of equal weights wins, which rotates ties.
                    .min_by_key(|(weight, _)| *weight);
                let Some((_, index)) = lightest else {
                    break;
                };
                let split = assignment.suffix.pop_front().expect("nonempty suffix");
                let state = self
                    .tasks
                    .get_mut(&assignment.targets[index])
                    .expect("frozen target")
                    .place(*scan, split)?;
                #[cfg(novarocks_dev_controls)]
                if std::mem::take(&mut state.pause_reported) {
                    observe_wait(
                        &*self.transport,
                        novarocks_observation_markers::TASK_SPLIT_WINDOW_RESUME,
                        state,
                        assignment.suffix.len(),
                    );
                }
                #[cfg(not(novarocks_dev_controls))]
                let _ = state;
                assignment.next_target = (index + 1) % count;
                changed = true;
            }
        }
        Ok(changed)
    }

    /// Starts one update on every task whose slot is free. The window was
    /// already applied at placement, so only the message limit cuts a prefix.
    fn send_updates(&mut self) -> Result<bool, SplitAssignmentSchedulerError> {
        let mut changed = false;
        for (target, task) in &mut self.tasks {
            if task.in_flight.is_some() {
                continue;
            }
            let Some(scan) = task.next_to_send(&self.scans) else {
                continue;
            };
            let node = scan.plan_node_id();
            let encoder = self.encoders.get(&scan).ok_or_else(|| {
                SplitAssignmentSchedulerError::SplitSource {
                    scan: Some(scan),
                    detail: "missing exact connector read encoder".into(),
                }
            })?;
            let state = task.scans.get_mut(&scan).expect("frozen target scan");
            let (progress, queue) = state.latest.as_ref().expect("an installed target");
            let count = state.pending().len();
            let first = if count == 0 {
                0
            } else {
                task.sequences.preview(node, queue.received_through)?
            };
            first
                .checked_add(count as u64)
                .ok_or(SplitAssignmentError::SequenceOverflow { plan_node_id: node })?;
            let quote = quote_target(
                progress.task,
                queue.plan_node_id,
                progress.operation_limit,
                progress.update_wait,
                first,
                state.pending().iter().map(MeasuredSplit::encoded_len),
                self.scans[&scan].is_exhausted(),
            )
            .map_err(SplitAssignmentSchedulerError::Codec)?;
            #[cfg(novarocks_dev_controls)]
            self.transport.observe_window(
                novarocks_observation_markers::TASK_SPLIT_WINDOW_SEND,
                progress,
                *queue,
                Some(&super::transport::WindowDecision {
                    occupancy: state.occupancy(self.scans[&scan].suffix.len()),
                    send: Some(super::transport::WindowSend::new(
                        first,
                        &quote,
                        state.pending(),
                    )),
                }),
            );
            let (identity, node) = (progress.task, queue.plan_node_id);
            let sealed = quote.sealed;
            let offer = task.sequences.issue(node, first, quote.splits, sealed)?;
            let splits = state.issue(first, quote.splits);
            if sealed {
                state.seal = Seal::Sent;
            }
            let request = Arc::new(SplitUpdateSource::new(
                identity,
                node,
                offer,
                splits,
                quote.assignment_bytes,
                Arc::clone(encoder),
            ));
            let ticket = self
                .transport
                .begin(self.execution_id, target, &request)
                .map_err(|error| SplitAssignmentSchedulerError::Transport {
                    target: target.clone(),
                    detail: error.detail().to_owned(),
                })?;
            task.in_flight = Some(InFlight {
                ticket,
                scan,
                sealed,
            });
            task.last_sent = Some(scan);
            changed = true;
        }
        Ok(changed)
    }

    /// Reports each installed target that holds a suffix back, once per wait. A
    /// target can fill up before it is installed, so this checks every round.
    #[cfg(novarocks_dev_controls)]
    fn report_pauses(&mut self) {
        for (scan, assignment) in &self.scans {
            if assignment.suffix.is_empty() {
                continue;
            }
            for target in &assignment.targets {
                let state = self
                    .tasks
                    .get_mut(target)
                    .and_then(|task| task.scans.get_mut(scan))
                    .expect("frozen target scan");
                if state.pause_reported
                    || !state.is_needed()
                    || state.has_room()
                    || state.latest.is_none()
                {
                    continue;
                }
                state.pause_reported = true;
                observe_wait(
                    &*self.transport,
                    novarocks_observation_markers::TASK_SPLIT_WINDOW_PAUSE,
                    state,
                    assignment.suffix.len(),
                );
            }
        }
    }

    /// Close the round.
    ///
    /// Idempotent. No assignment may be produced or sent after close.
    pub(crate) fn close(&mut self) {
        self.closed = true;
        self.scans.clear();
        self.tasks.clear();
        self.stop.stop();
    }
}

/// Spreads the first split of small scans over the targets. Tasks are placed in
/// the same worker order for every query, so a fixed start would send every
/// single-split scan to one worker. The same query always starts at the same
/// target.
fn first_target(query: QueryId, scan: ScanNodeKey, targets: usize) -> usize {
    // SplitMix64 over the identities.
    let mixed = [
        query.high() as u64,
        query.low() as u64,
        u64::from(scan.fragment_id),
        scan.plan_node_id as u64,
    ]
    .into_iter()
    .fold(0u64, |state, word| {
        let mut value = (state ^ word).wrapping_add(0x9e3779b97f4a7c15);
        value = (value ^ (value >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94d049bb133111eb);
        value ^ (value >> 31)
    });
    (mixed % targets.max(1) as u64) as usize
}

#[cfg(novarocks_dev_controls)]
fn observe_wait(
    transport: &dyn TaskUpdateTransport,
    marker: &'static str,
    state: &TargetScan,
    suffix: usize,
) {
    let (progress, queue) = state.latest.as_ref().expect("an installed target");
    transport.observe_window(
        marker,
        progress,
        *queue,
        Some(&super::transport::WindowDecision {
            occupancy: state.occupancy(suffix),
            send: None,
        }),
    );
}

#[cfg(test)]
mod tests;
