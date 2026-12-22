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
//! It pulls bounded batches from one split source at a time, spreads them over
//! already admitted tasks by split weight, and keeps at most one update in
//! flight per task. Every admitted task — including one that receives no work
//! at all — is told no-more-splits so it can finish.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::query_execution::artifact::FragmentId;
use novarocks_cluster_types::UniqueId;
use novarocks_execution_types::{PlanNodeId, SplitProgress};
use novarocks_rpc_codec::connector_read::{
    ConnectorReadCodecError, ConnectorReadEncoder, quote_target,
};
use novarocks_rpc_codec::lifecycle::QueryExecutionId;

use novarocks_connector_api::connector::ConnectorReadWireEncoder;

use super::super::connector_domain::{PlanNodeAssignmentState, Split, SplitAssignmentError};
use super::transport::{TaskUpdateOutcome, TaskUpdateTicket, TaskUpdateTransport};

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
    DeliveryInProgress,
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
            Self::DeliveryInProgress => {
                formatter.write_str("a split assignment delivery is already in progress")
            }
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

/// Per-scan completion state in the original split-assignment scheduler.
pub(crate) struct SplitSourceState {
    scan: ScanNodeKey,
    finished: bool,
}

impl SplitSourceState {
    pub(crate) const fn scan(&self) -> ScanNodeKey {
        self.scan
    }

    pub(crate) const fn is_finished(&self) -> bool {
        self.finished
    }
}

/// Per-task send state.
#[derive(Debug, Default)]
struct TaskSplitState {
    /// Assigned weight so far, used to spread work rather than to bound it.
    assigned_weight: u64,
    windows: BTreeMap<i32, NodeWindow>,
    /// One update at a time: a scheduler waits for the acknowledgement before it
    /// sends the next, so a slow task cannot accumulate unbounded work.
    in_flight: bool,
    /// This destination finished before a delivery reached it, so it needs
    /// nothing more. Kept per task rather than per round: the other
    /// destinations of the same round are still consuming.
    finished: bool,
}

/// The snapshot and these unique, not-yet-covered sends are disjoint.
/// A receipt settles an operation but cannot tell which queue state it saw.
// Design: ADR-0347 (docs/adr/ADR-0347-share-equality-indexes-per-scan-and-pace-split-delivery-by-queue-progress.md)
#[derive(Debug, Default)]
struct NodeWindow {
    uncovered: VecDeque<(u64, u64)>,
    paused: bool,
    no_demand: bool,
}

impl NodeWindow {
    fn reconcile(
        &mut self,
        queue: SplitProgress,
    ) -> Result<SplitProgress, SplitAssignmentSchedulerError> {
        while self
            .uncovered
            .front()
            .is_some_and(|(seq, _)| Some(*seq) <= queue.received_through)
        {
            self.uncovered.pop_front();
        }
        let mut used = queue;
        let overflow = || SplitAssignmentSchedulerError::SplitSource {
            scan: None,
            detail: "split queue accounting overflow".into(),
        };
        used.queued_items = queue
            .queued_items
            .checked_add(self.uncovered.len() as u64)
            .ok_or_else(overflow)?;
        used.queued_bytes = self
            .uncovered
            .iter()
            .try_fold(queue.queued_bytes, |sum, (_, bytes)| {
                sum.checked_add(*bytes)
            })
            .ok_or_else(overflow)?;
        Ok(used)
    }

    fn prefix(used: SplitProgress, item_limit: u64, splits: &[Split]) -> usize {
        if used.queued_items >= item_limit || used.queued_bytes >= used.window_bytes {
            return 0;
        }
        let mut remaining = used.window_bytes - used.queued_bytes;
        let mut count = 0;
        for split in splits
            .iter()
            .take((item_limit - used.queued_items) as usize)
        {
            let bytes = split.split().facts().retained_size_in_bytes();
            if bytes > remaining {
                // Permit one oversize head only when no preceding item fits.
                return count.max(1);
            }
            remaining -= bytes;
            count += 1;
        }
        count
    }
}

struct PendingTaskUpdate {
    target: AssignmentTarget,
    ticket: TaskUpdateTicket,
}

struct PendingBatchDelivery {
    scan: ScanNodeKey,
    no_more_splits: bool,
    recipients: VecDeque<(AssignmentTarget, Vec<Split>)>,
    current: Option<PendingTaskUpdate>,
}

/// The coordinator-side scheduler for one execution round.
pub(crate) struct SplitAssignmentScheduler {
    execution_id: QueryExecutionId,
    transport: std::sync::Arc<dyn TaskUpdateTransport>,
    /// Admitted tasks per scan, frozen before the Init barrier.
    tasks: BTreeMap<ScanNodeKey, Vec<AssignmentTarget>>,
    sequences: BTreeMap<AssignmentTarget, PlanNodeAssignmentState>,
    task_split_state: BTreeMap<AssignmentTarget, TaskSplitState>,
    sources: Vec<SplitSourceState>,
    closed: bool,
    /// Splits the backends reported as still queued, above which the scheduler
    /// stops pulling new batches.
    max_queued_splits_per_task: u64,
    encoders: BTreeMap<ScanNodeKey, std::sync::Arc<dyn ConnectorReadWireEncoder>>,
    stop: SplitAssignmentStop,
    deliveries: VecDeque<PendingBatchDelivery>,
}

impl SplitAssignmentScheduler {
    pub(crate) fn new(
        execution_id: QueryExecutionId,
        transport: std::sync::Arc<dyn TaskUpdateTransport>,
        tasks: BTreeMap<ScanNodeKey, Vec<AssignmentTarget>>,
        max_queued_splits_per_task: u64,
        encoders: BTreeMap<ScanNodeKey, std::sync::Arc<dyn ConnectorReadWireEncoder>>,
        stop: SplitAssignmentStop,
    ) -> Self {
        let mut sequences = BTreeMap::new();
        let mut task_split_state = BTreeMap::new();
        for targets in tasks.values() {
            for target in targets {
                sequences
                    .entry(target.clone())
                    .or_insert_with(PlanNodeAssignmentState::new);
                task_split_state.entry(target.clone()).or_default();
            }
        }
        let sources = tasks
            .keys()
            .map(|scan| SplitSourceState {
                scan: *scan,
                finished: false,
            })
            .collect();
        Self {
            execution_id,
            transport,
            tasks,
            sequences,
            task_split_state,
            sources,
            closed: false,
            max_queued_splits_per_task,
            encoders,
            stop,
            deliveries: VecDeque::new(),
        }
    }

    pub(crate) fn delivery_in_progress(&self) -> bool {
        !self.deliveries.is_empty()
    }

    /// Whether this plan node has already sent its terminal marker to every
    /// admitted task, so there is nothing left to pump.
    pub(crate) fn is_terminal_for(&self, scan: ScanNodeKey) -> bool {
        self.sources
            .iter()
            .find(|source| source.scan() == scan)
            .is_some_and(SplitSourceState::is_finished)
    }

    /// A source cannot enumerate a second batch while its first is parked.
    /// Other sources, even on the same Task, keep their own turn.
    // With no snapshot the target can still consume. A closed queue stops
    // only its own scan, even when other nodes share the same Task.
    fn target_needs_scan(&self, target: &AssignmentTarget, node: i32) -> bool {
        let state = &self.task_split_state[target];
        if state.finished || state.windows.get(&node).is_some_and(|w| w.no_demand) {
            return false;
        }
        self.transport
            .progress(target, node)
            .is_none_or(|progress| {
                !progress.terminal
                    && !progress
                        .queues
                        .iter()
                        .any(|q| q.plan_node_id.get() == node && q.closed)
            })
    }

    pub(crate) fn has_demand(&self, scan: ScanNodeKey) -> bool {
        self.tasks.get(&scan).is_none_or(|targets| {
            targets.is_empty()
                || targets
                    .iter()
                    .any(|t| self.target_needs_scan(t, scan.plan_node_id()))
        })
    }

    pub(crate) fn is_backpressured(&self, scan: ScanNodeKey) -> bool {
        self.deliveries.iter().any(|delivery| delivery.scan == scan)
    }

    /// Distribute one batch over the admitted tasks of one scan.
    ///
    /// Placement is by accumulated weight so a heavy split does not crowd a
    /// task the way an equal split count would.
    pub(crate) fn distribute(
        &mut self,
        scan: ScanNodeKey,
        splits: Vec<Split>,
    ) -> Result<BTreeMap<AssignmentTarget, Vec<Split>>, SplitAssignmentSchedulerError> {
        if self.closed {
            return Err(SplitAssignmentSchedulerError::Closed);
        }
        let mut all_targets = self
            .tasks
            .get(&scan)
            .filter(|targets| !targets.is_empty())
            .ok_or(SplitAssignmentSchedulerError::NoAdmittedTask { scan })?
            .clone();
        let node = scan.plan_node_id();
        all_targets.retain(|target| self.target_needs_scan(target, node));
        if all_targets.is_empty() {
            return Ok(BTreeMap::new());
        }
        let mut targets = Vec::new();
        for target in &all_targets {
            let Some(progress) = self.transport.progress(target, node) else {
                continue;
            };
            let Some(queue) = progress
                .queues
                .iter()
                .find(|q| q.plan_node_id.get() == node)
            else {
                continue;
            };
            if progress.terminal || queue.closed {
                continue;
            }
            let state = self
                .task_split_state
                .get_mut(target)
                .expect("frozen target");
            let used = state.windows.entry(node).or_default().reconcile(*queue)?;
            if used.queued_items < self.max_queued_splits_per_task
                && used.queued_bytes < used.window_bytes
            {
                targets.push(target.clone());
            }
        }
        if targets.is_empty() {
            targets = all_targets;
        }
        let mut placement: BTreeMap<AssignmentTarget, Vec<Split>> = BTreeMap::new();
        for split in splits {
            // Heaviest-first would need the whole batch sorted; assigning each
            // split to the currently lightest task keeps the pass streaming and
            // still balances weight across a batch.
            let target = targets
                .iter()
                .min_by_key(|target| {
                    (
                        self.task_split_state
                            .get(*target)
                            .map(|state| state.assigned_weight)
                            .unwrap_or_default(),
                        (*target).clone(),
                    )
                })
                .expect("targets is non-empty")
                .clone();
            self.task_split_state
                .entry(target.clone())
                .or_default()
                .assigned_weight += split.weight_raw();
            placement.entry(target).or_default().push(split);
        }
        Ok(placement)
    }

    pub(crate) fn install_deferred_encoder(
        &mut self,
        scan: ScanNodeKey,
        encoder: Arc<dyn ConnectorReadWireEncoder>,
    ) {
        assert!(self.tasks.get(&scan).is_some_and(|tasks| !tasks.is_empty()));
        assert!(self.encoders.insert(scan, encoder).is_none());
    }

    pub(crate) fn start_empty_scope_delivery(
        &mut self,
        scan: ScanNodeKey,
    ) -> Result<(), SplitAssignmentSchedulerError> {
        if self.is_terminal_for(scan) {
            return Err(SplitAssignmentSchedulerError::Assignment(
                SplitAssignmentError::AlreadyTerminal {
                    plan_node_id: scan.plan_node_id(),
                },
            ));
        }
        if self.tasks.get(&scan).is_none_or(Vec::is_empty) {
            return Err(SplitAssignmentSchedulerError::NoAdmittedTask { scan });
        }
        self.start_delivery(scan, BTreeMap::new(), true)?;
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

    /// Starts one scan's delivery without waiting for an acknowledgement.
    pub(crate) fn start_delivery(
        &mut self,
        scan: ScanNodeKey,
        placement: BTreeMap<AssignmentTarget, Vec<Split>>,
        no_more_splits: bool,
    ) -> Result<(), SplitAssignmentSchedulerError> {
        if self.closed {
            return Err(SplitAssignmentSchedulerError::Closed);
        }
        if self.is_backpressured(scan) {
            return Err(SplitAssignmentSchedulerError::DeliveryInProgress);
        }
        // A task that received nothing still has to hear the terminal marker,
        // otherwise its scan would block forever waiting for work that will
        // never arrive.
        let mut recipients: BTreeMap<AssignmentTarget, Vec<Split>> = placement;
        if no_more_splits {
            for target in self.tasks.get(&scan).into_iter().flatten() {
                recipients.entry(target.clone()).or_default();
            }
        }

        self.deliveries.push_back(PendingBatchDelivery {
            scan,
            no_more_splits,
            recipients: recipients.into_iter().collect(),
            current: None,
        });
        Ok(())
    }

    /// Advances an outstanding batch by one nonblocking submit or observation.
    pub(crate) fn drive_delivery(&mut self) -> Result<bool, SplitAssignmentSchedulerError> {
        for _ in 0..self.deliveries.len() {
            let delivery = self.deliveries.pop_front().expect("pending original batch");
            if self.drive_batch(delivery)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn drive_batch(
        &mut self,
        mut delivery: PendingBatchDelivery,
    ) -> Result<bool, SplitAssignmentSchedulerError> {
        if self.closed || self.stop.is_stopped() {
            return Err(SplitAssignmentSchedulerError::Closed);
        }

        let had_in_flight = delivery.current.is_some();
        if let Some(current) = delivery.current.take() {
            let Some(outcome) = self.transport.poll(current.ticket, &self.stop) else {
                // The attempt still owns the original update. Its submission
                // may be queued or backing off before any RPC is active.
                delivery.current = Some(current);
                self.deliveries.push_back(delivery);
                return Ok(false);
            };
            match outcome {
                Ok(TaskUpdateOutcome::Accepted(answer)) => {
                    let state = self
                        .task_split_state
                        .entry(current.target.clone())
                        .or_default();
                    state.in_flight = false;
                    if answer.no_demand {
                        let window = state.windows.entry(answer.plan_node_id).or_default();
                        window.uncovered.clear();
                        window.no_demand = true;
                    }
                }
                Ok(TaskUpdateOutcome::Rejected { reason, detail }) => {
                    return Err(SplitAssignmentSchedulerError::Rejected {
                        target: current.target,
                        reason,
                        detail,
                    });
                }
                Ok(TaskUpdateOutcome::DestinationFinished { detail }) => {
                    tracing::debug!(
                        target = ?current.target,
                        detail = %detail,
                        "split delivery stopped for a destination that already finished"
                    );
                    let state = self.task_split_state.entry(current.target).or_default();
                    state.in_flight = false;
                    state.finished = true;
                    state.windows.clear();
                }
                Err(error) => {
                    return Err(SplitAssignmentSchedulerError::Transport {
                        target: current.target,
                        detail: error.detail().to_owned(),
                    });
                }
            }
        }

        let node = delivery.scan.plan_node_id();
        for _ in 0..delivery.recipients.len() {
            let (target, mut splits) = delivery.recipients.pop_front().expect("pending recipient");
            let state = self
                .task_split_state
                .get_mut(&target)
                .expect("original target");
            if state.finished || state.windows.get(&node).is_some_and(|w| w.no_demand) {
                continue;
            }
            let Some(progress) = self.transport.progress(&target, node) else {
                delivery.recipients.push_back((target, splits));
                continue;
            };
            if progress.terminal {
                state.finished = true;
                state.windows.clear();
                continue;
            }
            let plan_node_id = PlanNodeId::new(node).map_err(|error| {
                SplitAssignmentSchedulerError::SplitSource {
                    scan: Some(delivery.scan),
                    detail: error.to_string(),
                }
            })?;
            let queue = progress
                .queues
                .binary_search_by_key(&plan_node_id, |q| q.plan_node_id)
                .ok()
                .map(|i| progress.queues[i])
                .ok_or_else(|| SplitAssignmentSchedulerError::SplitSource {
                    scan: Some(delivery.scan),
                    detail: "installed split target omitted a bound scan node".into(),
                })?;
            if queue.closed {
                state.windows.insert(
                    node,
                    NodeWindow {
                        no_demand: true,
                        ..NodeWindow::default()
                    },
                );
                continue;
            }
            if state.in_flight {
                delivery.recipients.push_back((target, splits));
                continue;
            }
            let window = state.windows.entry(node).or_default();
            let used = window.reconcile(queue)?;
            let count = NodeWindow::prefix(used, self.max_queued_splits_per_task, &splits);
            let paused = count == 0 && !splits.is_empty();
            if paused && window.paused {
                delivery.recipients.push_back((target, splits));
                continue;
            }
            let sequences = self.sequences.get_mut(&target).expect("original sequences");
            let encoder = self.encoders.get(&delivery.scan).ok_or_else(|| {
                SplitAssignmentSchedulerError::SplitSource {
                    scan: Some(delivery.scan),
                    detail: "missing exact connector read encoder".into(),
                }
            })?;
            // Check even a parked head against the method ceiling. It must
            // never wait for capacity that cannot make a single item legal.
            let preview = count.max(usize::from(paused));
            let start = if preview == 0 {
                0
            } else {
                sequences.preview(node, queue.received_through)?
            };
            start
                .checked_add(preview.saturating_sub(1) as u64)
                .ok_or(SplitAssignmentError::SequenceOverflow { plan_node_id: node })?;
            let candidates = splits
                .iter()
                .take(preview)
                .enumerate()
                .map(|(offset, split)| {
                    encoder.encode_scheduled_split(start + offset as u64, node, split.split())
                });
            let quote = quote_target(
                progress.task,
                plan_node_id,
                progress.operation_limit,
                progress.update_wait,
                candidates,
                delivery.no_more_splits && count == splits.len(),
            )
            .map_err(SplitAssignmentSchedulerError::Codec)?;
            #[cfg(novarocks_dev_controls)]
            {
                use novarocks_observation_markers as markers;
                let items = &quote.assignment.splits;
                let decision = super::WindowDecision {
                    used,
                    operation_bytes: quote.operation_bytes,
                    remaining: splits.len(),
                    selected: if paused { 0 } else { items.len() },
                    retained_bytes: if paused {
                        0
                    } else {
                        items
                            .iter()
                            .map(|item| {
                                item.split
                                    .as_ref()
                                    .expect("quoted split")
                                    .retained_size_in_bytes
                            })
                            .sum()
                    },
                    first: start,
                    last: items.last().map_or(0, |item| item.sequence_id),
                    sealed: quote.assignment.no_more_splits,
                };
                let report = |marker| {
                    self.transport
                        .observe_window(marker, &progress, queue, Some(&decision))
                };
                if paused {
                    report(markers::TASK_SPLIT_WINDOW_PAUSE);
                } else {
                    if window.paused {
                        report(markers::TASK_SPLIT_WINDOW_RESUME);
                    }
                    report(markers::TASK_SPLIT_WINDOW_SEND);
                }
            }
            window.paused = paused;
            if paused {
                delivery.recipients.push_back((target, splits));
                continue;
            }
            let assignment = sequences.freeze(quote.assignment)?;
            for scheduled in assignment.splits() {
                window.uncovered.push_back((
                    scheduled.sequence_id,
                    scheduled
                        .split
                        .as_ref()
                        .expect("quoted split")
                        .retained_size_in_bytes,
                ));
            }
            splits.drain(..assignment.splits().len());
            if !splits.is_empty() || (delivery.no_more_splits && !assignment.no_more_splits()) {
                delivery.recipients.push_back((target.clone(), splits));
            }

            let request = super::super::connector_domain::TaskSplitAssignment::new(
                target.task_key,
                assignment,
            );

            let ticket = self
                .transport
                .begin(self.execution_id, &target, &request)
                .map_err(|error| SplitAssignmentSchedulerError::Transport {
                    target: target.clone(),
                    detail: error.detail().to_owned(),
                })?;
            self.task_split_state
                .entry(target.clone())
                .or_default()
                .in_flight = true;
            delivery.current = Some(PendingTaskUpdate { target, ticket });
            self.deliveries.push_back(delivery);
            return Ok(true);
        }

        if !delivery.recipients.is_empty() {
            self.deliveries.push_back(delivery);
            // Settling this ticket also releases the Task channel for any
            // earlier parked scan, even when our own suffix remains blocked.
            return Ok(had_in_flight);
        }
        if delivery.no_more_splits
            && let Some(source) = self
                .sources
                .iter_mut()
                .find(|source| source.scan == delivery.scan)
        {
            source.finished = true;
        }
        Ok(true)
    }

    /// Close the round.
    ///
    /// Idempotent. No assignment may be produced or sent after close.
    pub(crate) fn close(&mut self) {
        self.closed = true;
        self.deliveries.clear();
        self.task_split_state.clear();
        self.stop.stop();
    }
}

#[cfg(test)]
mod tests;
