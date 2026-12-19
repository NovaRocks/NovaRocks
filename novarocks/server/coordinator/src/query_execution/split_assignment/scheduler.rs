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

use crate::query_execution::attempt_initialization::{AuthorizedEmptyScope, ScopeCoverKey};
use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::Arc;
#[cfg(test)]
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use crate::query_execution::artifact::FragmentId;
use novarocks_attempt::config::TaskUpdateRetryPolicy;
use novarocks_cluster_types::UniqueId;
use novarocks_execution_types::{PlanNodeId, SplitProgress};
use novarocks_rpc_codec::connector_read::{
    ConnectorReadCodecError, ConnectorReadEncoder, quote_target,
};
use novarocks_rpc_codec::lifecycle::QueryExecutionId;

use novarocks_connector_api::connector::{
    ConnectorReadWireEncoder,
    read_stack::{SplitEnumeration, SplitPruningLedger},
};

use super::super::connector_domain::{PlanNodeAssignmentState, Split, SplitAssignmentError};
use super::transport::{
    TaskUpdateOutcome, TaskUpdateTicket, TaskUpdateTransport, TaskUpdateTransportError,
    TaskUpdateTransportErrorKind,
};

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

// Design: ADR-0123 (docs/adr/ADR-0123-task-update-watermark-retry-delivery.md)
/// Largest number of splits one update may carry, matching the wire bound.
pub(crate) const MAX_SPLITS_PER_UPDATE: usize = 4096;

/// The one round-owned stop authority. Its atomic keeps every event-driven
/// owner on the same monotonic stop fact without adding a blocking waiter.
#[derive(Clone)]
pub(crate) struct SplitAssignmentStop {
    stopped: Arc<AtomicBool>,
    #[cfg(test)]
    wait: Arc<(Mutex<()>, Condvar)>,
}

impl Default for SplitAssignmentStop {
    fn default() -> Self {
        Self {
            stopped: Arc::new(AtomicBool::new(false)),
            #[cfg(test)]
            wait: Arc::new((Mutex::new(()), Condvar::new())),
        }
    }
}

impl SplitAssignmentStop {
    pub(crate) fn stop(&self) {
        if !self.stopped.swap(true, Ordering::AcqRel) {
            #[cfg(test)]
            self.wait.1.notify_all();
        }
    }

    pub(crate) fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn wait_backoff(&self, duration: Duration) -> bool {
        if self.is_stopped() {
            return true;
        }
        let guard = self.wait.0.lock().expect("split assignment stop lock");
        let _ = self
            .wait
            .1
            .wait_timeout(guard, duration)
            .expect("split assignment stop condvar");
        self.is_stopped()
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
    ScopeCoverageMismatch {
        scan: ScanNodeKey,
    },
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
            Self::ScopeCoverageMismatch { scan } => write!(
                formatter,
                "empty scope proof does not match the required gate for {scan}"
            ),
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

/// The serial split scheduler is the only author. A connector's terminal batch
/// alone says nothing about the receiving tasks.
#[derive(Debug)]
pub(crate) struct EnumerationReceipt {
    execution: QueryExecutionId,
    scan: ScanNodeKey,
    pruning: Box<SplitPruningLedger>,
}

impl EnumerationReceipt {
    pub(crate) fn scan(&self) -> ScanNodeKey {
        self.scan
    }

    pub(crate) fn pruning(&self) -> &SplitPruningLedger {
        &self.pruning
    }
}

#[derive(Clone, Debug)]
pub(crate) enum CompletedSplitCoverage {
    Connector(Arc<EnumerationReceipt>),
    EmptyScope(AuthorizedEmptyScope),
}

#[cfg(test)]
impl CompletedSplitCoverage {
    pub(crate) fn connector_pruning(&self) -> Option<&SplitPruningLedger> {
        match self {
            Self::Connector(receipt) => Some(receipt.pruning()),
            Self::EmptyScope(_) => None,
        }
    }

    pub(crate) fn authorized_empty_scope(&self) -> Option<&AuthorizedEmptyScope> {
        match self {
            Self::EmptyScope(proof) => Some(proof),
            Self::Connector(_) => None,
        }
    }
}

pub(crate) struct SplitEnumerationReceipts {
    execution: QueryExecutionId,
    scans: Mutex<BTreeMap<ScanNodeKey, Option<CompletedSplitCoverage>>>,
    required_scopes: BTreeMap<ScanNodeKey, ScopeCoverKey>,
}

impl SplitEnumerationReceipts {
    pub(crate) fn new(
        execution: QueryExecutionId,
        scans: impl Iterator<Item = ScanNodeKey>,
    ) -> Self {
        Self {
            execution,
            scans: Mutex::new(scans.map(|scan| (scan, None)).collect()),
            required_scopes: BTreeMap::new(),
        }
    }

    pub(crate) fn with_required_scopes(
        mut self,
        covers: impl IntoIterator<Item = ScopeCoverKey>,
    ) -> Result<Self, &'static str> {
        let roster = self.scans.get_mut().expect("original coverage roster");
        for cover in covers {
            let scan = cover.scan();
            if cover.execution() != self.execution || !roster.contains_key(&scan) {
                return Err("required scope cover is not part of the original scan roster");
            }
            if self.required_scopes.insert(scan, cover).is_some() {
                return Err("required scope cover repeats an original scan");
            }
        }
        Ok(self)
    }

    fn record_connector(&self, receipt: EnumerationReceipt) {
        assert_eq!(
            self.execution, receipt.execution,
            "receipt belongs to the original attempt"
        );
        for (basis, files) in receipt.pruning().entries() {
            tracing::info!(
                marker = novarocks_observation_markers::MV_SCAN_PRUNING_COVERAGE,
                execution_id = ?receipt.execution,
                scan = %receipt.scan(),
                basis = ?basis,
                files = files.file_count,
                identity_digest = ?files.identity_digest,
                "MV scan accounted for pruned files at natural end"
            );
        }
        let scan = receipt.scan();
        self.record(scan, CompletedSplitCoverage::Connector(Arc::new(receipt)));
    }

    fn record_empty_scope(
        &self,
        proof: AuthorizedEmptyScope,
    ) -> Result<(), SplitAssignmentSchedulerError> {
        let scan = proof.cover().scan();
        if self.required_scopes.get(&scan) != Some(proof.cover()) {
            return Err(SplitAssignmentSchedulerError::ScopeCoverageMismatch { scan });
        }
        self.record(scan, CompletedSplitCoverage::EmptyScope(proof));
        Ok(())
    }

    fn record(&self, scan: ScanNodeKey, receipt: CompletedSplitCoverage) {
        let mut scans = self
            .scans
            .lock()
            .expect("original split enumeration coverage");
        let slot = scans.get_mut(&scan).expect("receipt scan was frozen");
        assert!(slot.is_none(), "one enumeration receipt per scan");
        *slot = Some(receipt);
    }

    /// Capture only complete file inventory or the required gate's independent empty proof.
    pub(crate) fn complete(
        &self,
        execution: QueryExecutionId,
    ) -> Option<Vec<CompletedSplitCoverage>> {
        if self.execution != execution {
            return None;
        }
        self.scans
            .lock()
            .expect("original split enumeration coverage")
            .iter()
            .map(|(scan, receipt)| {
                receipt
                    .as_ref()
                    .filter(|receipt| match receipt {
                        CompletedSplitCoverage::Connector(receipt) => {
                            receipt.pruning().complete_file_inventory()
                        }
                        CompletedSplitCoverage::EmptyScope(proof) => {
                            self.required_scopes.get(scan) == Some(proof.cover())
                        }
                    })
                    .cloned()
            })
            .collect()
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
            .take(MAX_SPLITS_PER_UPDATE)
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
    request: super::super::connector_domain::TaskSplitAssignments,
    ticket: TaskUpdateTicket,
    poll_deadline: Instant,
    first_retryable_error: Option<Instant>,
    last_retryable_error: Option<TaskUpdateTransportError>,
    retryable_attempts: u64,
    backoff: Duration,
    next_attempt_at: Option<Instant>,
}

enum PendingCoverage {
    Connector(Box<SplitPruningLedger>),
    EmptyScope(AuthorizedEmptyScope),
}

struct PendingBatchDelivery {
    scan: ScanNodeKey,
    no_more_splits: bool,
    coverage: Option<PendingCoverage>,
    all_recipients_accepted: bool,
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
    retry_policy: TaskUpdateRetryPolicy,
    stop: SplitAssignmentStop,
    deliveries: VecDeque<PendingBatchDelivery>,
    receipts: Option<Arc<SplitEnumerationReceipts>>,
    required_scopes: BTreeMap<ScanNodeKey, ScopeCoverKey>,
}

impl SplitAssignmentScheduler {
    pub(crate) fn new(
        execution_id: QueryExecutionId,
        transport: std::sync::Arc<dyn TaskUpdateTransport>,
        tasks: BTreeMap<ScanNodeKey, Vec<AssignmentTarget>>,
        max_queued_splits_per_task: u64,
        encoders: BTreeMap<ScanNodeKey, std::sync::Arc<dyn ConnectorReadWireEncoder>>,
        retry_policy: TaskUpdateRetryPolicy,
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
            retry_policy,
            stop,
            deliveries: VecDeque::new(),
            receipts: None,
            required_scopes: BTreeMap::new(),
        }
    }

    pub(crate) fn install_enumeration_receipts(&mut self, receipts: Arc<SplitEnumerationReceipts>) {
        assert_eq!(
            self.execution_id, receipts.execution,
            "receipt collector belongs to the original attempt"
        );
        assert!(self.receipts.is_none(), "one receipt collector per attempt");
        self.receipts = Some(receipts);
    }

    pub(crate) fn delivery_in_progress(&self) -> bool {
        !self.deliveries.is_empty()
    }

    pub(crate) fn next_delivery_wake_at(&self) -> Option<Instant> {
        self.deliveries
            .iter()
            .filter_map(|d| d.current.as_ref())
            .map(|current| current.next_attempt_at.unwrap_or(current.poll_deadline))
            .min()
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
        let all_targets = self
            .tasks
            .get(&scan)
            .filter(|targets| !targets.is_empty())
            .ok_or(SplitAssignmentSchedulerError::NoAdmittedTask { scan })?
            .clone();
        let node = scan.plan_node_id();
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
        cover: ScopeCoverKey,
        encoder: Arc<dyn ConnectorReadWireEncoder>,
    ) {
        let scan = cover.scan();
        assert_eq!(cover.execution(), self.execution_id);
        assert!(self.tasks.get(&scan).is_some_and(|tasks| !tasks.is_empty()));
        assert!(!self.encoders.contains_key(&scan) && !self.required_scopes.contains_key(&scan));
        self.encoders.insert(scan, encoder);
        self.required_scopes.insert(scan, cover);
    }

    /// Scope EOF completes task delivery without connector file-enumeration evidence.
    pub(crate) fn start_proven_empty_scope_delivery(
        &mut self,
        proof: AuthorizedEmptyScope,
    ) -> Result<(), SplitAssignmentSchedulerError> {
        let scan = proof.cover().scan();
        if self.required_scopes.get(&scan) != Some(proof.cover())
            || self
                .receipts
                .as_ref()
                .is_some_and(|receipts| receipts.required_scopes.get(&scan) != Some(proof.cover()))
        {
            return Err(SplitAssignmentSchedulerError::ScopeCoverageMismatch { scan });
        }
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
        self.start_delivery_with_terminal(
            scan,
            BTreeMap::new(),
            true,
            Some(PendingCoverage::EmptyScope(proof)),
        )
    }

    /// Starts one scan's delivery without waiting for an acknowledgement.
    pub(crate) fn start_delivery(
        &mut self,
        scan: ScanNodeKey,
        placement: BTreeMap<AssignmentTarget, Vec<Split>>,
        enumeration: SplitEnumeration,
    ) -> Result<(), SplitAssignmentSchedulerError> {
        let no_more_splits = !matches!(enumeration, SplitEnumeration::More);
        let natural_end = match enumeration {
            SplitEnumeration::NaturalEnd(pruning) => Some(PendingCoverage::Connector(pruning)),
            SplitEnumeration::Closed | SplitEnumeration::More => None,
        };
        self.start_delivery_with_terminal(scan, placement, no_more_splits, natural_end)
    }

    fn start_delivery_with_terminal(
        &mut self,
        scan: ScanNodeKey,
        placement: BTreeMap<AssignmentTarget, Vec<Split>>,
        no_more_splits: bool,
        coverage: Option<PendingCoverage>,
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
            coverage,
            all_recipients_accepted: true,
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
        if let Some(mut current) = delivery.current.take() {
            if let Some(next_attempt_at) = current.next_attempt_at {
                if Instant::now() < next_attempt_at {
                    delivery.current = Some(current);
                    self.deliveries.push_back(delivery);
                    return Ok(false);
                }
                let remaining = current.first_retryable_error.map_or(
                    self.retry_policy.rpc_timeout(),
                    |started| {
                        self.retry_policy
                            .error_duration()
                            .saturating_sub(started.elapsed())
                            .min(self.retry_policy.rpc_timeout())
                    },
                );
                if remaining.is_zero() {
                    let last_error = current
                        .last_retryable_error
                        .as_ref()
                        .expect("a retry deadline has the network error that opened its budget");
                    return Err(SplitAssignmentSchedulerError::Transport {
                        target: current.target.clone(),
                        detail: retry_budget_exhausted(
                            &current.target,
                            current.retryable_attempts,
                            current
                                .first_retryable_error
                                .expect("a retry has a first error")
                                .elapsed(),
                            last_error,
                        )
                        .detail()
                        .to_owned(),
                    });
                }
                current.ticket = self
                    .transport
                    .begin(self.execution_id, &current.target, &current.request)
                    .map_err(|error| SplitAssignmentSchedulerError::Transport {
                        target: current.target.clone(),
                        detail: error.detail().to_owned(),
                    })?;
                current.poll_deadline = Instant::now() + remaining;
                current.next_attempt_at = None;
                delivery.current = Some(current);
                self.deliveries.push_back(delivery);
                return Ok(true);
            }
            let outcome = self.transport.poll(current.ticket, &self.stop);
            let outcome = match outcome {
                Some(outcome) => Some(outcome),
                None if Instant::now() >= current.poll_deadline => {
                    Some(Err(TaskUpdateTransportError::retryable_network(format!(
                        "task update to backend {} was not acknowledged within {} ms",
                        current.target.worker_index,
                        self.retry_policy.rpc_timeout().as_millis(),
                    ))))
                }
                None => {
                    delivery.current = Some(current);
                    self.deliveries.push_back(delivery);
                    return Ok(false);
                }
            };
            match outcome.expect("a settled observation has an outcome") {
                Ok(TaskUpdateOutcome::Accepted(nodes)) => {
                    validate_accepted_ack(&current.request, &nodes).map_err(|detail| {
                        SplitAssignmentSchedulerError::Transport {
                            target: current.target.clone(),
                            detail,
                        }
                    })?;
                    let state = self.task_split_state.entry(current.target).or_default();
                    state.in_flight = false;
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
                    delivery.all_recipients_accepted = false;
                }
                Err(error) if error.kind() == TaskUpdateTransportErrorKind::RetryableNetwork => {
                    let now = Instant::now();
                    let started = *current.first_retryable_error.get_or_insert(now);
                    current.retryable_attempts = current.retryable_attempts.saturating_add(1);
                    current.last_retryable_error = Some(error.clone());
                    let remaining = self
                        .retry_policy
                        .error_duration()
                        .saturating_sub(started.elapsed());
                    if remaining.is_zero() {
                        return Err(SplitAssignmentSchedulerError::Transport {
                            target: current.target.clone(),
                            detail: retry_budget_exhausted(
                                &current.target,
                                current.retryable_attempts,
                                started.elapsed(),
                                &error,
                            )
                            .detail()
                            .to_owned(),
                        });
                    }
                    tracing::debug!(
                        worker_index = current.target.worker_index,
                        attempt_hi = current.request.task_key().high(),
                        attempt_lo = current.request.task_key().low(),
                        elapsed_ms = started.elapsed().as_millis(),
                        error_kind = "retryable_network",
                        "retrying task update after unknown outcome"
                    );
                    current.next_attempt_at = Some(now + current.backoff.min(remaining));
                    current.backoff = current
                        .backoff
                        .saturating_mul(2)
                        .min(self.retry_policy.max_backoff());
                    delivery.current = Some(current);
                    self.deliveries.push_back(delivery);
                    return Ok(true);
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
            if state.finished {
                delivery.all_recipients_accepted = false;
                continue;
            }
            let Some(progress) = self.transport.progress(&target, node) else {
                delivery.recipients.push_back((target, splits));
                continue;
            };
            if progress.terminal {
                state.finished = true;
                state.windows.clear();
                delivery.all_recipients_accepted = false;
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
                state.windows.remove(&node);
                delivery.all_recipients_accepted = false;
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

            let request = super::super::connector_domain::TaskSplitAssignments::new(
                target.task_key,
                vec![assignment],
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
            let sent_at = Instant::now();
            delivery.current = Some(PendingTaskUpdate {
                target,
                request,
                ticket,
                poll_deadline: sent_at + self.retry_policy.rpc_timeout(),
                first_retryable_error: None,
                last_retryable_error: None,
                retryable_attempts: 0,
                backoff: self.retry_policy.initial_backoff(),
                next_attempt_at: None,
            });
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
            if delivery.all_recipients_accepted
                && let Some(coverage) = delivery.coverage
            {
                match coverage {
                    PendingCoverage::Connector(pruning) => {
                        if let Some(receipts) = &self.receipts {
                            receipts.record_connector(EnumerationReceipt {
                                execution: self.execution_id,
                                scan: delivery.scan,
                                pruning,
                            });
                        }
                    }
                    PendingCoverage::EmptyScope(proof) => {
                        if let Some(receipts) = &self.receipts {
                            receipts.record_empty_scope(proof)?;
                        }
                        let query = self.execution_id.query_id();
                        let attempt = self.execution_id.attempt_id();
                        tracing::info!(
                            marker = novarocks_observation_markers::MV_AGGREGATE_SCOPE_SCAN_EMPTY_ACKNOWLEDGED,
                            execution_id = %format_args!("{}:{}:{}", query.high(), query.low(), attempt.get()),
                            fragment_id = delivery.scan.fragment_id,
                            plan_node_id = delivery.scan.plan_node_id,
                            "every original task acknowledged the authorized empty scan"
                        );
                    }
                }
            }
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

    #[cfg(test)]
    fn send_until_confirmed(
        &self,
        target: &AssignmentTarget,
        request: &super::super::connector_domain::TaskSplitAssignments,
    ) -> Result<TaskUpdateOutcome, TaskUpdateTransportError> {
        let mut first_retryable_error = None;
        let mut last_retryable_error = None;
        let mut retryable_attempts = 0_u64;
        let mut backoff = self.retry_policy.initial_backoff();
        loop {
            if self.stop.is_stopped() || self.closed {
                return Err(TaskUpdateTransportError::closed(
                    "split assignment round stopped",
                ));
            }
            let remaining = first_retryable_error.map(|started: Instant| {
                self.retry_policy
                    .error_duration()
                    .saturating_sub(started.elapsed())
            });
            if remaining.is_some_and(|remaining| remaining.is_zero()) {
                let started = first_retryable_error.expect("retry budget has a first failure");
                let last_error = last_retryable_error
                    .as_ref()
                    .expect("retry budget has a latest failure");
                return Err(retry_budget_exhausted(
                    target,
                    retryable_attempts,
                    started.elapsed(),
                    last_error,
                ));
            }
            let rpc_timeout = remaining
                .map(|remaining| remaining.min(self.retry_policy.rpc_timeout()))
                .unwrap_or(self.retry_policy.rpc_timeout());
            let ticket = self.transport.begin(self.execution_id, target, request)?;
            let rpc_deadline = Instant::now() + rpc_timeout;
            let outcome = loop {
                if let Some(outcome) = self.transport.poll(ticket, &self.stop) {
                    break outcome;
                }
                if Instant::now() >= rpc_deadline {
                    break Err(TaskUpdateTransportError::retryable_network(format!(
                        "task update to backend {} was not acknowledged within {} ms",
                        target.worker_index,
                        rpc_timeout.as_millis(),
                    )));
                }
                std::thread::yield_now();
            };
            match outcome {
                Ok(outcome) => return Ok(outcome),
                Err(error) if error.kind() == TaskUpdateTransportErrorKind::RetryableNetwork => {
                    let started = *first_retryable_error.get_or_insert_with(Instant::now);
                    retryable_attempts = retryable_attempts.saturating_add(1);
                    last_retryable_error = Some(error.clone());
                    let remaining = self
                        .retry_policy
                        .error_duration()
                        .saturating_sub(started.elapsed());
                    if remaining.is_zero() {
                        return Err(retry_budget_exhausted(
                            target,
                            retryable_attempts,
                            started.elapsed(),
                            &error,
                        ));
                    }
                    let wait = backoff.min(remaining);
                    tracing::debug!(
                        worker_index = target.worker_index,
                        attempt_hi = request.task_key().high(),
                        attempt_lo = request.task_key().low(),
                        elapsed_ms = started.elapsed().as_millis(),
                        error_kind = "retryable_network",
                        "retrying task update after unknown outcome"
                    );
                    if self.stop.wait_backoff(wait) {
                        return Err(TaskUpdateTransportError::closed(
                            "split assignment round stopped during task update retry",
                        ));
                    }
                    backoff = backoff
                        .saturating_mul(2)
                        .min(self.retry_policy.max_backoff());
                }
                Err(error) => return Err(error),
            }
        }
    }
}

fn retry_budget_exhausted(
    target: &AssignmentTarget,
    retryable_attempts: u64,
    elapsed: Duration,
    last_error: &TaskUpdateTransportError,
) -> TaskUpdateTransportError {
    TaskUpdateTransportError::retryable_network(format!(
        "task update retry error duration exhausted backend={} attempts={} elapsed_ms={} last_error={}",
        target.worker_index,
        retryable_attempts,
        elapsed.as_millis(),
        last_error.detail(),
    ))
}

/// Validate that an Accepted acknowledgement covers exactly the immutable
/// request that produced it. This remains pure so mocked transport tests cover
/// malformed and stale acknowledgements without a live backend.
fn validate_accepted_ack<'a>(
    request: &super::super::connector_domain::TaskSplitAssignments,
    accepted: &'a [super::transport::AcceptedPlanNode],
) -> Result<&'a super::transport::AcceptedPlanNode, String> {
    if request.assignments().len() != 1 || accepted.len() != request.assignments().len() {
        return Err(
            "task update accepted acknowledgement does not match request node count".to_owned(),
        );
    }
    let assignment = &request.assignments()[0];
    let node = accepted
        .iter()
        .find(|node| node.plan_node_id == assignment.plan_node_id())
        .ok_or_else(|| {
            "task update accepted acknowledgement misses request plan node".to_owned()
        })?;
    let max_sequence = assignment.splits().last().map(|split| split.sequence_id);
    if max_sequence.is_some_and(|sequence| node.accepted_through_sequence < sequence) {
        return Err(
            "task update accepted acknowledgement watermark does not cover request".to_owned(),
        );
    }
    if assignment.no_more_splits() && !node.no_more_splits {
        return Err(
            "task update accepted acknowledgement does not confirm no-more-splits".to_owned(),
        );
    }
    Ok(node)
}

#[cfg(test)]
mod tests;
