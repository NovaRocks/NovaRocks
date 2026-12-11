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

//! The per-round split-assignment driver.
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
use novarocks_proto_codec::lifecycle::QueryExecutionId;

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

/// One admitted task this driver may assign work to.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct AssignmentTarget {
    pub(crate) backend_idx: usize,
    pub(crate) task_key: UniqueId,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum SplitAssignmentDriverError {
    /// The driver was closed; a caller must not keep assigning.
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
    /// its raw Provider error or panic payload.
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

impl fmt::Display for SplitAssignmentDriverError {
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
            Self::Closed => formatter.write_str("split assignment driver is closed"),
            Self::DeliveryInProgress => {
                formatter.write_str("a split assignment delivery is already in progress")
            }
            Self::NoAdmittedTask { scan } => write!(
                formatter,
                "scan at {scan} has no admitted task to receive splits"
            ),
            Self::Assignment(error) => write!(formatter, "{error}"),
            Self::Transport { target, detail } => write!(
                formatter,
                "task update to backend {} failed: {detail}",
                target.backend_idx
            ),
            Self::Rejected {
                target,
                reason,
                detail,
            } => write!(
                formatter,
                "backend {} rejected a task update ({reason}): {detail}",
                target.backend_idx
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

impl std::error::Error for SplitAssignmentDriverError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::DeferredOpen { cause, .. } => Some(cause),
            Self::Executor(cause) => Some(cause),
            _ => None,
        }
    }
}

impl SplitAssignmentDriverError {
    pub(crate) fn execution_failure(
        &self,
    ) -> Option<novarocks_query::execution_error::ExecutionFailureInput> {
        use novarocks_query::execution_error::{ExecutionFailureInput, ExecutionFailureSite};
        match self {
            Self::DeferredOpen { cause, .. } => Some(cause.clone().into_execution_failure_input()),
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

impl From<SplitAssignmentError> for SplitAssignmentDriverError {
    fn from(error: SplitAssignmentError) -> Self {
        Self::Assignment(error)
    }
}

/// Per-scan completion state in the original split-assignment driver.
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

/// The serial split driver is the only author. A provider's terminal batch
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
    Provider(Arc<EnumerationReceipt>),
    EmptyScope(AuthorizedEmptyScope),
}

#[cfg(test)]
impl CompletedSplitCoverage {
    pub(crate) fn provider_pruning(&self) -> Option<&SplitPruningLedger> {
        match self {
            Self::Provider(receipt) => Some(receipt.pruning()),
            Self::EmptyScope(_) => None,
        }
    }

    pub(crate) fn authorized_empty_scope(&self) -> Option<&AuthorizedEmptyScope> {
        match self {
            Self::EmptyScope(proof) => Some(proof),
            Self::Provider(_) => None,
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

    fn record_provider(&self, receipt: EnumerationReceipt) {
        assert_eq!(
            self.execution, receipt.execution,
            "receipt belongs to the original attempt"
        );
        for (basis, files) in receipt.pruning().entries() {
            tracing::info!(
                marker = novarocks_failpoint::observation_marker::MV_SCAN_PRUNING_COVERAGE,
                execution_id = ?receipt.execution,
                scan = %receipt.scan(),
                basis = ?basis,
                files = files.file_count,
                identity_digest = ?files.identity_digest,
                "MV scan accounted for pruned files at natural end"
            );
        }
        let scan = receipt.scan();
        self.record(scan, CompletedSplitCoverage::Provider(Arc::new(receipt)));
    }

    fn record_empty_scope(
        &self,
        proof: AuthorizedEmptyScope,
    ) -> Result<(), SplitAssignmentDriverError> {
        let scan = proof.cover().scan();
        if self.required_scopes.get(&scan) != Some(proof.cover()) {
            return Err(SplitAssignmentDriverError::ScopeCoverageMismatch { scan });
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
                        CompletedSplitCoverage::Provider(receipt) => {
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
struct TaskState {
    /// Assigned weight so far, used to spread work rather than to bound it.
    assigned_weight: u64,
    /// Splits the backend still had queued at the last acknowledgement.
    queued_splits: u64,
    /// One update at a time: a driver waits for the acknowledgement before it
    /// sends the next, so a slow task cannot accumulate unbounded work.
    in_flight: bool,
    /// This destination finished before a delivery reached it, so it needs
    /// nothing more. Kept per task rather than per round: the other
    /// destinations of the same round are still consuming.
    finished: bool,
}

struct PendingTaskUpdate {
    target: AssignmentTarget,
    request: super::super::connector_domain::TaskUpdateRequest,
    ticket: TaskUpdateTicket,
    poll_deadline: Instant,
    first_retryable_error: Option<Instant>,
    last_retryable_error: Option<TaskUpdateTransportError>,
    retryable_attempts: u64,
    backoff: Duration,
    next_attempt_at: Option<Instant>,
}

enum PendingCoverage {
    Provider(Box<SplitPruningLedger>),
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

/// The coordinator-side driver for one execution round.
pub(crate) struct SplitAssignmentDriver {
    execution_id: QueryExecutionId,
    transport: std::sync::Arc<dyn TaskUpdateTransport>,
    /// Admitted tasks per scan, frozen before the Init barrier.
    tasks: BTreeMap<ScanNodeKey, Vec<AssignmentTarget>>,
    sequences: BTreeMap<AssignmentTarget, PlanNodeAssignmentState>,
    task_state: BTreeMap<AssignmentTarget, TaskState>,
    sources: Vec<SplitSourceState>,
    closed: bool,
    /// Splits the backends reported as still queued, above which the driver
    /// stops pulling new batches.
    max_queued_splits_per_task: u64,
    encoders: BTreeMap<ScanNodeKey, std::sync::Arc<dyn ConnectorReadWireEncoder>>,
    retry_policy: TaskUpdateRetryPolicy,
    stop: SplitAssignmentStop,
    delivery: Option<PendingBatchDelivery>,
    receipts: Option<Arc<SplitEnumerationReceipts>>,
    required_scopes: BTreeMap<ScanNodeKey, ScopeCoverKey>,
}

impl SplitAssignmentDriver {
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
        let mut task_state = BTreeMap::new();
        for targets in tasks.values() {
            for target in targets {
                sequences
                    .entry(target.clone())
                    .or_insert_with(PlanNodeAssignmentState::new);
                task_state.entry(target.clone()).or_default();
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
            task_state,
            sources,
            closed: false,
            max_queued_splits_per_task,
            encoders,
            retry_policy,
            stop,
            delivery: None,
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

    pub(crate) const fn delivery_in_progress(&self) -> bool {
        self.delivery.is_some()
    }

    pub(crate) fn next_delivery_wake_at(&self) -> Option<Instant> {
        let current = self.delivery.as_ref()?.current.as_ref()?;
        Some(current.next_attempt_at.unwrap_or(current.poll_deadline))
    }

    /// Whether this plan node has already sent its terminal marker to every
    /// admitted task, so there is nothing left to pump.
    pub(crate) fn is_terminal_for(&self, scan: ScanNodeKey) -> bool {
        self.sources
            .iter()
            .find(|source| source.scan() == scan)
            .is_some_and(SplitSourceState::is_finished)
    }

    /// Whether every task is currently at or above its queue ceiling, so the
    /// driver should not pull another batch from a split source yet.
    pub(crate) fn is_backpressured(&self, scan: ScanNodeKey) -> bool {
        let Some(targets) = self.tasks.get(&scan) else {
            return false;
        };
        targets.iter().all(|target| {
            self.task_state.get(target).is_some_and(|state| {
                state.in_flight || state.queued_splits >= self.max_queued_splits_per_task
            })
        })
    }

    /// Distribute one batch over the admitted tasks of one scan.
    ///
    /// Placement is by accumulated weight so a heavy split does not crowd a
    /// task the way an equal split count would.
    pub(crate) fn distribute(
        &mut self,
        scan: ScanNodeKey,
        splits: Vec<Split>,
    ) -> Result<BTreeMap<AssignmentTarget, Vec<Split>>, SplitAssignmentDriverError> {
        if self.closed {
            return Err(SplitAssignmentDriverError::Closed);
        }
        let all_targets = self
            .tasks
            .get(&scan)
            .filter(|targets| !targets.is_empty())
            .ok_or(SplitAssignmentDriverError::NoAdmittedTask { scan })?
            .clone();
        // Prefer tasks that are not already at their queue ceiling. Weight
        // balancing alone would keep feeding a saturated task simply because it
        // has carried less weight so far, which is exactly the case where its
        // queue depth, not its history, is what matters. If every task is
        // saturated, fall back to all of them: the caller only reaches here
        // when it has splits in hand, and holding them back here would strand
        // work that `is_backpressured` already declined to pull.
        let ceiling = self.max_queued_splits_per_task;
        let targets = {
            let available = all_targets
                .iter()
                .filter(|target| {
                    self.task_state
                        .get(*target)
                        .is_none_or(|state| state.queued_splits < ceiling)
                })
                .cloned()
                .collect::<Vec<_>>();
            if available.is_empty() {
                all_targets
            } else {
                available
            }
        };

        let mut placement: BTreeMap<AssignmentTarget, Vec<Split>> = BTreeMap::new();
        for split in splits {
            // Heaviest-first would need the whole batch sorted; assigning each
            // split to the currently lightest task keeps the pass streaming and
            // still balances weight across a batch.
            let target = targets
                .iter()
                .min_by_key(|target| {
                    (
                        self.task_state
                            .get(*target)
                            .map(|state| state.assigned_weight)
                            .unwrap_or_default(),
                        (*target).clone(),
                    )
                })
                .expect("targets is non-empty")
                .clone();
            self.task_state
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

    /// Scope EOF completes task delivery without provider file-enumeration evidence.
    pub(crate) fn start_proven_empty_scope_delivery(
        &mut self,
        proof: AuthorizedEmptyScope,
    ) -> Result<(), SplitAssignmentDriverError> {
        let scan = proof.cover().scan();
        if self.required_scopes.get(&scan) != Some(proof.cover())
            || self
                .receipts
                .as_ref()
                .is_some_and(|receipts| receipts.required_scopes.get(&scan) != Some(proof.cover()))
        {
            return Err(SplitAssignmentDriverError::ScopeCoverageMismatch { scan });
        }
        if self.is_terminal_for(scan) {
            return Err(SplitAssignmentDriverError::Assignment(
                SplitAssignmentError::AlreadyTerminal {
                    plan_node_id: scan.plan_node_id(),
                },
            ));
        }
        if self.tasks.get(&scan).is_none_or(Vec::is_empty) {
            return Err(SplitAssignmentDriverError::NoAdmittedTask { scan });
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
    ) -> Result<(), SplitAssignmentDriverError> {
        let no_more_splits = !matches!(enumeration, SplitEnumeration::More);
        let natural_end = match enumeration {
            SplitEnumeration::NaturalEnd(pruning) => Some(PendingCoverage::Provider(pruning)),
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
    ) -> Result<(), SplitAssignmentDriverError> {
        if self.closed {
            return Err(SplitAssignmentDriverError::Closed);
        }
        if self.delivery.is_some() {
            return Err(SplitAssignmentDriverError::DeliveryInProgress);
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

        self.delivery = Some(PendingBatchDelivery {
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
    pub(crate) fn drive_delivery(&mut self) -> Result<bool, SplitAssignmentDriverError> {
        let Some(mut delivery) = self.delivery.take() else {
            return Ok(false);
        };
        if self.closed || self.stop.is_stopped() {
            return Err(SplitAssignmentDriverError::Closed);
        }

        if let Some(mut current) = delivery.current.take() {
            if let Some(next_attempt_at) = current.next_attempt_at {
                if Instant::now() < next_attempt_at {
                    delivery.current = Some(current);
                    self.delivery = Some(delivery);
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
                    return Err(SplitAssignmentDriverError::Transport {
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
                    .map_err(|error| SplitAssignmentDriverError::Transport {
                        target: current.target.clone(),
                        detail: error.detail().to_owned(),
                    })?;
                current.poll_deadline = Instant::now() + remaining;
                current.next_attempt_at = None;
                delivery.current = Some(current);
                self.delivery = Some(delivery);
                return Ok(true);
            }
            let outcome = self.transport.poll(current.ticket, &self.stop);
            let outcome = match outcome {
                Some(outcome) => Some(outcome),
                None if Instant::now() >= current.poll_deadline => {
                    Some(Err(TaskUpdateTransportError::retryable_network(format!(
                        "task update to backend {} was not acknowledged within {} ms",
                        current.target.backend_idx,
                        self.retry_policy.rpc_timeout().as_millis(),
                    ))))
                }
                None => {
                    delivery.current = Some(current);
                    self.delivery = Some(delivery);
                    return Ok(false);
                }
            };
            match outcome.expect("a settled observation has an outcome") {
                Ok(TaskUpdateOutcome::Accepted(nodes)) => {
                    let node =
                        validate_accepted_ack(&current.request, &nodes).map_err(|detail| {
                            SplitAssignmentDriverError::Transport {
                                target: current.target.clone(),
                                detail,
                            }
                        })?;
                    let state = self.task_state.entry(current.target).or_default();
                    state.in_flight = false;
                    state.queued_splits = node.queued_splits;
                }
                Ok(TaskUpdateOutcome::Rejected { reason, detail }) => {
                    return Err(SplitAssignmentDriverError::Rejected {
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
                    let state = self.task_state.entry(current.target).or_default();
                    state.in_flight = false;
                    state.finished = true;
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
                        return Err(SplitAssignmentDriverError::Transport {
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
                        backend_idx = current.target.backend_idx,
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
                    self.delivery = Some(delivery);
                    return Ok(true);
                }
                Err(error) => {
                    return Err(SplitAssignmentDriverError::Transport {
                        target: current.target,
                        detail: error.detail().to_owned(),
                    });
                }
            }
        }

        while let Some((target, splits)) = delivery.recipients.pop_front() {
            if splits.len() > MAX_SPLITS_PER_UPDATE {
                return Err(SplitAssignmentDriverError::Assignment(
                    SplitAssignmentError::BatchTooLarge {
                        plan_node_id: delivery.scan.plan_node_id(),
                        splits: splits.len(),
                    },
                ));
            }
            // A destination that already finished needs nothing more, and
            // enumerating splits for it would allocate sequences no one will
            // ever accept.
            if self
                .task_state
                .get(&target)
                .is_some_and(|state| state.finished)
            {
                delivery.all_recipients_accepted = false;
                continue;
            }
            // Sequences are allocated once and the resulting immutable request
            // stays alive until a strict acknowledgement confirms it. A retry
            // never enumerates splits or allocates a replacement sequence.
            let assignment = self.sequences.entry(target.clone()).or_default().assign(
                delivery.scan.plan_node_id(),
                splits,
                delivery.no_more_splits,
                self.encoders.get(&delivery.scan).cloned().ok_or_else(|| {
                    SplitAssignmentDriverError::SplitSource {
                        scan: Some(delivery.scan),
                        detail: "missing exact connector read encoder".to_owned(),
                    }
                })?,
            )?;
            let request = super::super::connector_domain::TaskUpdateRequest::new(
                target.task_key,
                vec![assignment],
            );

            let ticket = self
                .transport
                .begin(self.execution_id, &target, &request)
                .map_err(|error| SplitAssignmentDriverError::Transport {
                    target: target.clone(),
                    detail: error.detail().to_owned(),
                })?;
            self.task_state.entry(target.clone()).or_default().in_flight = true;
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
            self.delivery = Some(delivery);
            return Ok(true);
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
                    PendingCoverage::Provider(pruning) => {
                        if let Some(receipts) = &self.receipts {
                            receipts.record_provider(EnumerationReceipt {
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
                            marker = novarocks_failpoint::observation_marker::MV_AGGREGATE_SCOPE_SCAN_EMPTY_ACKNOWLEDGED,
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
    /// Idempotent, and after it no assignment may be produced or sent. A
    /// replacement round builds a new driver rather than reviving this one.
    pub(crate) fn close(&mut self) {
        self.closed = true;
        self.stop.stop();
    }

    #[cfg(test)]
    fn send_until_confirmed(
        &self,
        target: &AssignmentTarget,
        request: &super::super::connector_domain::TaskUpdateRequest,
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
                        target.backend_idx,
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
                        backend_idx = target.backend_idx,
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
        target.backend_idx,
        retryable_attempts,
        elapsed.as_millis(),
        last_error.detail(),
    ))
}

/// Validate that an Accepted acknowledgement covers exactly the immutable
/// request that produced it. This remains pure so mocked transport tests cover
/// malformed and stale acknowledgements without a live backend.
fn validate_accepted_ack<'a>(
    request: &super::super::connector_domain::TaskUpdateRequest,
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
    let max_sequence = assignment.splits().last().map(|split| split.sequence_id());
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
mod tests {
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    use novarocks_execution_types::{AttemptId, QueryId};

    use crate::query_execution::connector_domain::TaskUpdateRequest;

    use super::*;

    struct ScriptedTransport {
        outcomes: Mutex<VecDeque<Result<TaskUpdateOutcome, TaskUpdateTransportError>>>,
        requests: Mutex<Vec<usize>>,
        stop_after_first_send: bool,
    }

    impl TaskUpdateTransport for ScriptedTransport {
        fn begin(
            &self,
            _execution_id: QueryExecutionId,
            _target: &AssignmentTarget,
            request: &TaskUpdateRequest,
        ) -> Result<TaskUpdateTicket, TaskUpdateTransportError> {
            self.requests
                .lock()
                .expect("scripted transport requests")
                .push(std::ptr::from_ref(request).addr());
            Ok(TaskUpdateTicket(1))
        }

        fn poll(
            &self,
            _ticket: TaskUpdateTicket,
            stop: &SplitAssignmentStop,
        ) -> Option<Result<TaskUpdateOutcome, TaskUpdateTransportError>> {
            if self.stop_after_first_send {
                stop.stop();
            }
            Some(
                self.outcomes
                    .lock()
                    .expect("scripted transport outcomes")
                    .pop_front()
                    .expect("scripted transport has an outcome"),
            )
        }
    }

    fn target() -> AssignmentTarget {
        AssignmentTarget {
            backend_idx: 7,
            task_key: UniqueId::new(8, 9),
        }
    }

    fn retry_policy(error_duration: Duration, initial_backoff: Duration) -> TaskUpdateRetryPolicy {
        TaskUpdateRetryPolicy::try_new(
            error_duration,
            error_duration,
            initial_backoff,
            initial_backoff,
        )
        .expect("valid retry policy")
    }

    fn driver(
        transport: Arc<dyn TaskUpdateTransport>,
        retry_policy: TaskUpdateRetryPolicy,
        stop: SplitAssignmentStop,
    ) -> SplitAssignmentDriver {
        let execution_id =
            QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).expect("attempt id"))
                .expect("execution id");
        SplitAssignmentDriver::new(
            execution_id,
            transport,
            BTreeMap::new(),
            1,
            BTreeMap::new(),
            retry_policy,
            stop,
        )
    }

    #[test]
    fn retryable_unknown_outcome_reuses_the_same_immutable_request() {
        let transport = Arc::new(ScriptedTransport {
            outcomes: Mutex::new(VecDeque::from([
                Err(TaskUpdateTransportError::retryable_network("ack dropped")),
                Ok(TaskUpdateOutcome::Accepted(Vec::new())),
            ])),
            requests: Mutex::new(Vec::new()),
            stop_after_first_send: false,
        });
        let stop = SplitAssignmentStop::default();
        let driver = driver(
            Arc::clone(&transport) as Arc<dyn TaskUpdateTransport>,
            retry_policy(Duration::from_millis(50), Duration::from_millis(1)),
            stop,
        );
        let target = target();
        let request = TaskUpdateRequest::new(target.task_key, Vec::new());

        assert!(matches!(
            driver.send_until_confirmed(&target, &request),
            Ok(TaskUpdateOutcome::Accepted(_))
        ));
        assert_eq!(
            *transport
                .requests
                .lock()
                .expect("scripted transport requests"),
            vec![std::ptr::from_ref(&request).addr(); 2]
        );
    }

    #[test]
    fn fatal_transport_error_is_not_retried() {
        let transport = Arc::new(ScriptedTransport {
            outcomes: Mutex::new(VecDeque::from([Err(TaskUpdateTransportError::fatal(
                "request encoding failed",
            ))])),
            requests: Mutex::new(Vec::new()),
            stop_after_first_send: false,
        });
        let stop = SplitAssignmentStop::default();
        let driver = driver(
            Arc::clone(&transport) as Arc<dyn TaskUpdateTransport>,
            retry_policy(Duration::from_millis(50), Duration::from_millis(1)),
            stop,
        );
        let target = target();
        let request = TaskUpdateRequest::new(target.task_key, Vec::new());

        let error = driver
            .send_until_confirmed(&target, &request)
            .expect_err("fatal transport failure must stop the send");
        assert_eq!(error.kind(), TaskUpdateTransportErrorKind::Fatal);
        assert_eq!(
            transport
                .requests
                .lock()
                .expect("scripted transport requests")
                .len(),
            1
        );
    }

    #[test]
    fn exhausted_retry_budget_keeps_the_last_network_error_and_context() {
        let transport = Arc::new(ScriptedTransport {
            outcomes: Mutex::new(VecDeque::from([Err(
                TaskUpdateTransportError::retryable_network("last response lost"),
            )])),
            requests: Mutex::new(Vec::new()),
            stop_after_first_send: false,
        });
        let stop = SplitAssignmentStop::default();
        let driver = driver(
            Arc::clone(&transport) as Arc<dyn TaskUpdateTransport>,
            retry_policy(Duration::from_millis(2), Duration::from_millis(2)),
            stop,
        );
        let target = target();
        let request = TaskUpdateRequest::new(target.task_key, Vec::new());

        let error = driver
            .send_until_confirmed(&target, &request)
            .expect_err("retry budget must eventually expire");
        assert_eq!(error.kind(), TaskUpdateTransportErrorKind::RetryableNetwork);
        assert!(error.detail().contains("backend=7"));
        assert!(error.detail().contains("attempts=1"));
        assert!(error.detail().contains("elapsed_ms="));
        assert!(error.detail().contains("last response lost"));
    }

    #[test]
    fn stop_interrupts_retry_backoff_without_waiting_for_the_budget() {
        let transport = Arc::new(ScriptedTransport {
            outcomes: Mutex::new(VecDeque::from([Err(
                TaskUpdateTransportError::retryable_network("connection reset"),
            )])),
            requests: Mutex::new(Vec::new()),
            stop_after_first_send: true,
        });
        let stop = SplitAssignmentStop::default();
        let driver = driver(
            Arc::clone(&transport) as Arc<dyn TaskUpdateTransport>,
            retry_policy(Duration::from_secs(2), Duration::from_secs(1)),
            stop,
        );
        let target = target();
        let request = TaskUpdateRequest::new(target.task_key, Vec::new());
        let started = Instant::now();

        let error = driver
            .send_until_confirmed(&target, &request)
            .expect_err("stop must interrupt retry backoff");
        assert_eq!(error.kind(), TaskUpdateTransportErrorKind::Closed);
        assert!(started.elapsed() < Duration::from_millis(100));
    }

    #[test]
    fn malformed_ack_shape_is_a_fatal_contract_error() {
        let request = TaskUpdateRequest::new(UniqueId::new(8, 9), Vec::new());
        let error = validate_accepted_ack(&request, &[])
            .expect_err("an empty request may not accept a malformed empty acknowledgement");
        assert!(error.contains("node count"));
    }

    #[test]
    fn split_source_error_names_the_scan_it_belongs_to() {
        assert!(
            SplitAssignmentDriverError::SplitSource {
                scan: Some(ScanNodeKey::new(FragmentId::from(3u32), 7)),
                detail: "closed".to_owned()
            }
            .to_string()
            .contains("fragment 3 node 7")
        );
    }

    #[test]
    fn two_fragments_scanning_at_the_same_node_keep_their_own_tasks() {
        // What this catches: a plan that numbers its nodes per fragment gives
        // every fragment a node 0, so keying admitted tasks by the node alone
        // merges two scans and leaves one of them reading nothing.
        let left = ScanNodeKey::new(FragmentId::from(1u32), 0);
        let right = ScanNodeKey::new(FragmentId::from(2u32), 0);
        assert_ne!(left, right);
        let tasks = BTreeMap::from([(left, vec![target()]), (right, Vec::new())]);
        assert_eq!(tasks.len(), 2);
        assert_eq!(tasks[&left], vec![target()]);
        assert!(tasks[&right].is_empty());
    }
}
