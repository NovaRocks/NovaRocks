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

//! The split-assignment resource one execution round owns.
//!
//! Aborting the original execution closes every split source and sender.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use novarocks_connector_api::connector::ConnectorReadWireEncoder;
use novarocks_connector_api::connector::read_stack::{
    ConnectorReadColumnHandle, ConnectorSplitSource,
};
use novarocks_connector_api::connector::read_stack::{ConnectorSplitBatch, SplitSourceProfile};
use novarocks_rpc_codec::lifecycle::QueryExecutionId;

use super::scheduler::{
    AssignmentTarget, SplitAssignmentScheduler, SplitAssignmentSchedulerError, SplitAssignmentStop,
};
use super::transport::TaskUpdateTransport;
use crate::runtime_filter::feedback::{InitialSplitFeedbackWait, RuntimeFilterFeedbackState};
use novarocks_attempt::config::TaskUpdateRetryPolicy;

/// How many splits one batch pulls from a source.
///
/// Bounded well below the wire limit so a slow task's queue drains between
/// batches instead of filling in one shot.
pub(crate) const DEFAULT_PUMP_BATCH_SIZE: usize = 256;

/// How long the pump waits when no source could make progress.
const FEEDBACK_RECHECK: std::time::Duration = std::time::Duration::from_millis(2);
#[cfg(test)]
pub(crate) const DEFAULT_INITIAL_DYNAMIC_FILTER_WAIT_CAP: Duration = Duration::from_secs(1);

/// One connector scan's split source, with the scan it feeds.
pub(crate) struct RoundSplitSource {
    pub(crate) scan: super::ScanNodeKey,
    pub(crate) source: super::SupervisedSplitSource,
    pub(crate) encoder: Arc<dyn ConnectorReadWireEncoder>,
    /// FE admission state is query-attempt local and shared only with this
    /// attempt's control readers.  The source observes it afresh for every
    /// batch; already emitted splits are never revisited.
    pub(crate) feedback: Arc<RuntimeFilterFeedbackState>,
    /// Exact carrier binding -> opaque connector column mapping frozen by the
    /// prepared scan.  A feedback channel can constrain no other column.
    pub(crate) feedback_bindings: Vec<(u32, ConnectorReadColumnHandle)>,
    pub(crate) initial_wait_initialized: bool,
    pub(crate) initial_wait_deadline: Option<Instant>,
    // All enclosing source backings retire before this fixed original alias.
    pub(crate) _backing: Option<crate::task_execution::blocking_io::ConnectorBlockingIoBacking>,
}

/// The per-round owner of every split source and the scheduler that drains them.
pub(crate) struct RoundSplitAssignment {
    scheduler: SplitAssignmentScheduler,
    sources: Vec<Option<RoundSplitSource>>,
    stop: SplitAssignmentStop,
    /// Closing owns source cleanup. It is deliberately independent from
    /// `stop`: the coordinator can signal stop before the serial pump reaches
    /// cleanup, and that pump must still release every source afterwards.
    closed: bool,
    /// Next source considered for one bounded enumeration operation.
    next_source: usize,
    waiting_sources: BTreeMap<usize, Arc<SplitBatchReadiness>>,
    started_at: Instant,
    initial_dynamic_filter_wait_cap: Duration,
}

/// What one admitted synchronous split-source operation produced.
pub(crate) enum RoundSplitEnumeration {
    Ready(Box<RoundSplitEnumerationRequest>),
    /// Every remaining source is temporarily blocked by feedback or task
    /// backpressure. The owner parks outside Connector admission.
    Idle(Duration),
    WaitingForSource,
    Finished,
}

/// One source moved into an ordinary blocking job.
pub(crate) struct RoundSplitEnumerationRequest {
    slot: usize,
    dynamic_filter:
        Option<novarocks_connector_api::connector::read_stack::ConnectorReadDynamicFilterSnapshot>,
    started_at: Instant,
    initial_dynamic_filter_wait_cap: Duration,
    source: RoundSplitSource,
    readiness: Option<Arc<SplitBatchReadiness>>,
}

impl RoundSplitEnumerationRequest {
    pub(crate) fn join_pin(
        &self,
    ) -> Option<crate::task_execution::blocking_io::ConnectorBlockingIoJoinPin> {
        self.source.source.join_pin()
    }
}

/// One completed Connector call, including the source the serial owner must
/// either adopt or close through supervised work.
pub(crate) struct RoundSplitEnumerationResult {
    pub(crate) slot: usize,
    pub(crate) batch: Result<
        Option<
            ConnectorSplitBatch<novarocks_connector_api::connector::read_stack::ConnectorReadSplit>,
        >,
        SplitAssignmentSchedulerError,
    >,
    pub(crate) source: RoundSplitSource,
    waiting: Option<Arc<SplitBatchReadiness>>,
}

struct SplitBatchReadiness {
    changed: AtomicBool,
    pump: Waker,
}

impl Wake for SplitBatchReadiness {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.changed.store(true, Ordering::Release);
        self.pump.wake_by_ref();
    }
}

impl RoundSplitAssignment {
    pub(crate) fn join_pins(
        &self,
    ) -> Vec<crate::task_execution::blocking_io::ConnectorBlockingIoJoinPin> {
        self.sources
            .iter()
            .flatten()
            .filter_map(|source| source.source.join_pin())
            .collect()
    }
    pub(crate) fn new(
        execution_id: QueryExecutionId,
        transport: Arc<dyn TaskUpdateTransport>,
        tasks: BTreeMap<super::ScanNodeKey, Vec<AssignmentTarget>>,
        max_queued_splits_per_task: u64,
        sources: Vec<RoundSplitSource>,
        retry_policy: TaskUpdateRetryPolicy,
        initial_dynamic_filter_wait_cap: Duration,
    ) -> Self {
        let stop = SplitAssignmentStop::default();
        Self {
            scheduler: SplitAssignmentScheduler::new(
                execution_id,
                transport,
                tasks,
                max_queued_splits_per_task,
                sources
                    .iter()
                    .map(|source| (source.scan, Arc::clone(&source.encoder)))
                    .collect(),
                retry_policy,
                stop.clone(),
            ),
            sources: sources.into_iter().map(Some).collect(),
            stop,
            closed: false,
            next_source: 0,
            waiting_sources: BTreeMap::new(),
            started_at: Instant::now(),
            initial_dynamic_filter_wait_cap,
        }
    }

    pub(crate) fn with_enumeration_receipts(
        mut self,
        receipts: Arc<super::SplitEnumerationReceipts>,
    ) -> Self {
        self.scheduler.install_enumeration_receipts(receipts);
        self
    }

    pub(crate) fn install_deferred_encoder(
        &mut self,
        cover: crate::query_execution::attempt_initialization::ScopeCoverKey,
        encoder: Arc<dyn ConnectorReadWireEncoder>,
    ) {
        self.scheduler.install_deferred_encoder(cover, encoder);
    }

    pub(crate) fn adopt_deferred_source(&mut self, source: RoundSplitSource) {
        // Existing indices stay stable. One deferred leaf supplies each
        // source, even if it shares its destination Task with another leaf.
        assert!(!self.scheduler.is_terminal_for(source.scan));
        assert!(
            !self
                .sources
                .iter()
                .flatten()
                .any(|owned| owned.scan == source.scan)
        );
        self.sources.push(Some(source));
    }

    pub(crate) fn deliver_proven_empty_scope(
        &mut self,
        proof: crate::query_execution::attempt_initialization::AuthorizedEmptyScope,
    ) -> Result<(), SplitAssignmentSchedulerError> {
        self.scheduler.start_proven_empty_scope_delivery(proof)
    }

    /// A handle that closes this round's assignment from another thread.
    ///
    /// Cancellation reaches the coordinator on the statement thread while the
    /// pump may be blocked in a batch request, so the stop signal has to be
    /// observable without holding the round.
    pub(crate) fn stop_handle(&self) -> SplitAssignmentStop {
        self.stop.clone()
    }

    /// Runs at most one synchronous Connector enumeration operation.
    ///
    /// The process supervisor calls this under one ordinary permit. It never
    /// sends a TaskUpdate or waits for an acknowledgement; the serial owner
    /// adopts the returned batch first and starts transport work separately.
    #[cfg(test)]
    pub(crate) fn enumerate_once(
        &mut self,
    ) -> Result<RoundSplitEnumeration, SplitAssignmentSchedulerError> {
        self.enumerate_with_wake(None)
    }

    pub(crate) fn enumerate_with_wake(
        &mut self,
        wake: Option<&Waker>,
    ) -> Result<RoundSplitEnumeration, SplitAssignmentSchedulerError> {
        if self.closed || self.stop.is_stopped() {
            return Err(SplitAssignmentSchedulerError::Closed);
        }
        let mut pending = false;
        let mut feedback_wait_deadline = None;
        let source_count = self.sources.len();
        let mut selected = None;
        for offset in 0..source_count {
            let index = (self.next_source + offset) % source_count;
            let Some(source) = self.sources[index].as_ref() else {
                continue;
            };
            let scan = source.scan;
            if self.scheduler.is_terminal_for(scan) {
                continue;
            }
            pending = true;
            if self.scheduler.is_backpressured(scan) {
                continue;
            }
            if self
                .waiting_sources
                .get(&index)
                .is_some_and(|ready| !ready.changed.load(Ordering::Acquire))
            {
                continue;
            }
            let source = self.sources[index]
                .as_mut()
                .expect("the selected source remains owned by the round");
            if !source.initial_wait_initialized {
                selected = Some((index, None));
                break;
            }
            if let Some(deadline) = source.initial_wait_deadline {
                let decision = (Instant::now() < deadline).then(|| {
                    source.feedback.initial_split_feedback_wait(
                        scan,
                        source
                            .feedback_bindings
                            .iter()
                            .map(|(binding_id, _)| *binding_id),
                    )
                });
                if decision == Some(InitialSplitFeedbackWait::Pending) {
                    feedback_wait_deadline = Some(
                        feedback_wait_deadline
                            .map_or(deadline, |current: Instant| current.min(deadline)),
                    );
                    continue;
                }
                #[cfg(novarocks_dev_controls)]
                if !source.feedback_bindings.is_empty() {
                    let outcome = match decision {
                        None => "deadline_elapsed",
                        Some(InitialSplitFeedbackWait::Ready) => "ready",
                        Some(InitialSplitFeedbackWait::IneligibleCycle) => "cycle_skip",
                        Some(InitialSplitFeedbackWait::Pending) => unreachable!("wait is pending"),
                    };
                    source
                        .feedback
                        .observe_initial_split_feedback_wait(scan, outcome);
                }
                source.initial_wait_deadline = None;
            }
            let dynamic_filter = source
                .feedback
                .snapshot_for_scan(scan, &source.feedback_bindings);
            selected = Some((index, Some(dynamic_filter)));
            break;
        }

        let Some((index, dynamic_filter)) = selected else {
            if !pending {
                return Ok(RoundSplitEnumeration::Finished);
            }
            // Source readiness and queue capacity both notify the pump. Only
            // the initial feedback connector still needs a timed recheck.
            let Some(deadline) = feedback_wait_deadline else {
                return Ok(RoundSplitEnumeration::WaitingForSource);
            };
            let wait = deadline
                .saturating_duration_since(Instant::now())
                .min(FEEDBACK_RECHECK);
            return Ok(RoundSplitEnumeration::Idle(wait));
        };
        self.next_source = (index + 1) % source_count.max(1);
        let source = self.sources[index]
            .take()
            .expect("the selected source remains owned by the round");
        let readiness = wake.filter(|_| dynamic_filter.is_some()).map(|wake| {
            let readiness = self.waiting_sources.remove(&index).unwrap_or_else(|| {
                Arc::new(SplitBatchReadiness {
                    changed: AtomicBool::new(false),
                    pump: wake.clone(),
                })
            });
            readiness.changed.store(false, Ordering::Release);
            readiness
        });
        Ok(RoundSplitEnumeration::Ready(Box::new(
            RoundSplitEnumerationRequest {
                slot: index,
                source,
                dynamic_filter,
                started_at: self.started_at,
                initial_dynamic_filter_wait_cap: self.initial_dynamic_filter_wait_cap,
                readiness,
            },
        )))
    }

    /// Performs the only Connector call in one ordinary blocking job.
    #[cfg(test)]
    pub(crate) fn enumerate_source(
        request: RoundSplitEnumerationRequest,
    ) -> RoundSplitEnumerationResult {
        Self::enumerate_source_inner(request, None)
    }
    pub(crate) fn enumerate_source_retained(
        request: RoundSplitEnumerationRequest,
        retained: &crate::task_execution::blocking_io::ConnectorSourceCloseResult<'_>,
    ) -> RoundSplitEnumerationResult {
        Self::enumerate_source_inner(request, Some(retained))
    }
    fn enumerate_source_inner(
        mut request: RoundSplitEnumerationRequest,
        retained: Option<&crate::task_execution::blocking_io::ConnectorSourceCloseResult<'_>>,
    ) -> RoundSplitEnumerationResult {
        use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
        use novarocks_query::execution_error::QueryFailureReason;
        let scan = request.source.scan;
        let mut waiting = None;
        let batch = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let Some(dynamic_filter) = request.dynamic_filter.as_ref() else {
                let requested = request
                    .source
                    .source
                    .initial_dynamic_filter_wait_request()
                    .min(request.initial_dynamic_filter_wait_cap);
                request.source.initial_wait_initialized = true;
                request.source.initial_wait_deadline =
                    (!requested.is_zero()).then(|| request.started_at + requested);
                return Ok(None);
            };
            let source = &mut request.source.source;
            let Some(readiness) = &request.readiness else {
                return source
                    .next_batch(DEFAULT_PUMP_BATCH_SIZE, dynamic_filter)
                    .map(Some);
            };
            let waker = Waker::from(Arc::clone(readiness));
            match source.poll_next_batch(
                &mut Context::from_waker(&waker),
                DEFAULT_PUMP_BATCH_SIZE,
                dynamic_filter,
            ) {
                Poll::Ready(batch) => batch.map(Some),
                Poll::Pending => {
                    waiting = request.readiness.take();
                    Ok(None)
                }
            }
        }))
        .map_err(|original| {
            if let Some(retained) = retained {
                retained.record_panic(original);
            } else {
                drop(original);
            }
            SplitAssignmentSchedulerError::SourceEnumeration {
                scan,
                fact: QueryFailureReason::SplitAssignmentFailed.failure_fact(),
                detail: SafeDetail::truncating(
                    "the connector split source panicked while enumerating",
                ),
            }
        })
        .and_then(|batch| {
            batch.map_err(|error| SplitAssignmentSchedulerError::SourceEnumeration {
                scan,
                fact: error.failure_fact(),
                detail: SafeDetail::truncating("enumerating the connector split source failed"),
            })
        });
        RoundSplitEnumerationResult {
            slot: request.slot,
            source: request.source,
            batch,
            waiting,
        }
    }

    /// Restores the source before the batch can change scheduler state.
    pub(crate) fn adopt_enumeration(
        &mut self,
        result: RoundSplitEnumerationResult,
    ) -> Result<
        Option<(
            super::ScanNodeKey,
            ConnectorSplitBatch<novarocks_connector_api::connector::read_stack::ConnectorReadSplit>,
        )>,
        SplitAssignmentSchedulerError,
    > {
        let scan = result.source.scan;
        let slot = self
            .sources
            .get_mut(result.slot)
            .expect("an enumerated source retains its exact round slot");
        assert!(
            slot.is_none(),
            "an enumerated source can be adopted only once"
        );
        *slot = Some(result.source);
        if let Some(waiting) = result.waiting {
            self.waiting_sources.insert(result.slot, waiting);
        }
        result.batch.map(|batch| batch.map(|batch| (scan, batch)))
    }

    /// No worker used this lent request. Return the exact source to the same
    /// slot before the assignment owner closes it.
    pub(crate) fn restore_unpublished_enumeration(
        &mut self,
        request: RoundSplitEnumerationRequest,
    ) {
        let slot = self
            .sources
            .get_mut(request.slot)
            .expect("an unpublished enumeration retains its original slot");
        assert!(
            slot.is_none(),
            "an enumeration input can be returned only once"
        );
        *slot = Some(request.source);
        if let Some(readiness) = request.readiness {
            assert!(
                self.waiting_sources
                    .insert(request.slot, readiness)
                    .is_none()
            );
        }
    }

    /// Applies one already-enumerated batch and performs its TaskUpdate waits.
    ///
    /// This method must run outside Connector ordinary admission.
    pub(crate) fn deliver(
        &mut self,
        scan: super::ScanNodeKey,
        batch: ConnectorSplitBatch<
            novarocks_connector_api::connector::read_stack::ConnectorReadSplit,
        >,
    ) -> Result<bool, SplitAssignmentSchedulerError> {
        let no_more_splits = batch.no_more_splits();
        let (splits, enumeration) = batch.into_parts();
        let splits = splits
            .into_iter()
            .map(super::super::connector_domain::Split::new)
            .collect::<Vec<_>>();
        let has_work = !splits.is_empty();
        if !has_work && !no_more_splits {
            return Ok(false);
        }
        let placement = self.scheduler.distribute(scan, splits)?;
        self.scheduler
            .start_delivery(scan, placement, enumeration)?;
        Ok(true)
    }

    pub(crate) fn drive_delivery(&mut self) -> Result<bool, SplitAssignmentSchedulerError> {
        self.scheduler.drive_delivery()
    }

    pub(crate) fn next_delivery_wake_at(&self) -> Option<Instant> {
        self.scheduler.next_delivery_wake_at()
    }

    pub(crate) fn delivery_in_progress(&self) -> bool {
        self.scheduler.delivery_in_progress()
    }

    /// Close every source once, isolating each connector hook. Normal domain
    /// errors are facts; only the outer original job proves physical exit.
    fn close_sources(
        &mut self,
        collect_profile: bool,
        retained: Option<&crate::task_execution::blocking_io::ConnectorSourceCloseResult<'_>>,
    ) -> Result<SplitSourceProfile, SplitAssignmentSchedulerError> {
        use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
        if self.closed {
            return Ok(SplitSourceProfile::default());
        }
        self.closed = true;
        self.stop.stop();
        self.scheduler.close();
        let mut total = SplitSourceProfile::default();
        let mut first_error = None;
        for entry in self.sources.iter_mut().flatten() {
            if collect_profile {
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    entry.source.profile_snapshot()
                })) {
                    Ok(profile) => {
                        total.files_considered = total
                            .files_considered
                            .saturating_add(profile.files_considered);
                        total.files_pruned =
                            total.files_pruned.saturating_add(profile.files_pruned);
                        total.files_expanded =
                            total.files_expanded.saturating_add(profile.files_expanded);
                        total.splits_emitted =
                            total.splits_emitted.saturating_add(profile.splits_emitted);
                    }
                    Err(payload) => {
                        first_error.get_or_insert_with(|| {
                            source_close_panic(entry.scan, SourceClosePanic::Profile)
                        });
                        // This runs on the same original blocking job. A real
                        // payload destructor panic escapes to its existing
                        // supervisor and cannot mint the normal join proof.
                        if let Some(retained) = retained {
                            retained.record_panic(payload);
                        } else {
                            drop(payload);
                        }
                    }
                }
            }
            // SupervisedSplitSource sets its once-close flag before entering
            // the connector. Its Drop will never rerun this interrupted hook.
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| entry.source.close())) {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    first_error.get_or_insert_with(|| SplitAssignmentSchedulerError::SourceClose {
                        scan: entry.scan,
                        fact: error.failure_fact(),
                        detail: SafeDetail::truncating("closing the connector split source failed"),
                    });
                    if let Some(retained) = retained {
                        retained.record_error(error);
                    } else {
                        drop(error);
                    }
                }
                Err(payload) => {
                    first_error.get_or_insert_with(|| {
                        source_close_panic(entry.scan, SourceClosePanic::Close)
                    });
                    if let Some(retained) = retained {
                        retained.record_panic(payload);
                    } else {
                        drop(payload);
                    }
                }
            }
        }
        if let Some(retained) = retained {
            for entry in self.sources.iter_mut().flatten() {
                if let Err(error) = entry.source.retire_in(retained) {
                    retained.record_error(error);
                }
            }
        }
        first_error.map_or(Ok(total), Err)
    }

    /// Consumes the original assignment so its actual sources, transport and
    /// captures have all retired before this original blocking job returns.
    #[cfg(test)]
    pub(crate) fn close_with_profile(
        mut self,
    ) -> Result<SplitSourceProfile, SplitAssignmentSchedulerError> {
        let failure = std::sync::Mutex::new(None);
        let panic = std::sync::Mutex::new(None);
        let unproven = std::sync::atomic::AtomicBool::new(false);
        let retained = crate::task_execution::blocking_io::ConnectorSourceCloseResult::for_fixture(
            &failure, &panic, &unproven,
        );
        let result = self.close_sources(true, Some(&retained));
        drop(self);
        result
    }

    pub(crate) fn close_with_profile_in(
        &mut self,
        retained: &crate::task_execution::blocking_io::ConnectorSourceCloseResult<'_>,
    ) -> Result<SplitSourceProfile, SplitAssignmentSchedulerError> {
        self.close_sources(true, Some(retained))
    }

    /// Idempotent fallback for owners that have not reached serial close.
    #[cfg(test)]
    pub(crate) fn close(&mut self) {
        let failure = std::sync::Mutex::new(None);
        let panic = std::sync::Mutex::new(None);
        let unproven = std::sync::atomic::AtomicBool::new(false);
        let retained = crate::task_execution::blocking_io::ConnectorSourceCloseResult::for_fixture(
            &failure, &panic, &unproven,
        );
        if let Err(error) = self.close_sources(false, Some(&retained)) {
            tracing::warn!(error = %error, "closing the original split assignment failed");
        }
    }
}

impl Drop for RoundSplitAssignment {
    fn drop(&mut self) {
        // Actual close is borrowed by the original pump/initializer. View Drop
        // only stops production; it never invokes Connector callbacks or jobs.
        self.stop.stop();
    }
}

pub(crate) type RoundSplitAssignmentStop = SplitAssignmentStop;

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use novarocks_connector_api::connector::read_stack::{
        ConnectorReadDynamicFilterSnapshot, ConnectorReadSplit, ConnectorSplitBatch,
        ConnectorSplitSource,
    };
    use novarocks_connector_types::ConnectorError;
    use novarocks_execution_types::{AttemptId, QueryId};

    use crate::query_execution::connector_domain::TaskSplitAssignments;
    use crate::query_execution::split_assignment::{
        TaskUpdateOutcome, TaskUpdateTicket, TaskUpdateTransportError,
    };

    use super::*;

    struct NeverSend;

    impl TaskUpdateTransport for NeverSend {
        fn progress(
            &self,
            _: &crate::query_execution::split_assignment::AssignmentTarget,
            node: i32,
        ) -> Option<crate::query_execution::split_assignment::TargetProgress> {
            crate::query_execution::split_assignment::installed_test_progress(node)
        }
        fn begin(
            &self,
            _execution_id: QueryExecutionId,
            _target: &AssignmentTarget,
            _request: &TaskSplitAssignments,
        ) -> Result<TaskUpdateTicket, TaskUpdateTransportError> {
            panic!("closing a round must not send a task update")
        }

        fn poll(
            &self,
            _ticket: TaskUpdateTicket,
            _stop: &SplitAssignmentStop,
        ) -> Option<Result<TaskUpdateOutcome, TaskUpdateTransportError>> {
            panic!("closing a round must not poll a task update")
        }
    }

    struct CloseCountingSource {
        close_calls: Arc<AtomicUsize>,
    }

    impl ConnectorSplitSource for CloseCountingSource {
        fn next_batch(
            &mut self,
            _max_size: usize,
            _dynamic_filter: &ConnectorReadDynamicFilterSnapshot,
        ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
            panic!("close lifecycle tests must not enumerate splits")
        }

        fn is_finished(&self) -> bool {
            false
        }

        fn close(&mut self) -> Result<(), ConnectorError> {
            self.close_calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    struct InertCodec;

    impl ConnectorReadWireEncoder for InertCodec {
        fn owner(&self) -> &str {
            "round-close-test"
        }

        fn encode_relation_payload(
            &self,
            _relation: &novarocks_connector_api::connector::read_stack::ConnectorReadRelation,
        ) -> Result<
            novarocks_connector_types::ConnectorReadRelationPayload,
            novarocks_connector_types::ConnectorCodecError,
        > {
            unreachable!("close lifecycle tests must not encode relations")
        }

        fn encode_column_payload(
            &self,
            _column: &novarocks_connector_api::connector::read_stack::ConnectorReadColumnHandle,
        ) -> Result<
            novarocks_connector_types::ConnectorEncodedPayload,
            novarocks_connector_types::ConnectorCodecError,
        > {
            unreachable!("close lifecycle tests must not encode columns")
        }

        fn encode_transaction_payload(
            &self,
            _transaction: &novarocks_connector_api::connector::read_stack::ConnectorReadTransactionHandle,
        ) -> Result<
            novarocks_connector_types::ConnectorEncodedPayload,
            novarocks_connector_types::ConnectorCodecError,
        > {
            unreachable!("close lifecycle tests must not encode transactions")
        }

        fn encode_split_payload(
            &self,
            _split: &ConnectorReadSplit,
        ) -> Result<
            novarocks_connector_types::ConnectorReadSplitPayload,
            novarocks_connector_types::ConnectorCodecError,
        > {
            unreachable!("close lifecycle tests must not encode splits")
        }
    }

    fn fixture_execution() -> QueryExecutionId {
        QueryExecutionId::new(
            QueryId::new(9, 9),
            AttemptId::new(1).expect("attempt id must be valid"),
        )
        .expect("execution id must be valid")
    }

    fn assignment(close_calls: Arc<AtomicUsize>) -> RoundSplitAssignment {
        assignment_with_source(
            Box::new(CloseCountingSource { close_calls }),
            DEFAULT_INITIAL_DYNAMIC_FILTER_WAIT_CAP,
        )
    }

    fn assignment_with_source(
        source: Box<dyn ConnectorSplitSource>,
        initial_wait: Duration,
    ) -> RoundSplitAssignment {
        let execution_id = fixture_execution();
        RoundSplitAssignment::new(
            execution_id,
            Arc::new(NeverSend),
            BTreeMap::new(),
            1,
            vec![RoundSplitSource {
                scan: crate::query_execution::split_assignment::ScanNodeKey::new(1u32, 7),
                source: super::super::SupervisedSplitSource::fixture(source),
                encoder: Arc::new(InertCodec),
                feedback: Arc::new(
                    RuntimeFilterFeedbackState::new(execution_id, Default::default())
                        .expect("empty feedback declaration"),
                ),
                feedback_bindings: Vec::new(),
                initial_wait_initialized: false,
                initial_wait_deadline: None,
                _backing: None,
            }],
            TaskUpdateRetryPolicy::default(),
            initial_wait,
        )
    }

    #[test]
    fn runtime_filter_content_demand_delays_the_original_target_split_source() {
        use crate::runtime_filter::{
            feedback::TaskRuntimeFilterFeedback,
            install_encoder::{
                CoordinatorRuntimeFilterFeedbackChannel,
                CoordinatorRuntimeFilterFeedbackDeclaration,
                CoordinatorRuntimeFilterFeedbackPublisherOwner,
                CoordinatorRuntimeFilterFeedbackPublisherSlot,
                CoordinatorRuntimeFilterFeedbackScanBinding,
                CoordinatorRuntimeFilterFeedbackWaitEligibility,
            },
        };
        use novarocks_execution::runtime_filter::{
            contribution::{MembershipValues, ValueDomainDelta},
            feedback_domain::RuntimeFilterFeedbackDomain,
        };
        use novarocks_proto::filter;

        struct TargetSource(Arc<AtomicUsize>);
        impl ConnectorSplitSource for TargetSource {
            fn initial_dynamic_filter_wait_request(&self) -> Duration {
                Duration::from_secs(60)
            }
            fn next_batch(
                &mut self,
                _size: usize,
                filter: &ConnectorReadDynamicFilterSnapshot,
            ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                assert!(filter.is_empty_content_demand());
                Ok(ConnectorSplitBatch::natural_end(
                    Vec::new(),
                    Default::default(),
                ))
            }
            fn is_finished(&self) -> bool {
                false
            }
            fn close(&mut self) -> Result<(), ConnectorError> {
                Ok(())
            }
        }

        let next_calls = Arc::new(AtomicUsize::new(0));
        let mut round = assignment_with_source(
            Box::new(TargetSource(next_calls.clone())),
            Duration::from_secs(60),
        );
        let source = round.sources[0].as_mut().unwrap();
        let execution = fixture_execution();
        let process = novarocks_cluster_types::testkit::worker_process_id();
        let feedback = Arc::new(
            RuntimeFilterFeedbackState::new(
                execution,
                CoordinatorRuntimeFilterFeedbackDeclaration::new([
                    CoordinatorRuntimeFilterFeedbackChannel {
                        channel_id: 13,
                        contract_digest: [9; 32],
                        max_encoded_domain_bytes: 1024,
                        publishers: vec![CoordinatorRuntimeFilterFeedbackPublisherSlot {
                            participant_id: 1,
                            worker_process_id: process,
                            owner: CoordinatorRuntimeFilterFeedbackPublisherOwner::Aggregator,
                        }],
                        scan_bindings: vec![CoordinatorRuntimeFilterFeedbackScanBinding {
                            fragment_id: 1,
                            plan_node_id: 7,
                            binding_id: 17,
                            data_type: arrow::datatypes::DataType::Int64,
                        }],
                        wait_eligibility: CoordinatorRuntimeFilterFeedbackWaitEligibility::Eligible,
                        content_demand: true,
                        required_scope_scans: std::collections::BTreeSet::new(),
                        required_scope_task_key: None,
                    },
                ])
                .unwrap(),
            )
            .unwrap(),
        );
        source.feedback = feedback.clone();
        source.feedback_bindings = vec![(
            17,
            crate::query_execution::package_reads::runtime_filter_test_column(),
        )];

        let RoundSplitEnumeration::Ready(request) = round.enumerate_once().unwrap() else {
            panic!("target source must register its initial wait");
        };
        assert!(
            round
                .adopt_enumeration(RoundSplitAssignment::enumerate_source(*request))
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            round.enumerate_once().unwrap(),
            RoundSplitEnumeration::Idle(_)
        ));
        assert_eq!(next_calls.load(Ordering::SeqCst), 0);

        let payload = RuntimeFilterFeedbackDomain::Exact(ValueDomainDelta::new(
            MembershipValues::int64([]),
            false,
        ))
        .encode(1024)
        .unwrap();
        let envelope = filter::RuntimeFilterEnvelope {
            kind: filter::RuntimeFilterEnvelopeKind::DegradedLogical as i32,
            query_id: Some(novarocks_proto::common::UniqueId {
                hi: execution.query_id().high(),
                lo: execution.query_id().low(),
            }),
            channel_id: 13,
            deployment_epoch: execution.attempt_id().get(),
            schema_digest: vec![9; 32],
            payload,
            ..Default::default()
        };
        feedback
            .admit_task_feedback(
                &TaskRuntimeFilterFeedback::parse(&envelope).unwrap(),
                process,
            )
            .unwrap();
        let RoundSplitEnumeration::Ready(request) = round.enumerate_once().unwrap() else {
            panic!("complete demand releases the target scan");
        };
        let (_, batch) = round
            .adopt_enumeration(RoundSplitAssignment::enumerate_source(*request))
            .unwrap()
            .unwrap();
        assert!(batch.is_empty());
        assert!(batch.no_more_splits());
        assert_eq!(next_calls.load(Ordering::SeqCst), 1);
        round.close();
    }

    #[test]
    fn stop_handle_is_visible_to_the_pump() {
        let stop = RoundSplitAssignmentStop::default();
        assert!(!stop.is_stopped());
        stop.stop();
        assert!(stop.is_stopped());
    }

    #[test]
    fn close_releases_sources_after_an_external_stop() {
        let close_calls = Arc::new(AtomicUsize::new(0));
        let mut assignment = assignment(Arc::clone(&close_calls));

        assignment.stop_handle().stop();
        assignment.close();

        assert_eq!(close_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn close_releases_each_source_only_once() {
        let close_calls = Arc::new(AtomicUsize::new(0));
        let mut assignment = assignment(Arc::clone(&close_calls));

        assignment.close();
        assignment.close();

        assert_eq!(close_calls.load(Ordering::SeqCst), 1);
    }
}

#[derive(Clone, Copy)]
enum SourceClosePanic {
    Profile,
    Close,
}
impl novarocks_execution_types::failure::FailureProjection for SourceClosePanic {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::{
            FailureClass, FailureFact, FailureReason, domain,
        };
        FailureFact::new(
            FailureClass::Unexpected,
            FailureReason::new(
                domain::QUERY,
                std::num::NonZeroU16::new(match self {
                    Self::Profile => 180,
                    Self::Close => 181,
                })
                .unwrap(),
            ),
        )
    }
}
fn source_close_panic(
    scan: super::ScanNodeKey,
    cause: SourceClosePanic,
) -> SplitAssignmentSchedulerError {
    use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
    SplitAssignmentSchedulerError::SourceClose {
        scan,
        fact: cause.failure_fact(),
        detail: SafeDetail::truncating(match cause {
            SourceClosePanic::Profile => {
                "the connector split source profile hook panicked during close"
            }
            SourceClosePanic::Close => "the connector split source close hook panicked",
        }),
    }
}
