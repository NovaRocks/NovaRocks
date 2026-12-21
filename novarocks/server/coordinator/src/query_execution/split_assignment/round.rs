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
    completed_profile: SplitSourceProfile,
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
    profile: SplitSourceProfile,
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
            completed_profile: SplitSourceProfile::default(),
            next_source: 0,
            waiting_sources: BTreeMap::new(),
            started_at: Instant::now(),
            initial_dynamic_filter_wait_cap,
        }
    }

    pub(crate) fn install_deferred_encoder(
        &mut self,
        scan: super::ScanNodeKey,
        encoder: Arc<dyn ConnectorReadWireEncoder>,
    ) {
        self.scheduler.install_deferred_encoder(scan, encoder);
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

    pub(crate) fn deliver_empty_scope(
        &mut self,
        scan: super::ScanNodeKey,
    ) -> Result<(), SplitAssignmentSchedulerError> {
        self.scheduler.start_empty_scope_delivery(scan)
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

    /// One source operation, including normal close on the terminal batch.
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
        let mut profile = SplitSourceProfile::default();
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
        })
        .and_then(|batch| {
            if batch
                .as_ref()
                .is_some_and(ConnectorSplitBatch::no_more_splits)
            {
                // Keep the terminal batch in this job through every pending
                // poll of the same close. A failure discards the unseen batch.
                profile = close_source(&mut request.source, true, retained)?;
            }
            Ok(batch)
        });
        RoundSplitEnumerationResult {
            slot: request.slot,
            source: request.source,
            batch,
            profile,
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
        add_profile(&mut self.completed_profile, result.profile);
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
        let splits = batch
            .into_splits()
            .into_iter()
            .map(super::super::connector_domain::Split::new)
            .collect::<Vec<_>>();
        let has_work = !splits.is_empty();
        if !has_work && !no_more_splits {
            return Ok(false);
        }
        let placement = self.scheduler.distribute(scan, splits)?;
        self.scheduler
            .start_delivery(scan, placement, no_more_splits)?;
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
        if self.closed {
            return Ok(SplitSourceProfile::default());
        }
        self.closed = true;
        self.stop.stop();
        self.scheduler.close();
        let mut total = self.completed_profile;
        let mut first_error = None;
        for entry in self.sources.iter_mut().flatten() {
            if !entry.source.closed() {
                match close_source(entry, collect_profile, retained) {
                    Ok(profile) => add_profile(&mut total, profile),
                    Err(error) => {
                        first_error.get_or_insert(error);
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

/// Runs in the blocking job that owns this source. The original Box remains
/// under the round's retirement owner after its close hook returns.
fn close_source(
    entry: &mut RoundSplitSource,
    collect_profile: bool,
    retained: Option<&crate::task_execution::blocking_io::ConnectorSourceCloseResult<'_>>,
) -> Result<SplitSourceProfile, SplitAssignmentSchedulerError> {
    use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
    let mut first_error = None;
    let mut snapshot = SplitSourceProfile::default();
    if collect_profile {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            entry.source.profile_snapshot()
        })) {
            Ok(profile) => snapshot = profile,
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
            first_error
                .get_or_insert_with(|| source_close_panic(entry.scan, SourceClosePanic::Close));
            if let Some(retained) = retained {
                retained.record_panic(payload);
            } else {
                drop(payload);
            }
        }
    }
    first_error.map_or(Ok(snapshot), Err)
}

fn add_profile(total: &mut SplitSourceProfile, profile: SplitSourceProfile) {
    total.files_considered = total
        .files_considered
        .saturating_add(profile.files_considered);
    total.files_pruned = total.files_pruned.saturating_add(profile.files_pruned);
    total.files_expanded = total.files_expanded.saturating_add(profile.files_expanded);
    total.splits_emitted = total.splits_emitted.saturating_add(profile.splits_emitted);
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

#[cfg(test)]
mod tests;
