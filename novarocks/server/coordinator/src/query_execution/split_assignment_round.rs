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

//! Split-assignment source preparation and original scheduler.
//!
//! The admitted executor advances the scheduler. Each synchronous Connector call
//! moves one source into supervised blocking-I/O work. TaskUpdate submission,
//! acknowledgement, retry delay, and source custody stay with the scheduler.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use novarocks_connector_api::connector::read_stack::SplitSourceProfile;
use novarocks_connector_types::ConnectorError;
use novarocks_rpc_codec::lifecycle::QueryExecutionId;

use crate::query_execution::artifact::FragmentId;
use crate::query_execution::artifact::{PreparedDistributedQuery, ValidatedFragmentSchedule};
use crate::query_execution::attempt_initialization::{
    DeferredRoundSplitSource, DeferredSourceProgress, ScopeCoverKey, ScopePresence,
};
use crate::query_execution::split_assignment::{
    AssignmentTarget, RoundSplitAssignment, RoundSplitAssignmentStop, RoundSplitEnumeration,
    RoundSplitEnumerationRequest, RoundSplitEnumerationResult, RoundSplitSource, ScanNodeKey,
    SplitAssignmentSchedulerError, SupervisedSplitSource, TaskUpdateTransport,
};
use crate::rpc::data_runtime::CoordinatorDataRuntime;
use crate::runtime_filter::feedback::RuntimeFilterFeedbackState;
use crate::task_execution::blocking_io::{
    ConnectorBlockingIoBacking, ConnectorBlockingIoResponsibility, ConnectorBlockingIoSupervisor,
    ConnectorOperationJob as ConnectorBlockingIoJob, ConnectorSourceCloseResult,
};
use crate::task_execution::error::TaskExecutionError;
#[cfg(test)]
use crate::task_execution::pump_health::PumpCloseUnresolved;
use crate::wake::StatusIntakeWake;
use novarocks_attempt::config::TaskUpdateRetryPolicy;

/// How many splits one task may hold before the scheduler stops pulling for it.
const DEFAULT_MAX_QUEUED_SPLITS_PER_TASK: u64 = 4096;

/// The admitted tasks that will read each connector scan node.
///
/// Derived from the schedule rather than from placed splits: with runtime
/// assignment every instance of a fragment that owns the scan node is a
/// legitimate destination, and deriving from placement would silently exclude
/// an instance that happened to receive nothing at planning time.
pub(crate) fn assignment_targets(
    schedule: &ValidatedFragmentSchedule,
    scan_nodes: &[(FragmentId, i32)],
) -> BTreeMap<ScanNodeKey, Vec<AssignmentTarget>> {
    let placements_by_fragment = schedule.fragment_placements();
    let mut targets: BTreeMap<ScanNodeKey, Vec<AssignmentTarget>> = BTreeMap::new();
    for &(fragment_id, plan_node_id) in scan_nodes {
        let Some(placements) = placements_by_fragment.get(&fragment_id) else {
            continue;
        };
        let entry = targets
            .entry(ScanNodeKey::new(fragment_id, plan_node_id))
            .or_default();
        for placement in placements {
            entry.push(AssignmentTarget {
                worker_index: placement.worker_index,
                task_key: placement.task_key,
            });
        }
    }
    targets
}

/// Immutable, single-scan input for one attempt source-open call.
///
/// It shares only this scan's process-local access entry. The actor keeps the
/// complete prepared artifact and all previously opened sources.
pub(crate) struct RoundSplitSourceRecipe {
    fragment_id: FragmentId,
    plan_node_id: i32,
    /// The connector columns this scan reads, in the order it produces them.
    assignments:
        Vec<novarocks_connector_api::connector::read_stack::runtime::ConnectorReadAssignment>,
    /// Which runtime filter constrains which connector column.
    ///
    /// Held as resolved pairs rather than as named bindings to be matched
    /// against the assignments again: the match was already made where the
    /// names were still meaningful, and repeating it here is a second place
    /// for a rename to go wrong.
    dynamic_filters: Vec<(
        u32,
        novarocks_connector_api::connector::read_stack::ConnectorReadColumnHandle,
    )>,
    constraint: novarocks_connector_api::connector::read_stack::ConnectorReadConstraint,
    enumeration_coverage: bool,
    #[cfg(novarocks_dev_controls)]
    early_close: Option<crate::query_execution::split_assignment::ContentTargetEarlyClose>,
    access: Arc<crate::query_execution::preparation::ConnectorAttemptAccessEntry>,
}

impl RoundSplitSourceRecipe {
    #[cfg(test)]
    pub(crate) fn for_initializer_test(
        fragment_id: FragmentId,
        plan_node_id: i32,
        access: Arc<crate::query_execution::preparation::ConnectorAttemptAccessEntry>,
    ) -> Self {
        Self {
            fragment_id,
            plan_node_id,
            access,
            assignments: Vec::new(),
            dynamic_filters: Vec::new(),
            constraint:
                novarocks_connector_api::connector::read_stack::ConnectorReadConstraint::of_summary(
                    novarocks_connector_types::TupleDomain::all(),
                ),
            enumeration_coverage: false,
            #[cfg(novarocks_dev_controls)]
            early_close: None,
        }
    }

    pub(crate) fn from_artifacts(
        artifacts: &PreparedDistributedQuery,
        fragment_id: FragmentId,
        plan_node_id: i32,
    ) -> Result<Self, String> {
        let scan = artifacts
            .scan_facts(fragment_id, plan_node_id)
            .ok_or_else(|| {
                format!(
                    "connector scan fragment_id={fragment_id} node_id={plan_node_id} is absent from its frozen artifact"
                )
            })?;
        let access = artifacts
            .share_connector_attempt_access(fragment_id, plan_node_id)
            .ok_or_else(|| {
                format!(
                    "connector scan fragment_id={fragment_id} node_id={plan_node_id} has no attempt access"
                )
            })?;
        Ok(Self {
            fragment_id,
            plan_node_id,
            assignments: scan.assignments.clone(),
            dynamic_filters: scan.dynamic_filters.clone(),
            constraint: scan.constraint.clone(),
            enumeration_coverage: false,
            #[cfg(novarocks_dev_controls)]
            early_close: None,
            access,
        })
    }

    pub(crate) fn with_enumeration_coverage(mut self) -> Self {
        self.enumeration_coverage = true;
        self
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn with_content_target_early_close(
        mut self,
        early_close: crate::query_execution::split_assignment::ContentTargetEarlyClose,
    ) -> Self {
        self.early_close = Some(early_close);
        self
    }

    pub(crate) const fn fragment_id(&self) -> FragmentId {
        self.fragment_id
    }

    pub(crate) const fn plan_node_id(&self) -> i32 {
        self.plan_node_id
    }

    pub(crate) fn requires_metadata_split_preparation(&self) -> bool {
        self.access.access().requires_metadata_split_preparation()
    }

    pub(crate) fn planning_pin(
        &self,
    ) -> &novarocks_connector_api::connector::ConnectorControlPlanningPin {
        self.access.planning_pin()
    }

    pub(crate) fn generation(&self) -> &novarocks_connector_types::ConnectorReadBinding {
        self.access.access().frozen().binding()
    }
}

/// One source-open result before the actor attaches attempt-wide feedback.
pub(crate) struct OpenedRoundSplitSource {
    scan: ScanNodeKey,
    source: Option<SupervisedSplitSource>,
    encoder: Option<Arc<dyn novarocks_connector_api::connector::ConnectorReadWireEncoder>>,
    feedback_bindings: Vec<(
        u32,
        novarocks_connector_api::connector::read_stack::ConnectorReadColumnHandle,
    )>,
    backing: Option<ConnectorBlockingIoBacking>,
}

impl OpenedRoundSplitSource {
    pub(crate) fn into_round_source(
        mut self,
        feedback: Arc<crate::runtime_filter::feedback::RuntimeFilterFeedbackState>,
    ) -> RoundSplitSource {
        RoundSplitSource {
            scan: self.scan,
            source: self
                .source
                .take()
                .expect("an opened split source is consumed exactly once"),
            encoder: self
                .encoder
                .take()
                .expect("an opened split source encoder is consumed exactly once"),
            feedback,
            feedback_bindings: std::mem::take(&mut self.feedback_bindings),
            initial_wait_initialized: false,
            initial_wait_deadline: None,
            _backing: self.backing.take(),
        }
    }
}

impl Drop for OpenedRoundSplitSource {
    fn drop(&mut self) {
        // Normal late results are adopted into the original close job. An
        // invalid whole-owner Drop requests stop and retains the same source
        // custody; it never publishes a detached cleanup task.
        drop(self.source.take());
    }
}

/// Open one exact scan source from frozen logical semantics and one attempt's
/// request capability.
///
/// The attempt initializer retains both original async preparation futures.
/// Exact generation, pushed constraint and runtime-filter columns come from
/// this same frozen recipe; only completed facts enter the pure finish move.
impl RoundSplitSourceRecipe {
    pub(crate) fn begin_access(
        &self,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorReadAttemptCapabilitiesFuture,
        ConnectorError,
    > {
        let request = crate::connector::context_for_planning_pin_typed(
            self.access.planning_pin(),
            context.clone(),
        )?;
        Ok(self.access.access().for_attempt(
            novarocks_connector_api::connector::ConnectorAttemptContext::from_admitted_request(
                request,
            ),
            self.access.planning_pin().clone(),
        ))
    }
    pub(crate) fn begin_split_open(
        &self,
        session: &novarocks_connector_api::connector::read_stack::ConnectorSession,
        capabilities: &novarocks_connector_api::connector::ConnectorReadAttemptCapabilities,
        preparation: Option<
            novarocks_connector_api::connector::read_stack::ConnectorReadSplitPreparation,
        >,
        original_owner: &mut Option<
            novarocks_connector_api::connector::ConnectorProcessLocalPayload,
        >,
    ) -> novarocks_connector_api::connector::read_stack::ConnectorSplitOpenFuture {
        let request =
            novarocks_connector_api::connector::read_stack::ConnectorSplitOpenRequest::new(
                session.clone(),
                capabilities.frozen().clone(),
                self.assignments.clone(),
                self.dynamic_filters
                    .iter()
                    .map(|(_, column)| column.clone())
                    .collect(),
                self.constraint.clone(),
            );
        let request = if self.enumeration_coverage {
            request.with_enumeration_coverage()
        } else {
            request
        };
        let request = match preparation {
            Some(preparation) => request.with_source_preparation(preparation),
            None => request,
        };
        capabilities.splits().get_splits(request, original_owner)
    }
    pub(crate) fn finish_open(
        self,
        raw: Box<dyn novarocks_connector_api::connector::read_stack::ConnectorSplitSource>,
        capabilities: novarocks_connector_api::connector::ConnectorReadAttemptCapabilities,
        responsibility: ConnectorBlockingIoResponsibility,
    ) -> OpenedRoundSplitSource {
        let backing = responsibility.retain_backing();
        let source = SupervisedSplitSource::new(raw, self.plan_node_id, responsibility);
        #[cfg(novarocks_dev_controls)]
        let source = source.with_content_target_early_close(self.early_close);
        OpenedRoundSplitSource {
            scan: ScanNodeKey::new(self.fragment_id, self.plan_node_id),
            source: Some(source),
            encoder: Some(capabilities.encoder()),
            feedback_bindings: self.dynamic_filters,
            backing: Some(backing),
        }
    }
}

/// Everything one round needs to start assigning splits, built before the
/// prepared artifacts are consumed by staging.
///
/// It owns open connector split sources and the original accesses of covered
/// scans. The Ready owner borrows close_in if staging or Start fails;
/// dropping the plan is neither cleanup dispatch nor a successful exit proof.
pub(crate) struct RoundSplitAssignmentPlan {
    targets: BTreeMap<ScanNodeKey, Vec<AssignmentTarget>>,
    sources: Vec<RoundSplitSource>,
    retry_policy: TaskUpdateRetryPolicy,
    initial_dynamic_filter_wait_cap: std::time::Duration,
    blocking_io: ConnectorBlockingIoSupervisor,
    receipts: Option<Arc<super::split_assignment::SplitEnumerationReceipts>>,
    deferred: BTreeMap<ScanNodeKey, DeferredSourceSlot>,
}

pub(crate) type DeferredSources = BTreeMap<ScanNodeKey, Box<DeferredRoundSplitSource>>;

struct DeferredSourceSlot {
    source: Box<DeferredRoundSplitSource>,
    feedback: Arc<RuntimeFilterFeedbackState>,
}

/// Sources opened while one round is still being assembled.
///
/// Any later scan or target-validation error drops this owner before a plan
/// exists. Its drop therefore schedules exact close work through protected
/// lifecycle work instead of relying on `Box` destruction to release a
/// Connector's enumeration state.
pub(crate) struct OpenRoundSplitSources {
    sources: Vec<RoundSplitSource>,
    deferred: DeferredSources,
    blocking_io: ConnectorBlockingIoSupervisor,
}

impl OpenRoundSplitSources {
    pub(crate) fn with_capacity(
        capacity: usize,
        blocking_io: ConnectorBlockingIoSupervisor,
    ) -> Self {
        Self {
            sources: Vec::with_capacity(capacity),
            deferred: BTreeMap::new(),
            blocking_io,
        }
    }

    pub(crate) fn push(&mut self, source: RoundSplitSource) {
        self.sources.push(source);
    }

    pub(crate) fn push_deferred(&mut self, source: Box<DeferredRoundSplitSource>) {
        let std::collections::btree_map::Entry::Vacant(slot) = self.deferred.entry(source.scan())
        else {
            panic!("one deferred source per exact scan");
        };
        slot.insert(source);
    }

    pub(crate) fn scans(&self) -> impl Iterator<Item = ScanNodeKey> + '_ {
        self.sources
            .iter()
            .map(|source| source.scan)
            .chain(self.deferred.keys().copied())
    }

    pub(crate) fn scope_covers(&self) -> impl Iterator<Item = &ScopeCoverKey> {
        self.deferred.values().map(|source| source.cover())
    }

    pub(crate) fn take_sources(&mut self) -> (Vec<RoundSplitSource>, DeferredSources) {
        (
            std::mem::take(&mut self.sources),
            std::mem::take(&mut self.deferred),
        )
    }

    pub(crate) fn close_in(&mut self, job: &mut Option<ConnectorBlockingIoJob<()>>) {
        start_source_close_in(
            &self.blocking_io,
            &mut self.sources,
            std::mem::take(&mut self.deferred),
            job,
        );
    }
}

impl Drop for OpenRoundSplitSources {
    fn drop(&mut self) {
        // Only the existing stable close_in scheduler performs source retirement.
        // A dropped invalid owner cannot publish detached cleanup work.
    }
}

struct SourceCloseInput {
    sources: Vec<RoundSplitSource>,
    deferred_retiring: DeferredSources,
}
fn close_source_input(
    input: &mut SourceCloseInput,
    result: &ConnectorSourceCloseResult<'_>,
) -> Option<()> {
    for source in &mut input.sources {
        if let Err(error) = source.source.retire_in(result) {
            result.record_error(error);
        }
    }
    // Source/encoder/feedback backing exits only on the actual worker after
    // every original typed error is already in the same stable primary slot.
    input.sources.clear();
    input.deferred_retiring.clear();
    Some(())
}

fn start_source_close_in(
    blocking_io: &ConnectorBlockingIoSupervisor,
    sources: &mut Vec<RoundSplitSource>,
    deferred_retiring: DeferredSources,
    job: &mut Option<ConnectorBlockingIoJob<()>>,
) {
    assert!(job.is_none(), "source close has one original receipt");
    if sources.is_empty() && deferred_retiring.is_empty() {
        return;
    }
    let pins = sources
        .iter()
        .filter_map(|source| source.source.join_pin())
        .chain(
            deferred_retiring
                .values()
                .filter_map(|source| source.join_pin()),
        )
        .collect();
    let sources = std::mem::take(sources);
    *job = Some(blocking_io.prepare_split_source_close(
        pins,
        SourceCloseInput {
            sources,
            deferred_retiring,
        },
        close_source_input,
    ));
}

impl RoundSplitAssignmentPlan {
    pub(crate) fn has_sources(&self) -> bool {
        !self.sources.is_empty() || !self.deferred.is_empty()
    }

    pub(crate) fn requires_completion(&self) -> bool {
        self.receipts.is_some()
    }

    /// Everything but the delivery transport.
    ///
    /// The admitted executor binds delivery after the task graph is frozen.
    /// Sources open before the attempt seals its credentials, while the task
    /// graph requires the later encoder output.
    pub(crate) fn new(
        targets: BTreeMap<ScanNodeKey, Vec<AssignmentTarget>>,
        sources: Vec<RoundSplitSource>,
        retry_policy: TaskUpdateRetryPolicy,
        initial_dynamic_filter_wait_cap: std::time::Duration,
        blocking_io: ConnectorBlockingIoSupervisor,
    ) -> Self {
        Self {
            targets,
            sources,
            retry_policy,
            initial_dynamic_filter_wait_cap,
            blocking_io,
            receipts: None,
            deferred: BTreeMap::new(),
        }
    }

    pub(crate) fn with_deferred_sources(
        mut self,
        sources: DeferredSources,
        feedback: Arc<RuntimeFilterFeedbackState>,
    ) -> Self {
        self.deferred = sources
            .into_iter()
            .map(|(scan, source)| {
                assert_eq!(scan, source.scan());
                (
                    scan,
                    DeferredSourceSlot {
                        source,
                        feedback: Arc::clone(&feedback),
                    },
                )
            })
            .collect();
        self
    }

    pub(crate) fn with_enumeration_receipts(
        mut self,
        receipts: Option<Arc<super::split_assignment::SplitEnumerationReceipts>>,
    ) -> Self {
        self.receipts = receipts;
        self
    }

    pub(crate) fn close_in(&mut self, job: &mut Option<ConnectorBlockingIoJob<()>>) {
        start_source_close_in(
            &self.blocking_io,
            &mut self.sources,
            std::mem::take(&mut self.deferred)
                .into_iter()
                .map(|(scan, slot)| (scan, slot.source))
                .collect(),
            job,
        );
    }

    /// The scans whose opened source or deferred access this plan owns.
    #[cfg(test)]
    pub(crate) fn scans(&self) -> impl Iterator<Item = ScanNodeKey> + '_ {
        self.sources
            .iter()
            .map(|source| source.scan)
            .chain(self.deferred.keys().copied())
    }
}

impl Drop for RoundSplitAssignmentPlan {
    fn drop(&mut self) {
        // Only the existing stable close_in scheduler performs source retirement.
        // A dropped invalid owner cannot publish detached cleanup work.
    }
}

#[derive(Default)]
struct SplitUnresolved {
    close_joined: bool,
    deferred_open: Option<Arc<DeferredOpenHealth>>,
    connector_close: Option<Arc<ConnectorError>>,
    enumeration: Option<Arc<crate::task_execution::blocking_io::ConnectorBlockingIoError>>,
    close: Option<Arc<crate::task_execution::blocking_io::ConnectorBlockingIoError>>,
}

#[derive(Debug)]
struct DeferredOpenHealth {
    scan: ScanNodeKey,
    health: novarocks_query::api::StatementBackendHealthFailure,
}

impl std::fmt::Display for DeferredOpenHealth {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            fmt,
            "split opening at {}: {}",
            self.scan,
            self.health.detail()
        )
    }
}

impl std::error::Error for DeferredOpenHealth {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.health.cause())
    }
}

struct SplitAssignmentPump {
    assignment: Option<RoundSplitAssignment>,
    deferred: BTreeMap<ScanNodeKey, DeferredSourceSlot>,
    /// Only this scan may run Connector open. It remains installed if exit is unproven.
    deferred_active: Option<ScanNodeKey>,
    deferred_retiring: DeferredSources,
    stop: RoundSplitAssignmentStop,
    data_runtime: CoordinatorDataRuntime,
    wake: Arc<dyn StatusIntakeWake>,
    enumeration: Option<ConnectorBlockingIoJob<EnumerationCallOutcome>>,
    enumeration_result: Option<RoundSplitEnumerationResult>,
    enumeration_in_flight: bool,
    close_job:
        Option<ConnectorBlockingIoJob<Result<SplitSourceProfile, SplitAssignmentSchedulerError>>>,
    closing_reason: Option<SplitAssignmentSchedulerError>,
    source_waker: std::task::Waker,
    timer: Option<std::pin::Pin<Box<tokio::time::Sleep>>>,
    timer_at: Option<Instant>,
    failure: Arc<Mutex<Option<SplitAssignmentSchedulerError>>>,
    outcome: Arc<Mutex<Option<Result<SplitSourceProfile, SplitAssignmentSchedulerError>>>>,
    closing: bool,
    #[cfg(test)]
    cleanup_failure: Arc<Mutex<Option<SplitAssignmentSchedulerError>>>,
    #[cfg(test)]
    cleanup_failure_reported: bool,
    unresolved: Arc<Mutex<SplitUnresolved>>,
    #[cfg(test)]
    unresolved_reported: bool,
}

struct PumpWake(Arc<dyn StatusIntakeWake>);
impl std::task::Wake for PumpWake {
    fn wake(self: Arc<Self>) {
        self.0.wake();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.wake();
    }
}
struct CloseInput {
    assignment: RoundSplitAssignment,
    deferred_retiring: DeferredSources,
    enumeration: Option<RoundSplitEnumerationResult>,
}
fn close_assignment(
    input: &mut CloseInput,
    result: &ConnectorSourceCloseResult<'_>,
) -> Option<Result<SplitSourceProfile, SplitAssignmentSchedulerError>> {
    let unused = input
        .enumeration
        .take()
        .map(|enumeration| input.assignment.adopt_enumeration(enumeration));
    let closed = input.assignment.close_with_profile_in(result);
    input.deferred_retiring.clear();
    drop(unused);
    Some(closed)
}
enum EnumerationCallOutcome {
    Completed(RoundSplitEnumerationResult),
    Unpublished(RoundSplitEnumerationRequest),
}

fn enumerate_input(
    input: &mut Option<RoundSplitEnumerationRequest>,
    result: &ConnectorSourceCloseResult<'_>,
) -> Option<EnumerationCallOutcome> {
    Some(EnumerationCallOutcome::Completed(
        RoundSplitAssignment::enumerate_source_retained(
            input.take().expect("one original enumeration request"),
            result,
        ),
    ))
}

fn return_unpublished_enumeration(
    input: &mut Option<RoundSplitEnumerationRequest>,
) -> Option<EnumerationCallOutcome> {
    input.take().map(EnumerationCallOutcome::Unpublished)
}
impl SplitAssignmentPump {
    const PUMP_NAME: &'static str = "split_assignment";
    fn arm_wake(&mut self, deadline: Instant) {
        use std::{future::Future, task::Context};

        if self.timer_at.is_some_and(|armed| armed <= deadline) {
            return;
        }
        self.timer_at = Some(deadline);
        let deadline = tokio::time::Instant::from_std(deadline);
        let timer = if let Some(timer) = &mut self.timer {
            timer.as_mut().reset(deadline);
            timer
        } else {
            let _entered = self.data_runtime.handle().enter();
            self.timer
                .insert(Box::pin(tokio::time::sleep_until(deadline)))
        };
        // The executor can park as soon as this visit returns. Poll the
        // original timer here so it can wake that executor on its own.
        if timer
            .as_mut()
            .poll(&mut Context::from_waker(&self.source_waker))
            .is_ready()
        {
            self.timer = None;
            self.timer_at = None;
            self.wake.wake();
        }
    }
    fn start_close(&mut self, error: Option<SplitAssignmentSchedulerError>) {
        self.start_close_with_enumeration(error, None);
    }
    fn start_close_with_enumeration(
        &mut self,
        error: Option<SplitAssignmentSchedulerError>,
        enumeration: Option<RoundSplitEnumerationResult>,
    ) {
        self.closing = true;
        if self.closing_reason.is_none() {
            self.closing_reason = error;
        }
        if let Some(error) = &self.closing_reason {
            let mut first = self.failure.lock().unwrap_or_else(|e| e.into_inner());
            if first.is_none() {
                *first = Some(error.clone());
            }
        }
        if let Some(enumeration) = enumeration {
            assert!(
                self.enumeration_result.is_none(),
                "one original late enumeration"
            );
            self.enumeration_result = Some(enumeration);
        }
    }
    fn start_enumeration(
        &mut self,
        request: crate::query_execution::split_assignment::RoundSplitEnumerationRequest,
    ) {
        assert!(
            self.enumeration.is_none(),
            "same source has one in-flight original call"
        );
        let pins = request.join_pin().into_iter().collect();
        self.enumeration = Some(
            self.data_runtime
                .connector_blocking_io()
                .prepare_lent_split_enumeration(
                    pins,
                    Some(request),
                    enumerate_input,
                    return_unpublished_enumeration,
                ),
        );
        self.enumeration_in_flight = true;
    }
    fn retire_deferred(&mut self, scan: ScanNodeKey) {
        let slot = self
            .deferred
            .remove(&scan)
            .expect("one original deferred scan");
        assert!(self.deferred_retiring.insert(scan, slot.source).is_none());
    }

    fn retire_inactive_deferred(&mut self) -> usize {
        let unresolved = self.has_unresolved_deferred_open();
        let started = self
            .deferred_active
            .filter(|scan| unresolved || self.deferred[scan].source.has_begun_connector_open());
        self.deferred_active = started;
        if self.deferred.len() <= usize::from(started.is_some()) {
            return 0;
        }
        let active = started.and_then(|scan| self.deferred.remove_entry(&scan));
        let retired = self.deferred.len();
        self.deferred_retiring.extend(
            std::mem::take(&mut self.deferred)
                .into_iter()
                .map(|(scan, slot)| (scan, slot.source)),
        );
        self.deferred.extend(active);
        retired
    }

    fn has_unresolved_deferred_open(&self) -> bool {
        self.unresolved
            .lock()
            .unwrap_or_else(|lock| lock.into_inner())
            .deferred_open
            .is_some()
    }

    fn poll_deferred(&mut self) -> usize {
        use std::task::{Context, Poll};

        if self.deferred.is_empty() {
            return 0;
        }
        let mut moved = 0;
        if self.closing {
            // No gate is polled once stop wins. Unopened access still retires
            // through protected close, including after another scan's unknown exit.
            moved += self.retire_inactive_deferred();
            if self.has_unresolved_deferred_open() {
                return moved;
            }
        } else if self.enumeration_in_flight || self.enumeration_result.is_some() {
            // Do not open a source concurrently with connector enumeration.
            return 0;
        }
        let wake = self.source_waker.clone();
        let mut cx = Context::from_waker(&wake);
        if !self.closing && self.deferred_active.is_none() {
            // A pending lower-key gate cannot block another ready scan. Only
            // the first ready gate claims the lane, so two openings never overlap.
            let ready = self.deferred.iter_mut().find_map(|(&scan, slot)| {
                match slot.source.poll_gate(&mut cx) {
                    Poll::Pending => None,
                    Poll::Ready(outcome) => Some((scan, outcome)),
                }
            });
            match ready {
                None => return 0,
                Some((scan, Ok(ScopePresence::Present))) => {
                    self.deferred_active = Some(scan);
                    moved += 1;
                }
                Some((scan, Ok(ScopePresence::Empty(proof)))) => {
                    self.retire_deferred(scan);
                    if let Err(error) = self
                        .assignment
                        .as_mut()
                        .unwrap()
                        .deliver_proven_empty_scope(proof)
                    {
                        self.start_close(Some(error));
                    }
                    return 1;
                }
                Some((scan, Err(cause))) => {
                    self.retire_deferred(scan);
                    self.start_close(Some(SplitAssignmentSchedulerError::DeferredOpen {
                        scan,
                        cause,
                    }));
                    return 1;
                }
            }
        }
        let Some(scan) = self.deferred_active else {
            return moved;
        };
        let slot = self
            .deferred
            .get_mut(&scan)
            .expect("active deferred scan owns the lane");
        let progress = if self.closing {
            slot.source.poll_started_close(&mut cx, &slot.feedback)
        } else {
            slot.source.poll_live_open(&mut cx, &slot.feedback)
        };
        let Poll::Ready(progress) = progress else {
            return moved;
        };
        match progress {
            DeferredSourceProgress::Opened(source) => {
                assert_eq!(source.scan, scan);
                self.assignment
                    .as_mut()
                    .unwrap()
                    .adopt_deferred_source(source);
                self.deferred.remove(&scan);
                self.deferred_active = None;
            }
            DeferredSourceProgress::Failed(cause) => {
                self.retire_deferred(scan);
                self.deferred_active = None;
                self.start_close(Some(SplitAssignmentSchedulerError::DeferredOpen {
                    scan,
                    cause,
                }));
            }
            DeferredSourceProgress::ExitUnproven(health) => {
                self.unresolved
                    .lock()
                    .unwrap_or_else(|lock| lock.into_inner())
                    .deferred_open = Some(Arc::new(DeferredOpenHealth { scan, health }));
                self.start_close(None);
            }
        }
        moved + 1
    }

    fn poll_calls(&mut self) -> usize {
        use std::future::Future;
        use std::task::{Context, Poll};
        let waker = self.source_waker.clone();
        let mut cx = Context::from_waker(&waker);
        let mut changed = 0;
        if let Some(timer) = &mut self.timer
            && timer.as_mut().poll(&mut cx).is_ready()
        {
            self.timer = None;
            self.timer_at = None;
        }
        if self.enumeration_in_flight {
            let job = self
                .enumeration
                .as_mut()
                .expect("original enumeration job retained");
            match job.poll_progress(&mut cx) {
                Poll::Pending => {}
                Poll::Ready(Ok(())) => {
                    let result = job
                        .try_take()
                        .expect("original enumeration result")
                        .expect("successful worker result");
                    let EnumerationCallOutcome::Completed(result) = result else {
                        unreachable!("a worker cannot return an unpublished source");
                    };
                    self.enumeration_result = Some(result);
                    self.enumeration_in_flight = false;
                    // Actual result is already stable before the original receipt Drop.
                    drop(self.enumeration.take());
                    changed += 1;
                }
                Poll::Ready(Err(error)) => {
                    let mut outcome = None;
                    job.take_completed_value_in(&mut outcome);
                    let withdrawn = job.withdraw_unpublished_in(&mut outcome);
                    match outcome {
                        Some(EnumerationCallOutcome::Completed(result)) => {
                            self.enumeration_result = Some(result);
                        }
                        Some(EnumerationCallOutcome::Unpublished(request)) => {
                            self.assignment
                                .as_mut()
                                .expect("the original split assignment")
                                .restore_unpublished_enumeration(request);
                        }
                        None => {}
                    }
                    if !withdrawn {
                        self.unresolved
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .enumeration = Some(Arc::new(error.clone()));
                    }
                    self.enumeration_in_flight = false;
                    let cause = novarocks_failure_types::SharedFailureCause::new(error);
                    self.start_close(Some(SplitAssignmentSchedulerError::Executor(cause)));
                    if withdrawn {
                        drop(self.enumeration.take());
                    }
                    // Published failures retain their original job and input.
                    changed += 1;
                }
            }
        }
        if self.closing
            && (self.deferred.is_empty()
                || (self.deferred.len() == 1 && self.has_unresolved_deferred_open()))
            && !self.enumeration_in_flight
            && self.close_job.is_none()
            && let Some(assignment) = self.assignment.take()
        {
            let mut pins = assignment.join_pins();
            if let Some(pin) = self
                .enumeration_result
                .as_ref()
                .and_then(|e| e.source.source.join_pin())
            {
                pins.push(pin);
            }
            let deferred_retiring = std::mem::take(&mut self.deferred_retiring);
            pins.extend(
                deferred_retiring
                    .values()
                    .filter_map(|source| source.join_pin()),
            );
            let input = CloseInput {
                assignment,
                deferred_retiring,
                enumeration: self.enumeration_result.take(),
            };
            self.close_job = Some(
                self.data_runtime
                    .connector_blocking_io()
                    .prepare_split_assignment_close(pins, input, close_assignment),
            );
            changed += 1;
        }
        if let Some(job) = self.close_job.as_mut() {
            match job.poll_progress(&mut cx) {
                Poll::Pending => {}
                Poll::Ready(Ok(())) => {
                    let closed = job
                        .try_take()
                        .expect("original close output")
                        .expect("successful close worker");
                    let primary = job.source_close_failure();
                    {
                        let mut observation =
                            self.unresolved.lock().unwrap_or_else(|e| e.into_inner());
                        observation.close_joined = true;
                        if let Some(primary) = primary {
                            observation.connector_close = Some(primary);
                        }
                    }
                    let result = self.closing_reason.clone().map_or(closed, Err);
                    #[cfg(test)]
                    if let Err(error) = &result {
                        *self
                            .cleanup_failure
                            .lock()
                            .unwrap_or_else(|e| e.into_inner()) = Some(error.clone());
                    }
                    // Closing the independent peers cannot publish a successful
                    // full round profile while the original opening is still unresolved.
                    if self.deferred.is_empty() || result.is_err() {
                        let old = self
                            .outcome
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .replace(result);
                        drop(old);
                    }
                    // Original close failure is business/diagnostic data, not fake exit.
                    drop(self.close_job.take());
                    changed += 1;
                    self.wake.wake();
                }
                Poll::Ready(Err(error)) => {
                    let mut completed = None;
                    job.take_completed_value_in(&mut completed);
                    let primary = job.source_close_failure();
                    let joined = job.actual_exit_observed()
                        && !job.source_drop_unproven()
                        && !job.input_or_value_retained();
                    let mut unresolved = self.unresolved.lock().unwrap_or_else(|e| e.into_inner());
                    let first = unresolved.close.is_none();
                    if first {
                        unresolved.close = Some(Arc::new(error.clone()));
                        unresolved.close_joined = joined;
                        unresolved.connector_close = primary;
                    }
                    drop(unresolved);
                    if first {
                        let executor_failure = || {
                            self.closing_reason.clone().unwrap_or_else(|| {
                                SplitAssignmentSchedulerError::Executor(
                                    novarocks_failure_types::SharedFailureCause::new(error),
                                )
                            })
                        };
                        let result = match completed {
                            Some(Ok(_)) if job.source_drop_unproven() => Err(executor_failure()),
                            Some(closed) => self.closing_reason.clone().map_or(closed, Err),
                            None => Err(executor_failure()),
                        };
                        #[cfg(test)]
                        if let Err(error) = &result {
                            *self
                                .cleanup_failure
                                .lock()
                                .unwrap_or_else(|e| e.into_inner()) = Some(error.clone());
                        }
                        let old = self
                            .outcome
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .replace(result);
                        drop(old);
                        self.wake.wake();
                        changed += 1;
                    }
                }
            }
        }
        changed
    }
}

impl SplitAssignmentPump {
    fn actual_close_complete(&self) -> bool {
        let close_joined = self
            .unresolved
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .close_joined;
        close_joined
            && self.deferred.is_empty()
            && self
                .outcome
                .lock()
                .unwrap_or_else(|lock| lock.into_inner())
                .is_some()
            && self
                .enumeration
                .as_ref()
                .is_none_or(|job| !job.input_or_value_retained())
    }

    fn advance(&mut self) -> Result<usize, TaskExecutionError> {
        if self.stop.is_stopped() && !self.closing {
            self.start_close(None);
        }
        let changed = self.poll_deferred() + self.poll_calls();
        if self.closing {
            return Ok(changed);
        }
        if self
            .timer_at
            .is_some_and(|deadline| deadline <= Instant::now())
        {
            self.timer_at = None;
        }
        // An outstanding Connector call does not own the delivery lane.
        // A notification may release a different source's parked suffix.
        let assignment = self.assignment.as_mut().expect("live assignment");
        if assignment.delivery_in_progress() {
            match assignment.drive_delivery() {
                Ok(true) => return Ok(1),
                Ok(false) => {
                    if let Some(deadline) = assignment.next_delivery_wake_at() {
                        self.arm_wake(deadline);
                    }
                }
                Err(error) => {
                    self.start_close(Some(error));
                    return Ok(1);
                }
            }
        }
        if self.enumeration_in_flight {
            return Ok(changed);
        }
        if let Some(result) = self.enumeration_result.take() {
            if self.stop.is_stopped() {
                self.start_close_with_enumeration(None, Some(result));
                return Ok(1);
            }
            let assignment = self
                .assignment
                .as_mut()
                .expect("an enumeration result retains its assignment owner");
            let enumerated = assignment.adopt_enumeration(result);
            let enumerated = match enumerated {
                Ok(batch) => batch,
                Err(error) => {
                    self.start_close(Some(error));
                    return Ok(1);
                }
            };
            let Some((scan, batch)) = enumerated else {
                return Ok(1);
            };
            if let Err(error) = assignment.deliver(scan, batch) {
                self.start_close(Some(error));
                return Ok(1);
            }
            return Ok(1);
        }

        if self.stop.is_stopped() {
            self.start_close(None);
            return Ok(1 + self.poll_calls());
        }

        let assignment = self
            .assignment
            .as_mut()
            .expect("a live split pump owns its assignment");
        match assignment.enumerate_with_wake(Some(&self.source_waker)) {
            Ok(RoundSplitEnumeration::Ready(request)) => {
                self.start_enumeration(*request);
                Ok(1 + self.poll_calls())
            }
            Ok(RoundSplitEnumeration::Idle(wait)) => {
                let retry_at = Instant::now() + wait;
                self.arm_wake(retry_at);
                Ok(0)
            }
            Ok(RoundSplitEnumeration::WaitingForSource) => Ok(changed),
            Ok(RoundSplitEnumeration::Finished)
                if assignment.delivery_in_progress() || !self.deferred.is_empty() =>
            {
                Ok(changed)
            }
            Ok(RoundSplitEnumeration::Finished) => {
                self.start_close(None);
                Ok(1 + self.poll_calls())
            }
            Err(error) => {
                self.start_close(Some(error));
                Ok(1)
            }
        }
    }
}

#[cfg(test)]
impl SplitAssignmentPump {
    fn begin_close(&mut self) {
        self.stop.stop();
        self.wake.wake();
    }
    fn close_turn(&mut self) -> Result<usize, TaskExecutionError> {
        self.stop.stop();
        let moved = self.advance()?;
        if !self.cleanup_failure_reported {
            let failure = self
                .cleanup_failure
                .lock()
                .unwrap_or_else(|lock| lock.into_inner())
                .clone();
            if let Some(original) = failure.filter(|error| error.execution_failure().is_some()) {
                self.cleanup_failure_reported = true;
                return Err(TaskExecutionError::SplitAssignment(original));
            }
        }
        Ok(moved)
    }
    fn is_closed(&self) -> bool {
        self.actual_close_complete()
    }
    fn take_close_unresolved(&mut self) -> Option<PumpCloseUnresolved> {
        if self.unresolved_reported {
            return None;
        }
        let cause: Arc<dyn std::error::Error + Send + Sync> = {
            let fault = self
                .unresolved
                .lock()
                .unwrap_or_else(|lock| lock.into_inner());
            if let Some(cause) = &fault.deferred_open {
                cause.clone()
            } else if let Some(cause) = fault.enumeration.as_ref().or(fault.close.as_ref()) {
                cause.clone()
            } else if !fault.close_joined {
                fault.connector_close.as_ref()?.clone()
            } else {
                // A typed Connector close error with a genuinely joined job
                // remains cleanup data. It is not missing actual-exit proof.
                return None;
            }
        };
        self.unresolved_reported = true;
        Some(PumpCloseUnresolved {
            owner: Self::PUMP_NAME,
            cause,
        })
    }
}

impl Drop for SplitAssignmentPump {
    fn drop(&mut self) {
        // The original split executor retains this owner until real close.
        // Whole-owner destruction is never a detached publisher or exit proof.
        self.stop.stop();
    }
}

/// A nonblocking observation handle for the round-owned split pump.
#[cfg(test)]
struct SplitAssignmentSourceGuard {
    stop: RoundSplitAssignmentStop,
    failure: Arc<Mutex<Option<SplitAssignmentSchedulerError>>>,
    outcome: Arc<Mutex<Option<Result<SplitSourceProfile, SplitAssignmentSchedulerError>>>>,
    wake: Arc<dyn StatusIntakeWake>,
}

/// Read-only observation of the original close result. A weak view cannot
/// keep a source alive or manufacture its actual-exit proof.
#[cfg(test)]
#[derive(Clone)]
pub(crate) struct SplitAssignmentProfileSource {
    outcome:
        std::sync::Weak<Mutex<Option<Result<SplitSourceProfile, SplitAssignmentSchedulerError>>>>,
}

#[cfg(test)]
impl SplitAssignmentProfileSource {
    pub(crate) fn current(&self) -> SplitAssignmentProfileRead {
        let Some(outcome) = self.outcome.upgrade() else {
            return SplitAssignmentProfileRead::SourceGone;
        };
        match outcome.lock().unwrap_or_else(|p| p.into_inner()).as_ref() {
            None => SplitAssignmentProfileRead::Pending,
            Some(Ok(profile)) => SplitAssignmentProfileRead::Available(*profile),
            Some(Err(_)) => SplitAssignmentProfileRead::Failed,
        }
    }
}

/// Read-only projection of the original pump's selected failure. This grants
/// no source, close, retry, or actual-exit authority.
#[cfg(test)]
#[derive(Clone)]
pub(crate) struct SplitAssignmentFailureSource {
    failure: Arc<Mutex<Option<SplitAssignmentSchedulerError>>>,
}

#[cfg(test)]
impl SplitAssignmentFailureSource {
    pub(crate) fn failure(&self) -> Option<SplitAssignmentSchedulerError> {
        self.failure
            .lock()
            .unwrap_or_else(|lock| lock.into_inner())
            .clone()
    }
}

#[cfg(test)]
impl SplitAssignmentSourceGuard {
    pub(crate) fn profile_source(&self) -> SplitAssignmentProfileSource {
        SplitAssignmentProfileSource {
            outcome: Arc::downgrade(&self.outcome),
        }
    }
    pub(crate) fn failure_source(&self) -> SplitAssignmentFailureSource {
        SplitAssignmentFailureSource {
            failure: Arc::clone(&self.failure),
        }
    }
    /// Takes the same opened sources into this one pump component. No Task
    /// protocol owner, Scope, Core or completion fact is constructed.
    fn install(
        destination: &mut Option<SplitAssignmentPump>,
        execution_id: QueryExecutionId,
        mut plan: RoundSplitAssignmentPlan,
        transport: Arc<dyn TaskUpdateTransport>,
        data_runtime: CoordinatorDataRuntime,
        wake: Arc<dyn StatusIntakeWake>,
    ) -> Option<Self> {
        assert!(destination.is_none(), "one original split component");
        // Taken, not borrowed: the same source allocations move into this
        // component, so the plan Drop cannot close transferred originals.
        let sources = std::mem::take(&mut plan.sources);
        let deferred = std::mem::take(&mut plan.deferred);
        let tasks = std::mem::take(&mut plan.targets);
        if sources.is_empty() && deferred.is_empty() {
            return None;
        }
        let mut assignment = RoundSplitAssignment::new(
            execution_id,
            transport,
            tasks,
            DEFAULT_MAX_QUEUED_SPLITS_PER_TASK,
            sources,
            plan.retry_policy,
            plan.initial_dynamic_filter_wait_cap,
        );
        for deferred in deferred.values() {
            assignment.install_deferred_encoder(
                deferred.source.cover().clone(),
                deferred.source.encoder(),
            );
        }
        let stop = assignment.stop_handle();
        let failure = Arc::new(Mutex::new(None));
        let outcome = Arc::new(Mutex::new(None));
        *destination = Some(SplitAssignmentPump {
            assignment: Some(assignment),
            deferred,
            deferred_active: None,
            deferred_retiring: BTreeMap::new(),
            stop: stop.clone(),
            data_runtime,
            wake: Arc::clone(&wake),
            enumeration: None,
            enumeration_result: None,
            enumeration_in_flight: false,
            close_job: None,
            closing_reason: None,
            source_waker: std::task::Waker::from(Arc::new(PumpWake(Arc::clone(&wake)))),
            timer: None,
            timer_at: None,
            failure: Arc::clone(&failure),
            outcome: Arc::clone(&outcome),
            closing: false,
            cleanup_failure: Arc::new(Mutex::new(None)),
            cleanup_failure_reported: false,
            unresolved: Arc::new(Mutex::new(SplitUnresolved::default())),
            unresolved_reported: false,
        });
        Some(Self {
            stop,
            failure,
            outcome,
            wake,
        })
    }

    /// Request the original source-owned close; never run connector code here.
    pub(crate) fn request_stop(&self) {
        self.stop.stop();
        self.wake.wake();
    }

    /// Whether the pump has published its final source profile or failure.
    /// This is a business result, not the round's independent local exit proof.
    #[cfg(test)]
    pub(crate) fn is_finished(&self) -> bool {
        self.outcome
            .lock()
            .unwrap_or_else(|lock| lock.into_inner())
            .is_some()
    }

    /// Why delivery stopped, if it stopped by failing.
    ///
    /// A caller may ask on every turn. A pump that finished normally answers
    /// `None`: a round
    /// whose sources are all terminal legitimately stops delivering long
    /// before its scans finish, and that is not a failure.
    ///
    /// This exists because a failed deliverer is otherwise silent. Every
    /// remaining scan then waits for splits nobody will send, the round keeps
    /// turning with nothing to fold, and the query dies on the statement
    /// deadline reporting the wait instead of the cause -- including the case
    /// ADR-0123 froze a bounded budget for, whose exhaustion is longer than a
    /// typical statement timeout and so could never be seen.
    #[cfg(test)]
    pub(crate) fn failure(&self) -> Option<SplitAssignmentSchedulerError> {
        self.failure
            .lock()
            .unwrap_or_else(|lock| lock.into_inner())
            .clone()
    }

    /// Read only an error from the original pump's published outcome.
    /// This does not prove actual exit.
    #[cfg(test)]
    pub(crate) fn published_close_failure_for_test(&self) -> Option<SplitAssignmentSchedulerError> {
        self.outcome
            .lock()
            .unwrap_or_else(|lock| lock.into_inner())
            .as_ref()
            .and_then(|result| result.as_ref().err())
            .cloned()
    }
}

#[cfg(test)]
impl Drop for SplitAssignmentSourceGuard {
    fn drop(&mut self) {
        self.request_stop();
    }
}

#[cfg(test)]
pub(crate) use tests::{failure_observation_plan, failure_observation_plan_with_close};

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;
    use std::sync::mpsc;
    use std::time::Duration;

    use novarocks_connector_api::connector::read_stack::{
        ConnectorReadDynamicFilterSnapshot, ConnectorReadSplit, ConnectorSplitBatch,
        ConnectorSplitSource,
    };
    use novarocks_connector_types::ConnectorError;
    use novarocks_execution_types::{AttemptId, QueryId};

    use super::*;

    use crate::query_execution::connector_domain::TaskSplitAssignments;
    use crate::query_execution::split_assignment::{
        AcceptedPlanNode, TaskUpdateOutcome, TaskUpdateTicket, TaskUpdateTransportError,
    };

    type CapturedSplitUpdateRequest = (usize, usize, bool, u64, i32);

    #[derive(Default)]
    struct AcknowledgedSplitUpdates {
        requests: Mutex<Vec<CapturedSplitUpdateRequest>>,
        already_finished_backend: Option<usize>,
    }
    impl TaskUpdateTransport for AcknowledgedSplitUpdates {
        fn progress(
            &self,
            _: &crate::query_execution::split_assignment::AssignmentTarget,
            node: i32,
        ) -> Option<crate::query_execution::split_assignment::TargetProgress> {
            crate::query_execution::split_assignment::installed_test_progress(node)
        }
        fn begin(
            &self,
            _: QueryExecutionId,
            target: &AssignmentTarget,
            request: &TaskSplitAssignments,
        ) -> Result<TaskUpdateTicket, TaskUpdateTransportError> {
            assert_eq!(request.assignments().len(), 1);
            let a = &request.assignments()[0];
            let mut requests = self.requests.lock().unwrap();
            requests.push((
                target.worker_index,
                a.splits().len(),
                a.no_more_splits(),
                a.splits().last().map_or(0, |split| split.sequence_id),
                a.plan_node_id(),
            ));
            Ok(TaskUpdateTicket((requests.len() - 1) as u64))
        }
        fn poll(
            &self,
            ticket: TaskUpdateTicket,
            _: &RoundSplitAssignmentStop,
        ) -> Option<Result<TaskUpdateOutcome, TaskUpdateTransportError>> {
            let (backend, _, eos, sequence, node) =
                self.requests.lock().unwrap()[ticket.0 as usize];
            if self.already_finished_backend == Some(backend) {
                return Some(Ok(TaskUpdateOutcome::DestinationFinished {
                    detail: "destination closed before accepting EOS".into(),
                }));
            }
            Some(Ok(TaskUpdateOutcome::Accepted(vec![AcceptedPlanNode {
                plan_node_id: node,
                accepted_through_sequence: sequence,
                no_more_splits: eos,
                queued_splits: 0,
            }])))
        }
    }

    struct CloseSignalSource {
        closed: Option<mpsc::Sender<()>>,
    }

    impl ConnectorSplitSource for CloseSignalSource {
        fn next_batch(
            &mut self,
            _max_size: usize,
            _dynamic_filter: &ConnectorReadDynamicFilterSnapshot,
        ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
            panic!("source-owner cleanup test must not enumerate")
        }

        fn is_finished(&self) -> bool {
            false
        }

        fn close(&mut self) -> Result<(), ConnectorError> {
            if let Some(closed) = self.closed.take() {
                closed.send(()).expect("publish source close");
            }
            Ok(())
        }
    }

    struct CleanupTestEncoder;

    impl novarocks_connector_api::connector::ConnectorReadWireEncoder for CleanupTestEncoder {
        fn owner(&self) -> &str {
            "split-cleanup-test"
        }

        fn encode_relation_payload(
            &self,
            _relation: &novarocks_connector_api::connector::read_stack::ConnectorReadRelation,
        ) -> Result<
            novarocks_connector_types::ConnectorReadRelationPayload,
            novarocks_connector_types::ConnectorCodecError,
        > {
            unreachable!("cleanup test must not encode a relation")
        }

        fn encode_column_payload(
            &self,
            _column: &novarocks_connector_api::connector::read_stack::ConnectorReadColumnHandle,
        ) -> Result<
            novarocks_connector_types::ConnectorEncodedPayload,
            novarocks_connector_types::ConnectorCodecError,
        > {
            unreachable!("cleanup test must not encode a column")
        }

        fn encode_transaction_payload(
            &self,
            _transaction: &novarocks_connector_api::connector::read_stack::ConnectorReadTransactionHandle,
        ) -> Result<
            novarocks_connector_types::ConnectorEncodedPayload,
            novarocks_connector_types::ConnectorCodecError,
        > {
            unreachable!("cleanup test must not encode a transaction")
        }

        fn encode_split_payload(
            &self,
            _split: &ConnectorReadSplit,
        ) -> Result<
            novarocks_connector_types::ConnectorReadSplitPayload,
            novarocks_connector_types::ConnectorCodecError,
        > {
            unreachable!("cleanup test must not encode a split")
        }
    }

    struct FailureObservationSource {
        release_close: Option<mpsc::Receiver<()>>,
        fail_close: bool,
        enumerations: Arc<std::sync::atomic::AtomicUsize>,
        closes: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl ConnectorSplitSource for FailureObservationSource {
        fn next_batch(
            &mut self,
            _: usize,
            _: &ConnectorReadDynamicFilterSnapshot,
        ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
            self.enumerations.fetch_add(1, Ordering::SeqCst);
            Err(ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::ResourceExhausted,
                "BackendLost is only opaque connector text, not process evidence",
            ))
        }

        fn is_finished(&self) -> bool {
            false
        }

        fn close(&mut self) -> Result<(), ConnectorError> {
            self.closes.fetch_add(1, Ordering::SeqCst);
            if let Some(released) = self.release_close.take() {
                released.recv().expect("release the original source close");
            }
            if self.fail_close {
                return Err(ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::ResourceExhausted,
                    "original connector close diagnostics must remain private",
                ));
            }
            Ok(())
        }
    }

    /// Installs a real source in the normal split-pump owner. With a close
    /// gate the test stops inputs before enumeration; without one the original
    /// enumeration fails and the original close still runs successfully.
    pub(crate) fn failure_observation_plan(
        execution: QueryExecutionId,
        supervisor: ConnectorBlockingIoSupervisor,
        release_close: Option<mpsc::Receiver<()>>,
    ) -> (
        RoundSplitAssignmentPlan,
        Arc<std::sync::atomic::AtomicUsize>,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let fail_close = release_close.is_some();
        failure_observation_plan_with_close(execution, supervisor, release_close, fail_close)
    }

    pub(crate) fn failure_observation_plan_with_close(
        execution: QueryExecutionId,
        supervisor: ConnectorBlockingIoSupervisor,
        release_close: Option<mpsc::Receiver<()>>,
        fail_close: bool,
    ) -> (
        RoundSplitAssignmentPlan,
        Arc<std::sync::atomic::AtomicUsize>,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let enumerations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let closes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let source = RoundSplitSource {
            scan: ScanNodeKey::new(FragmentId::from(1u32), 7),
            source: SupervisedSplitSource::fixture(Box::new(FailureObservationSource {
                release_close,
                fail_close,
                enumerations: Arc::clone(&enumerations),
                closes: Arc::clone(&closes),
            })),
            encoder: Arc::new(CleanupTestEncoder),
            feedback: Arc::new(
                crate::runtime_filter::feedback::RuntimeFilterFeedbackState::new(
                    execution,
                    Default::default(),
                )
                .unwrap(),
            ),
            feedback_bindings: Vec::new(),
            initial_wait_initialized: false,
            initial_wait_deadline: None,
            _backing: None,
        };
        (
            RoundSplitAssignmentPlan::new(
                BTreeMap::new(),
                vec![source],
                TaskUpdateRetryPolicy::default(),
                Duration::ZERO,
                supervisor,
            ),
            enumerations,
            closes,
        )
    }

    fn cleanup_test_source(closed: mpsc::Sender<()>) -> RoundSplitSource {
        let execution_id = QueryExecutionId::new(
            QueryId::new(17, 19),
            AttemptId::new(1).expect("nonzero attempt"),
        )
        .expect("valid execution id");
        RoundSplitSource {
            scan: ScanNodeKey::new(FragmentId::from(1u32), 7),
            source: SupervisedSplitSource::fixture(Box::new(CloseSignalSource {
                closed: Some(closed),
            })),
            encoder: Arc::new(CleanupTestEncoder),
            feedback: Arc::new(
                crate::runtime_filter::feedback::RuntimeFilterFeedbackState::new(
                    execution_id,
                    Default::default(),
                )
                .expect("empty feedback declaration"),
            ),
            feedback_bindings: Vec::new(),
            initial_wait_initialized: false,
            initial_wait_deadline: None,
            _backing: None,
        }
    }

    #[test]
    fn proven_empty_scope_completes_coverage_only_after_all_task_eofs() {
        use crate::query_execution::attempt_initialization::{
            AttemptScopePresence, AuthorizedEmptyScope, DeferredScopeBinding, ScopePresence,
        };
        use crate::query_execution::contract::DistributedQueryError;
        struct NoPoll;
        impl AttemptScopePresence for NoPoll {
            fn poll_presence(
                &self,
                _: &mut std::task::Context<'_>,
            ) -> std::task::Poll<Result<ScopePresence, DistributedQueryError>> {
                panic!("delivery fixture does not poll the independently proven gate")
            }
        }
        fn cover(
            execution: QueryExecutionId,
            scan: ScanNodeKey,
        ) -> (ScopeCoverKey, AuthorizedEmptyScope) {
            let mut proof = None;
            let binding = DeferredScopeBinding::new(execution, scan, |issuer| {
                proof = Some(issuer.authorize_empty());
                Arc::new(NoPoll)
            });
            (binding.cover().clone(), proof.unwrap())
        }
        let execution =
            QueryExecutionId::new(QueryId::new(17, 19), AttemptId::new(1).unwrap()).unwrap();
        let scan = ScanNodeKey::new(FragmentId::from(1u32), 7);
        for finished in [None, Some(1)] {
            let (required, proof) = cover(execution, scan);
            let receipts = Arc::new(
                crate::query_execution::split_assignment::SplitEnumerationReceipts::new(
                    execution,
                    std::iter::once(scan),
                )
                .with_required_scopes([required.clone()])
                .unwrap(),
            );
            let targets = (0..3)
                .map(|worker_index| AssignmentTarget {
                    worker_index,
                    task_key: novarocks_cluster_types::UniqueId::new(17, 20 + worker_index as i64),
                })
                .collect();
            let transport = Arc::new(AcknowledgedSplitUpdates {
                already_finished_backend: finished,
                ..Default::default()
            });
            let mut round = RoundSplitAssignment::new(
                execution,
                transport.clone(),
                BTreeMap::from([(scan, targets)]),
                4,
                Vec::new(),
                TaskUpdateRetryPolicy::default(),
                Duration::ZERO,
            )
            .with_enumeration_receipts(receipts.clone());
            round.install_deferred_encoder(required.clone(), Arc::new(CleanupTestEncoder));
            let (_, foreign) = cover(execution, scan);
            assert_eq!(
                round.deliver_proven_empty_scope(foreign),
                Err(SplitAssignmentSchedulerError::ScopeCoverageMismatch { scan })
            );
            let newer =
                QueryExecutionId::new(QueryId::new(17, 19), AttemptId::new(2).unwrap()).unwrap();
            let (_, stale) = cover(newer, scan);
            assert_eq!(
                round.deliver_proven_empty_scope(stale),
                Err(SplitAssignmentSchedulerError::ScopeCoverageMismatch { scan }),
            );
            assert!(transport.requests.lock().unwrap().is_empty());
            round.deliver_proven_empty_scope(proof.clone()).unwrap();
            assert!(receipts.complete(execution).is_none());
            for _ in 0..24 {
                if !round.delivery_in_progress() {
                    break;
                }
                assert!(round.drive_delivery().unwrap());
            }
            assert!(!round.delivery_in_progress());
            assert_eq!(
                *transport.requests.lock().unwrap(),
                vec![(0, 0, true, 0, 7), (1, 0, true, 0, 7), (2, 0, true, 0, 7),]
            );
            let completed = receipts.complete(execution);
            if finished.is_none() {
                let completed = completed.unwrap();
                assert_eq!(completed.len(), 1);
                assert_eq!(completed[0].authorized_empty_scope(), Some(&proof));
            } else {
                assert!(completed.is_none());
            }
        }

        let second = ScanNodeKey::new(FragmentId::from(1u32), 8);
        let (first_cover, first_proof) = cover(execution, scan);
        let (second_cover, second_proof) = cover(execution, second);
        assert!(
            crate::query_execution::split_assignment::SplitEnumerationReceipts::new(
                execution,
                [scan, second].into_iter(),
            )
            .with_required_scopes([first_cover.clone(), first_cover.clone()])
            .is_err()
        );
        let receipts = Arc::new(
            crate::query_execution::split_assignment::SplitEnumerationReceipts::new(
                execution,
                [scan, second].into_iter(),
            )
            .with_required_scopes([first_cover.clone(), second_cover.clone()])
            .unwrap(),
        );
        // Both physical scans belong to the same destination Task. Their
        // terminal assignment and exact cover still have separate node keys.
        let target = AssignmentTarget {
            worker_index: 0,
            task_key: novarocks_cluster_types::UniqueId::new(17, 20),
        };
        let transport = Arc::new(AcknowledgedSplitUpdates::default());
        let mut round = RoundSplitAssignment::new(
            execution,
            transport.clone(),
            BTreeMap::from([(scan, vec![target.clone()]), (second, vec![target])]),
            4,
            Vec::new(),
            TaskUpdateRetryPolicy::default(),
            Duration::ZERO,
        )
        .with_enumeration_receipts(receipts.clone());
        round.install_deferred_encoder(first_cover, Arc::new(CleanupTestEncoder));
        round.install_deferred_encoder(second_cover, Arc::new(CleanupTestEncoder));
        let (_, second_foreign) = cover(execution, second);
        assert_eq!(
            round.deliver_proven_empty_scope(second_foreign),
            Err(SplitAssignmentSchedulerError::ScopeCoverageMismatch { scan: second }),
        );
        round
            .deliver_proven_empty_scope(first_proof.clone())
            .unwrap();
        assert_eq!(
            round.deliver_proven_empty_scope(first_proof.clone()),
            Err(SplitAssignmentSchedulerError::DeliveryInProgress),
        );
        // Both independent node suffixes can be retained. A single Task
        // channel still prevents the second from overtaking the first ACK.
        round
            .deliver_proven_empty_scope(second_proof.clone())
            .unwrap();
        assert!(round.drive_delivery().unwrap());
        assert_eq!(transport.requests.lock().unwrap().len(), 1);
        assert!(receipts.complete(execution).is_none());
        while round.delivery_in_progress() {
            assert!(round.drive_delivery().unwrap());
        }
        assert!(matches!(
            round.deliver_proven_empty_scope(first_proof.clone()),
            Err(SplitAssignmentSchedulerError::Assignment(
                crate::query_execution::connector_domain::SplitAssignmentError::AlreadyTerminal {
                    plan_node_id: 7
                }
            ))
        ));
        assert_eq!(
            *transport.requests.lock().unwrap(),
            vec![(0, 0, true, 0, 7), (0, 0, true, 0, 8)],
        );
        let complete = receipts.complete(execution).unwrap();
        assert_eq!(complete[0].authorized_empty_scope(), Some(&first_proof));
        assert_eq!(complete[1].authorized_empty_scope(), Some(&second_proof));
    }

    #[test]
    fn acknowledged_zero_splits_with_skipped_manifests_cannot_prove_inventory() {
        use novarocks_connector_api::connector::read_stack::SplitPruningLedger;

        let execution =
            QueryExecutionId::new(QueryId::new(17, 19), AttemptId::new(1).unwrap()).unwrap();
        let (closed_tx, _closed_rx) = mpsc::channel();
        let source = cleanup_test_source(closed_tx);
        let scan = source.scan;
        let receipts = Arc::new(
            crate::query_execution::split_assignment::SplitEnumerationReceipts::new(
                execution,
                std::iter::once(scan),
            ),
        );
        let targets = (0..3)
            .map(|worker_index| AssignmentTarget {
                worker_index,
                task_key: novarocks_cluster_types::UniqueId::new(17, 20 + worker_index as i64),
            })
            .collect();
        let transport = Arc::new(AcknowledgedSplitUpdates::default());
        let mut round = RoundSplitAssignment::new(
            execution,
            transport.clone(),
            BTreeMap::from([(scan, targets)]),
            4,
            vec![source],
            TaskUpdateRetryPolicy::default(),
            Duration::ZERO,
        )
        .with_enumeration_receipts(receipts.clone());
        let mut pruning = SplitPruningLedger::default();
        pruning.mark_static_file_sources_unenumerated();
        assert!(
            round
                .deliver(scan, ConnectorSplitBatch::natural_end(Vec::new(), pruning))
                .unwrap()
        );
        while round.delivery_in_progress() {
            assert!(round.drive_delivery().unwrap());
        }
        assert_eq!(
            *transport.requests.lock().unwrap(),
            vec![(0, 0, true, 0, 7), (1, 0, true, 0, 7), (2, 0, true, 0, 7)],
        );
        assert!(receipts.complete(execution).is_none());
        round.close();
    }

    #[test]
    fn closed_source_or_destination_does_not_produce_an_enumeration_receipt() {
        for (batch, already_finished_backend) in [
            (ConnectorSplitBatch::closed(), None),
            (ConnectorSplitBatch::finished(), Some(1)),
        ] {
            let execution =
                QueryExecutionId::new(QueryId::new(17, 19), AttemptId::new(1).unwrap()).unwrap();
            let (closed_tx, _closed_rx) = mpsc::channel();
            let source = cleanup_test_source(closed_tx);
            let scan = source.scan;
            let receipts = Arc::new(
                crate::query_execution::split_assignment::SplitEnumerationReceipts::new(
                    execution,
                    std::iter::once(scan),
                ),
            );
            let targets = (0..2)
                .map(|worker_index| AssignmentTarget {
                    worker_index,
                    task_key: novarocks_cluster_types::UniqueId::new(17, 20 + worker_index as i64),
                })
                .collect();
            let transport = Arc::new(AcknowledgedSplitUpdates {
                already_finished_backend,
                ..Default::default()
            });
            let mut round = RoundSplitAssignment::new(
                execution,
                transport.clone(),
                BTreeMap::from([(scan, targets)]),
                4,
                vec![source],
                TaskUpdateRetryPolicy::default(),
                Duration::ZERO,
            )
            .with_enumeration_receipts(receipts.clone());
            assert!(round.deliver(scan, batch).unwrap());
            for _ in 0..8 {
                if !round.delivery_in_progress() {
                    break;
                }
                round.drive_delivery().unwrap();
            }
            assert!(!round.delivery_in_progress());
            assert_eq!(transport.requests.lock().unwrap().len(), 2);
            assert!(receipts.complete(execution).is_none());
            round.close();
        }
    }

    #[test]
    fn one_connector_unit_is_delivered_once_and_all_three_tasks_receive_eos() {
        use novarocks_connector_api::connector as spi;
        use spi::ConnectorReadWireEncoder;
        use spi::read_stack::adapter::{ReadRuntimeAdapter, TypedConnectorReadRuntime};
        use spi::read_stack::{ColumnHandle, ConnectorSplit};
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
        struct Column;
        impl ColumnHandle for Column {}
        #[derive(Debug)]
        struct Unit;
        impl ConnectorSplit for Unit {
            fn retained_size_in_bytes(&self) -> u64 {
                0
            }
        }
        struct Connector {
            descriptor: novarocks_connector_types::CatalogConnectorBinding,
            catalog: novarocks_connector_types::CatalogHandle,
        }
        impl TypedConnectorReadRuntime for Connector {
            type Table = ();
            type Execution = ();
            type Column = Column;
            type Transaction = ();
            type Split = Unit;
            fn descriptor(&self) -> &novarocks_connector_types::CatalogConnectorBinding {
                &self.descriptor
            }
            fn catalog_handle(&self) -> &novarocks_connector_types::CatalogHandle {
                &self.catalog
            }
            fn transaction(&self) -> Self::Transaction {}
        }
        struct UnitSource {
            split: Option<ConnectorReadSplit>,
            calls: Arc<AtomicUsize>,
            closes: Arc<AtomicUsize>,
        }
        impl ConnectorSplitSource for UnitSource {
            fn next_batch(
                &mut self,
                max_size: usize,
                _: &ConnectorReadDynamicFilterSnapshot,
            ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
                assert!(max_size > 0);
                self.calls.fetch_add(1, Ordering::SeqCst);
                Ok(ConnectorSplitBatch::new(
                    self.split.take().into_iter().collect(),
                    true,
                ))
            }
            fn is_finished(&self) -> bool {
                self.split.is_none()
            }
            fn close(&mut self) -> Result<(), ConnectorError> {
                self.closes.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        }
        struct Encoder {
            payload: novarocks_connector_types::ConnectorEncodedPayload,
        }
        impl ConnectorReadWireEncoder for Encoder {
            fn owner(&self) -> &str {
                "single-unit-delivery-test"
            }
            fn encode_relation_payload(
                &self,
                value: &spi::read_stack::ConnectorReadRelation,
            ) -> Result<
                novarocks_connector_types::ConnectorReadRelationPayload,
                novarocks_connector_types::ConnectorCodecError,
            > {
                CleanupTestEncoder.encode_relation_payload(value)
            }
            fn encode_column_payload(
                &self,
                value: &spi::read_stack::ConnectorReadColumnHandle,
            ) -> Result<
                novarocks_connector_types::ConnectorEncodedPayload,
                novarocks_connector_types::ConnectorCodecError,
            > {
                CleanupTestEncoder.encode_column_payload(value)
            }
            fn encode_transaction_payload(
                &self,
                value: &spi::read_stack::ConnectorReadTransactionHandle,
            ) -> Result<
                novarocks_connector_types::ConnectorEncodedPayload,
                novarocks_connector_types::ConnectorCodecError,
            > {
                CleanupTestEncoder.encode_transaction_payload(value)
            }
            fn encode_split_payload(
                &self,
                _: &ConnectorReadSplit,
            ) -> Result<
                novarocks_connector_types::ConnectorReadSplitPayload,
                novarocks_connector_types::ConnectorCodecError,
            > {
                Ok(novarocks_connector_types::ConnectorReadSplitPayload::new(
                    novarocks_connector_types::ConnectorReadSplitCategory::SystemRelation,
                    self.payload.clone(),
                ))
            }
        }
        let selected_catalog_name =
            novarocks_connector_types::CatalogName::parse("single.unit").unwrap();
        let descriptor = novarocks_connector_types::CatalogConnectorBinding {
            connector_name: novarocks_connector_types::ConnectorName::parse("single-unit-test")
                .unwrap(),
            catalog_name: selected_catalog_name.clone(),
        };
        let catalog = novarocks_connector_types::CatalogHandle::new(
            selected_catalog_name,
            novarocks_connector_types::CatalogVersion::from_bytes([11; 32]),
        );
        let payload = novarocks_connector_types::ConnectorEncodedPayload::new(
            novarocks_connector_types::ConnectorEnvelopeHeader::new(
                descriptor.connector_name.clone(),
                catalog.clone(),
                novarocks_connector_types::ConnectorCodecCategory::ReadSplit,
            ),
            vec![42u8].into(),
        );
        let adapter = ReadRuntimeAdapter::new(Arc::new(Connector {
            descriptor,
            catalog,
        }));
        let calls = Arc::new(AtomicUsize::new(0));
        let closes = Arc::new(AtomicUsize::new(0));
        let (closed_tx, _closed_rx) = mpsc::channel();
        let mut source = cleanup_test_source(closed_tx);
        let scan = source.scan;
        source.source = SupervisedSplitSource::fixture(Box::new(UnitSource {
            split: Some(adapter.wrap_split(Unit)),
            calls: calls.clone(),
            closes: closes.clone(),
        }));
        source.encoder = Arc::new(Encoder { payload });
        let execution =
            QueryExecutionId::new(QueryId::new(17, 19), AttemptId::new(1).unwrap()).unwrap();
        let transport = Arc::new(AcknowledgedSplitUpdates::default());
        let targets = (0..3)
            .map(|worker_index| AssignmentTarget {
                worker_index,
                task_key: novarocks_cluster_types::UniqueId::new(17, 20 + worker_index as i64),
            })
            .collect();
        let receipts = Arc::new(
            crate::query_execution::split_assignment::SplitEnumerationReceipts::new(
                execution,
                std::iter::once(scan),
            ),
        );
        let mut round = RoundSplitAssignment::new(
            execution,
            transport.clone(),
            BTreeMap::from([(scan, targets)]),
            4,
            vec![source],
            TaskUpdateRetryPolicy::default(),
            Duration::ZERO,
        )
        .with_enumeration_receipts(receipts.clone());
        for _ in 0..4 {
            match round.enumerate_once().unwrap() {
                RoundSplitEnumeration::Ready(request) => {
                    let result = RoundSplitAssignment::enumerate_source(*request);
                    if let Some((key, batch)) = round.adopt_enumeration(result).unwrap() {
                        round.deliver(key, batch).unwrap();
                        break;
                    }
                }
                _ => panic!("fixed single unit must be ready"),
            }
        }
        assert!(
            receipts.complete(execution).is_none(),
            "enumeration before delivery issues no receipt"
        );
        // The same source cannot be polled again before delivery. Its
        // capacity wait has no timer when there is no outstanding request.
        assert!(matches!(
            round.enumerate_once().unwrap(),
            RoundSplitEnumeration::WaitingForSource
        ));
        assert!(round.next_delivery_wake_at().is_none());
        for _ in 0..32 {
            if !round.delivery_in_progress() {
                break;
            }
            round.drive_delivery().unwrap();
        }
        assert!(!round.delivery_in_progress());
        assert_eq!(receipts.complete(execution).unwrap().len(), 1);
        let newer =
            QueryExecutionId::new(QueryId::new(17, 19), AttemptId::new(2).unwrap()).unwrap();
        assert!(receipts.complete(newer).is_none());
        let requests = transport.requests.lock().unwrap();
        assert_eq!(requests.len(), 3);
        assert_eq!(
            requests
                .iter()
                .map(|r| r.0)
                .collect::<std::collections::BTreeSet<_>>(),
            std::collections::BTreeSet::from([0, 1, 2])
        );
        assert_eq!(requests.iter().map(|r| r.1).sum::<usize>(), 1);
        assert_eq!(requests.iter().filter(|r| r.1 == 1).count(), 1);
        assert!(requests.iter().all(|r| r.2));
        drop(requests);
        assert!(matches!(
            round.enumerate_once().unwrap(),
            RoundSplitEnumeration::Finished
        ));
        round.close_with_profile().unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(closes.load(Ordering::SeqCst), 1);
    }

    struct ObservedSource {
        closes: Arc<std::sync::atomic::AtomicUsize>,
        drops: Arc<std::sync::atomic::AtomicUsize>,
        started: Option<mpsc::Sender<()>>,
        release: Option<mpsc::Receiver<()>>,
        panic_close: bool,
        panic_profile: bool,
    }

    impl ConnectorSplitSource for ObservedSource {
        fn profile_snapshot(&self) -> SplitSourceProfile {
            assert!(!self.panic_profile, "injected connector profile panic");
            SplitSourceProfile::default()
        }
        fn next_batch(
            &mut self,
            _: usize,
            _: &ConnectorReadDynamicFilterSnapshot,
        ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
            unreachable!("cleanup test does not enumerate")
        }
        fn is_finished(&self) -> bool {
            false
        }
        fn close(&mut self) -> Result<(), ConnectorError> {
            self.closes
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if let Some(started) = self.started.take() {
                assert!(
                    std::thread::current()
                        .name()
                        .unwrap()
                        .starts_with("connector-io-")
                );
                started.send(()).expect("close entered");
            }
            if let Some(release) = self.release.take() {
                release
                    .recv_timeout(Duration::from_secs(5))
                    .expect("release original close");
            }
            assert!(!self.panic_close, "injected original close panic");
            Ok(())
        }
    }
    impl Drop for ObservedSource {
        fn drop(&mut self) {
            self.drops.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    fn owned_round_source<S: ConnectorSplitSource + 'static>(
        source: S,
        responsibility: ConnectorBlockingIoResponsibility,
        _supervisor: ConnectorBlockingIoSupervisor,
    ) -> RoundSplitSource {
        let execution =
            QueryExecutionId::new(QueryId::new(17, 19), AttemptId::new(1).unwrap()).unwrap();
        let backing = responsibility.retain_backing();
        RoundSplitSource {
            scan: ScanNodeKey::new(FragmentId::from(1u32), 7),
            source: SupervisedSplitSource::new(Box::new(source), 7, responsibility),
            encoder: Arc::new(CleanupTestEncoder),
            feedback: Arc::new(
                crate::runtime_filter::feedback::RuntimeFilterFeedbackState::new(
                    execution,
                    Default::default(),
                )
                .unwrap(),
            ),
            feedback_bindings: Vec::new(),
            initial_wait_initialized: false,
            initial_wait_deadline: None,
            _backing: Some(backing),
        }
    }

    #[test]
    fn borrowed_initialization_close_keeps_original_receipt_until_actual_source_exit() {
        use crate::task_execution::blocking_io::tests::{admitted, until};
        use std::future::Future;
        // Release on assertion unwind too: the real worker must never leave
        // this fixture's runtime shutdown waiting for an abandoned test gate.
        struct Release(Option<mpsc::Sender<()>>);
        impl Drop for Release {
            fn drop(&mut self) {
                if let Some(release) = self.0.take() {
                    let _ = release.send(());
                }
            }
        }
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let (mut executors, supervisor) =
            crate::task_execution::blocking_io::tests::original_executors(runtime.handle().clone());
        let (control, root, window) = admitted();
        let responsibility =
            ConnectorBlockingIoResponsibility::admit(&root.owner.scope(), &window.retain_alias())
                .unwrap();
        let closes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (started, entered) = mpsc::channel();
        let (release, released) = mpsc::channel();
        let mut release = Release(Some(release));
        let mut opened = OpenRoundSplitSources::with_capacity(1, supervisor.clone());
        opened.push(owned_round_source(
            ObservedSource {
                closes: Arc::clone(&closes),
                drops: Arc::clone(&drops),
                started: Some(started),
                release: Some(released),
                panic_close: false,
                panic_profile: false,
            },
            responsibility,
            supervisor.clone(),
        ));
        let mut job = None;
        opened.close_in(&mut job);
        runtime.block_on(std::future::poll_fn(|cx| {
            let _ = job.as_mut().unwrap().poll_progress(cx);
            std::task::Poll::Ready(())
        }));
        entered.recv_timeout(Duration::from_secs(2)).unwrap();
        let mut outcome = None;
        runtime.block_on(async {
            let wait = job.as_mut().unwrap().finish_in(&mut outcome);
            tokio::pin!(wait);
            std::future::poll_fn(|cx| {
                assert!(wait.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
        });
        assert!(job.is_some() && outcome.is_none());
        root.owner.complete();
        root.business.release();
        drop(window);
        assert_eq!(
            control.snapshot().result_windows.held_positions,
            [0, 0, 1, 0]
        );
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        release.0.take().unwrap().send(()).unwrap();
        runtime.block_on(async {
            tokio::time::timeout(
                Duration::from_secs(2),
                job.as_mut().unwrap().finish_in(&mut outcome),
            )
            .await
            .expect("the same source-close job really joins");
        });
        assert!(matches!(outcome, Some(Ok(()))));
        assert_eq!(closes.load(Ordering::SeqCst), 1);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        drop(job);
        drop(outcome);
        drop(opened);
        until(|| control.snapshot().scopes.is_empty());
        control.close_admission();
        assert!(control.shutdown().is_ok());
        runtime.block_on(executors.shutdown());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn borrowed_plan_close_returns_the_original_connector_error() {
        let (mut executors, supervisor) =
            crate::task_execution::blocking_io::tests::original_executors(
                tokio::runtime::Handle::current(),
            );
        let execution =
            QueryExecutionId::new(QueryId::new(17, 19), AttemptId::new(1).unwrap()).unwrap();
        let (release, released) = mpsc::channel();
        let (mut plan, _, closes) = failure_observation_plan(execution, supervisor, Some(released));
        let mut job = None;
        plan.close_in(&mut job);
        release.send(()).unwrap();
        let mut outcome = None;
        tokio::time::timeout(
            Duration::from_secs(2),
            job.as_mut().unwrap().finish_in(&mut outcome),
        )
        .await
        .expect("original close join returns its typed cause");
        assert!(matches!(outcome, Some(Ok(()))));
        let error = job
            .as_ref()
            .unwrap()
            .source_close_failure()
            .expect("original typed close error");
        assert_eq!(
            error.kind(),
            novarocks_connector_types::ConnectorErrorKind::ResourceExhausted
        );
        assert_eq!(
            error.message(),
            "original connector close diagnostics must remain private"
        );
        let health = crate::query_execution::attempt_initialization::check_source_close(
            job.as_ref().unwrap(),
            outcome.as_ref().unwrap(),
        )
        .expect_err("a typed connector close error cannot become successful convergence");
        let original = health.cause().downcast_ref::<ConnectorError>().unwrap();
        assert!(
            std::ptr::eq(original, error.as_ref()),
            "health aliases the original typed cause"
        );
        assert_eq!(closes.load(Ordering::SeqCst), 1);
        assert!(plan.sources.is_empty());
        executors.shutdown().await;
    }

    #[test]
    fn typed_close_cause_survives_its_real_source_drop_panic() {
        use crate::task_execution::blocking_io::tests::{admitted, until};
        use novarocks_connector_types::ConnectorErrorKind;
        use novarocks_execution_types::failure::{FailureFact, FailureProjection};
        use std::sync::atomic::AtomicUsize;

        #[derive(Debug)]
        struct OriginalCloseCause(Arc<AtomicUsize>);
        impl std::fmt::Display for OriginalCloseCause {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("original close cause")
            }
        }
        impl std::error::Error for OriginalCloseCause {}
        impl FailureProjection for OriginalCloseCause {
            fn failure_fact(&self) -> FailureFact {
                ConnectorError::new(ConnectorErrorKind::Unavailable, "fixture domain fact")
                    .failure_fact()
            }
        }
        impl Drop for OriginalCloseCause {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        struct SecondaryDropPanic(Arc<AtomicUsize>);
        impl Drop for SecondaryDropPanic {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        struct ErrorThenDropPanic {
            cause: Option<OriginalCloseCause>,
            closes: Arc<AtomicUsize>,
            drops: Arc<AtomicUsize>,
            panic_drops: Arc<AtomicUsize>,
        }
        impl ConnectorSplitSource for ErrorThenDropPanic {
            fn next_batch(
                &mut self,
                _: usize,
                _: &ConnectorReadDynamicFilterSnapshot,
            ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
                unreachable!("cleanup fixture never enumerates")
            }
            fn is_finished(&self) -> bool {
                false
            }
            fn close(&mut self) -> Result<(), ConnectorError> {
                self.closes.fetch_add(1, Ordering::SeqCst);
                Err(ConnectorError::from_domain(
                    ConnectorErrorKind::Unavailable,
                    self.cause
                        .take()
                        .expect("one actual returned primary cause"),
                ))
            }
        }
        impl Drop for ErrorThenDropPanic {
            fn drop(&mut self) {
                self.drops.fetch_add(1, Ordering::SeqCst);
                std::panic::panic_any(SecondaryDropPanic(Arc::clone(&self.panic_drops)));
            }
        }

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let (mut executors, supervisor) =
            crate::task_execution::blocking_io::tests::original_executors(runtime.handle().clone());
        let (control, root, window) = admitted();
        let responsibility =
            ConnectorBlockingIoResponsibility::admit(&root.owner.scope(), &window.retain_alias())
                .unwrap();
        let cause_drops = Arc::new(AtomicUsize::new(0));
        let source_drops = Arc::new(AtomicUsize::new(0));
        let closes = Arc::new(AtomicUsize::new(0));
        let panic_drops = Arc::new(AtomicUsize::new(0));
        let mut sources = OpenRoundSplitSources::with_capacity(1, supervisor.clone());
        sources.push(owned_round_source(
            ErrorThenDropPanic {
                cause: Some(OriginalCloseCause(Arc::clone(&cause_drops))),
                closes: Arc::clone(&closes),
                drops: Arc::clone(&source_drops),
                panic_drops: Arc::clone(&panic_drops),
            },
            responsibility,
            supervisor,
        ));
        let mut job = None;
        sources.close_in(&mut job);
        let mut outcome = None;
        runtime.block_on(async {
            tokio::time::timeout(
                Duration::from_secs(2),
                job.as_mut().unwrap().finish_in(&mut outcome),
            )
            .await
            .expect("the actual source Drop panic is joined");
            assert!(job.as_ref().unwrap().actual_exit_observed());
        });
        assert!(
            matches!(outcome, Some(Err(_))),
            "secondary raw worker cause remains in original outcome"
        );
        let mut completed_unit = None;
        assert!(
            job.as_mut()
                .unwrap()
                .take_completed_value_in(&mut completed_unit)
        );
        assert_eq!(completed_unit, Some(()));
        let primary = job
            .as_ref()
            .unwrap()
            .source_close_failure()
            .expect("primary survived source Drop panic");
        let health = crate::query_execution::attempt_initialization::check_source_close(
            job.as_ref().unwrap(),
            outcome.as_ref().unwrap(),
        )
        .expect_err("same primary source cannot become successful convergence");
        let actual = health.cause().downcast_ref::<ConnectorError>().unwrap();
        assert!(std::ptr::eq(actual, primary.as_ref()));
        assert_eq!(primary.kind(), ConnectorErrorKind::Unavailable);
        assert_eq!(closes.load(Ordering::SeqCst), 1);
        assert_eq!(source_drops.load(Ordering::SeqCst), 1);
        assert_eq!(cause_drops.load(Ordering::SeqCst), 0);
        assert_eq!(panic_drops.load(Ordering::SeqCst), 0);
        root.owner.complete();
        root.business.release();
        drop(window);
        assert_eq!(
            control.snapshot().result_windows.held_positions,
            [0, 0, 1, 0]
        );
        // Explicit disposition of this same fixture owner, not an exit
        // receipt: primary and secondary remain distinct until actual Drop.
        drop(health);
        drop(primary);
        drop(outcome);
        assert_eq!(
            cause_drops.load(Ordering::SeqCst),
            0,
            "original job still anchors primary"
        );
        assert_eq!(panic_drops.load(Ordering::SeqCst), 0);
        drop(job);
        assert_eq!(panic_drops.load(Ordering::SeqCst), 1);
        drop(sources);
        assert_eq!(cause_drops.load(Ordering::SeqCst), 1);
        until(|| control.snapshot().scopes.is_empty());
        control.close_admission();
        assert!(control.shutdown().is_ok());
        runtime.block_on(executors.shutdown());
    }

    #[test]
    fn unclaimed_open_preserves_work_and_window_while_original_close_is_held() {
        use crate::task_execution::blocking_io::tests::{admitted, until};
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let (mut executors, supervisor) =
            crate::task_execution::blocking_io::tests::original_executors(runtime.handle().clone());
        let (control, root, window) = admitted();
        let responsibility =
            ConnectorBlockingIoResponsibility::admit(&root.owner.scope(), &window.retain_alias())
                .unwrap();
        let pin = responsibility.join_pin();
        let backing = responsibility.retain_backing();
        let closes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (started, entered) = mpsc::channel();
        let (release, released) = mpsc::channel();
        let source = ObservedSource {
            closes: Arc::clone(&closes),
            drops: Arc::clone(&drops),
            started: Some(started),
            release: Some(released),
            panic_close: false,
            panic_profile: false,
        };
        let (opened, open) = mpsc::channel();
        struct OpenOriginalSource {
            source: Option<ObservedSource>,
            responsibility: Option<ConnectorBlockingIoResponsibility>,
            backing: Option<ConnectorBlockingIoBacking>,
            opened: mpsc::Sender<()>,
        }
        fn open_original_source(
            input: &mut OpenOriginalSource,
            _: &crate::task_execution::blocking_io::ConnectorSourceCloseResult<'_>,
        ) -> Option<OpenedRoundSplitSource> {
            let outcome = OpenedRoundSplitSource {
                scan: ScanNodeKey::new(FragmentId::from(1u32), 7),
                source: Some(SupervisedSplitSource::new(
                    Box::new(input.source.take().unwrap()),
                    7,
                    input.responsibility.take().unwrap(),
                )),
                encoder: Some(Arc::new(CleanupTestEncoder)),
                feedback_bindings: Vec::new(),
                backing: input.backing.take(),
            };
            input.opened.send(()).expect("original open returned");
            Some(outcome)
        }
        let mut job = supervisor.prepare_split_enumeration(
            vec![pin],
            OpenOriginalSource {
                source: Some(source),
                responsibility: Some(responsibility),
                backing: Some(backing),
                opened,
            },
            open_original_source,
        );
        runtime.block_on(std::future::poll_fn(|cx| {
            let _ = job.poll_progress(cx);
            std::task::Poll::Ready(())
        }));
        open.recv_timeout(std::time::Duration::from_secs(2))
            .unwrap();
        root.owner.complete();
        root.business.release();
        drop(window);
        let mut late = None;
        runtime.block_on(job.finish_in(&mut late));
        let execution =
            QueryExecutionId::new(QueryId::new(17, 19), AttemptId::new(1).unwrap()).unwrap();
        let feedback = Arc::new(
            crate::runtime_filter::feedback::RuntimeFilterFeedbackState::new(
                execution,
                Default::default(),
            )
            .unwrap(),
        );
        let mut retiring = OpenRoundSplitSources::with_capacity(1, supervisor.clone());
        retiring.push(late.take().unwrap().unwrap().into_round_source(feedback));
        let mut close_job = None;
        retiring.close_in(&mut close_job);
        runtime.block_on(std::future::poll_fn(|cx| {
            let _ = close_job.as_mut().unwrap().poll_progress(cx);
            std::task::Poll::Ready(())
        }));
        entered
            .recv_timeout(std::time::Duration::from_secs(2))
            .unwrap();
        let held = control.snapshot();
        let still_live = drops.load(std::sync::atomic::Ordering::SeqCst) == 0;
        release.send(()).unwrap();
        let mut closed = None;
        runtime.block_on(close_job.as_mut().unwrap().finish_in(&mut closed));
        assert!(matches!(closed, Some(Ok(()))));
        drop(close_job);
        drop(retiring);
        drop(job);
        until(|| control.snapshot().scopes.is_empty());
        assert_eq!(held.root_responsibilities, 1);
        assert_eq!(held.result_windows.held_positions, [0, 0, 1, 0]);
        assert!(still_live);
        assert_eq!(closes.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(drops.load(std::sync::atomic::Ordering::SeqCst), 1);
        control.close_admission();
        assert!(control.shutdown().is_ok());
        runtime.block_on(executors.shutdown());
    }

    fn source_batch_cleanup(panic_close: bool, panic_profile: bool) {
        use crate::task_execution::blocking_io::tests::{admitted, until};
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let (mut executors, supervisor) =
            crate::task_execution::blocking_io::tests::original_executors(runtime.handle().clone());
        let (control, root, window) = admitted();
        let closes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut opened = OpenRoundSplitSources::with_capacity(2, supervisor.clone());
        for first in [true, false] {
            let responsibility = ConnectorBlockingIoResponsibility::admit(
                &root.owner.scope(),
                &window.retain_alias(),
            )
            .unwrap();
            opened.push(owned_round_source(
                ObservedSource {
                    closes: Arc::clone(&closes),
                    drops: Arc::clone(&drops),
                    started: None,
                    release: None,
                    panic_close: first && panic_close,
                    panic_profile,
                },
                responsibility,
                supervisor.clone(),
            ));
        }
        root.owner.complete();
        root.business.release();
        drop(window);
        let mut job = None;
        opened.close_in(&mut job);
        let mut outcome = None;
        runtime.block_on(job.as_mut().unwrap().finish_in(&mut outcome));
        assert!(job.as_ref().unwrap().actual_exit_observed());
        assert_eq!(drops.load(std::sync::atomic::Ordering::SeqCst), 2);
        if panic_close {
            assert!(outcome.as_ref().unwrap().is_err());
            let mut completed = None;
            assert!(
                job.as_mut()
                    .unwrap()
                    .take_completed_value_in(&mut completed)
            );
            assert_eq!(completed, Some(()));
        } else {
            assert!(matches!(outcome, Some(Ok(()))));
        }
        drop(outcome);
        drop(job);
        drop(opened);
        until(|| control.snapshot().scopes.is_empty());
        assert_eq!(closes.load(std::sync::atomic::Ordering::SeqCst), 2);
        control.close_admission();
        assert!(control.shutdown().is_ok());
        runtime.block_on(executors.shutdown());
    }

    #[test]
    fn a_panicking_batch_close_still_closes_the_remaining_original_sources() {
        source_batch_cleanup(true, false);
    }

    #[test]
    fn protected_close_does_not_depend_on_connector_profile() {
        source_batch_cleanup(false, true);
    }

    #[tokio::test]
    async fn a_round_with_no_connector_scan_starts_no_worker() {
        let plan = RoundSplitAssignmentPlan::new(
            BTreeMap::new(),
            Vec::new(),
            TaskUpdateRetryPolicy::default(),
            std::time::Duration::ZERO,
            ConnectorBlockingIoSupervisor::new(tokio::runtime::Handle::current()),
        );
        assert_eq!(plan.scans().count(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn partially_opened_sources_close_while_another_call_is_held() {
        let (mut executors, supervisor) =
            crate::task_execution::blocking_io::tests::original_executors(
                tokio::runtime::Handle::current(),
            );
        let (release, released) = mpsc::channel();
        let (started, ordinary_started) = mpsc::channel();
        let mut ordinary =
            supervisor.prepare_split_enumeration(Vec::new(), (started, released), |input, _| {
                input.0.send(()).expect("publish ordinary start");
                input.1.recv().expect("release ordinary call");
                Some(())
            });
        std::future::poll_fn(|cx| {
            let _ = ordinary.poll_progress(cx);
            std::task::Poll::Ready(())
        })
        .await;
        ordinary_started
            .recv_timeout(Duration::from_secs(2))
            .expect("ordinary call must start");

        let (closed, observe_close) = mpsc::channel();
        let mut opened = OpenRoundSplitSources::with_capacity(1, supervisor);
        opened.push(cleanup_test_source(closed));
        let mut close_job = None;
        opened.close_in(&mut close_job);
        let mut close_outcome = None;
        close_job
            .as_mut()
            .unwrap()
            .finish_in(&mut close_outcome)
            .await;
        assert!(matches!(close_outcome, Some(Ok(()))));
        drop(close_job);
        drop(opened);

        observe_close
            .recv_timeout(Duration::from_secs(2))
            .expect("cleanup must progress while another call is held");
        release.send(()).expect("release ordinary call");
        let mut ordinary_outcome = None;
        ordinary.finish_in(&mut ordinary_outcome).await;
        assert!(matches!(ordinary_outcome, Some(Ok(()))));
        drop(ordinary);
        executors.shutdown().await;
    }

    #[test]
    fn ordinary_finish_refuses_an_unfinished_pump() {
        let stop = RoundSplitAssignmentStop::default();
        let guard = SplitAssignmentSourceGuard {
            stop: stop.clone(),
            failure: Arc::new(Mutex::new(None)),
            outcome: Arc::new(Mutex::new(None)),
            wake: Arc::new(crate::wake::CountingWake::default()),
        };

        let profile = guard.profile_source().current();
        drop(guard);
        assert!(matches!(profile, SplitAssignmentProfileRead::Pending));
        assert!(
            stop.is_stopped(),
            "consuming the guard signals residual stop"
        );
    }

    #[test]
    fn a_failed_deliverer_is_readable_while_the_round_is_still_turning() {
        // What this catches: a delivery failure that is only visible to
        // `finish`, which runs after the round loop. A deliverer that stopped
        // will never feed the tasks it had left, so that loop never reaches
        // its own exit -- the query runs out its statement deadline and
        // reports what it was waiting on instead of why nobody was sending.
        // A normal stop must stay silent, because a round whose sources all
        // went terminal legitimately stops delivering long before its scans
        // finish.
        let failed = SplitAssignmentSourceGuard {
            stop: RoundSplitAssignmentStop::default(),
            failure: Arc::new(Mutex::new(Some(
                SplitAssignmentSchedulerError::NoAdmittedTask {
                    scan: ScanNodeKey::new(FragmentId::from(1u32), 4),
                },
            ))),
            outcome: Arc::new(Mutex::new(Some(Err(
                SplitAssignmentSchedulerError::NoAdmittedTask {
                    scan: ScanNodeKey::new(FragmentId::from(1u32), 4),
                },
            )))),
            wake: Arc::new(crate::wake::CountingWake::default()),
        };
        let detail = failed
            .failure()
            .expect("a failed deliverer reports its own cause")
            .to_string();
        assert!(detail.contains("no admitted task"), "{detail}");
        // Reaped, not consumed: the same verdict is still the round's own
        // result afterwards.
        assert!(failed.failure().is_some());
        assert_eq!(failed.failure_source().failure(), failed.failure());
        let profile = failed.profile_source().current();
        let original = failed.failure_source().failure().unwrap();
        let published = failed
            .published_close_failure_for_test()
            .expect("the joined verdict is still the round's result");
        drop(failed);
        assert!(matches!(profile, SplitAssignmentProfileRead::Failed));
        assert_eq!(published, original);

        let healthy = SplitAssignmentSourceGuard {
            stop: RoundSplitAssignmentStop::default(),
            failure: Arc::new(Mutex::new(None)),
            outcome: Arc::new(Mutex::new(Some(Ok(SplitSourceProfile::default())))),
            wake: Arc::new(crate::wake::CountingWake::default()),
        };
        assert!(
            healthy.failure().is_none(),
            "a deliverer that ran out of sources has not failed"
        );
        assert!(healthy.failure_source().failure().is_none());
        let profile = healthy.profile_source().current();
        drop(healthy);
        assert!(matches!(profile, SplitAssignmentProfileRead::Available(_)));
    }

    struct NoCloseTaskUpdates;
    impl TaskUpdateTransport for NoCloseTaskUpdates {
        fn progress(
            &self,
            _: &crate::query_execution::split_assignment::AssignmentTarget,
            node: i32,
        ) -> Option<crate::query_execution::split_assignment::TargetProgress> {
            crate::query_execution::split_assignment::installed_test_progress(node)
        }
        fn begin(
            &self,
            _: QueryExecutionId,
            _: &AssignmentTarget,
            _: &crate::query_execution::connector_domain::TaskSplitAssignments,
        ) -> Result<
            crate::query_execution::split_assignment::TaskUpdateTicket,
            crate::query_execution::split_assignment::TaskUpdateTransportError,
        > {
            unreachable!("a closing pump must never send a normal TaskUpdate")
        }
        fn poll(
            &self,
            _: crate::query_execution::split_assignment::TaskUpdateTicket,
            _: &RoundSplitAssignmentStop,
        ) -> Option<
            Result<
                crate::query_execution::split_assignment::TaskUpdateOutcome,
                crate::query_execution::split_assignment::TaskUpdateTransportError,
            >,
        > {
            unreachable!("a closing pump must never poll normal delivery")
        }
    }
    struct CloseDomainErrorSource {
        inner: ObservedSource,
        fail: bool,
        finish_normally: bool,
    }
    impl ConnectorSplitSource for CloseDomainErrorSource {
        fn profile_snapshot(&self) -> SplitSourceProfile {
            self.inner.profile_snapshot()
        }
        fn next_batch(
            &mut self,
            max: usize,
            filter: &ConnectorReadDynamicFilterSnapshot,
        ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
            if self.finish_normally {
                Ok(ConnectorSplitBatch::finished())
            } else {
                self.inner.next_batch(max, filter)
            }
        }
        fn is_finished(&self) -> bool {
            false
        }
        fn close(&mut self) -> Result<(), ConnectorError> {
            self.inner.close()?;
            if self.fail {
                Err(ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::ResourceExhausted,
                    "private connector diagnostics are not safe detail",
                ))
            } else {
                Ok(())
            }
        }
    }

    /// Some is ONLY a real Ok from the original close method. Retain an Err
    /// exactly once and return None; polling may continue, but it is not a
    /// successful turn or a Task verdict.
    fn progress_original_close(
        pump: &mut SplitAssignmentPump,
        original: &mut Option<TaskExecutionError>,
    ) -> Option<usize> {
        match pump.close_turn() {
            Ok(moved) => Some(moved),
            Err(error) => {
                assert!(
                    original.replace(error).is_none(),
                    "one original close error handoff"
                );
                None
            }
        }
    }

    fn closing_round_joins_its_original_sources(
        natural_exhaustion: bool,
        terminal_cleanup: bool,
        panic_profile: bool,
        panic_close: bool,
        connector_error: bool,
    ) {
        use crate::task_execution::blocking_io::tests::{admitted, until};
        use crate::wake::CountingWake;
        use novarocks_execution_types::failure::FailureProjection;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let mut data_runtime = CoordinatorDataRuntime::new(runtime.handle().clone());
        let supervisor = data_runtime.connector_blocking_io().clone();
        let (control, root, window) = admitted();
        let closes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (started, entered) = mpsc::channel();
        let (release, released) = mpsc::channel();
        let mut started = Some(started);
        let mut released = Some(released);
        let mut sources = Vec::new();
        for first in [true, false]
            .into_iter()
            .filter(|first| !natural_exhaustion || *first)
        {
            let responsibility = ConnectorBlockingIoResponsibility::admit(
                &root.owner.scope(),
                &window.retain_alias(),
            )
            .unwrap();
            sources.push(owned_round_source(
                CloseDomainErrorSource {
                    inner: ObservedSource {
                        closes: Arc::clone(&closes),
                        drops: Arc::clone(&drops),
                        started: if first { started.take() } else { None },
                        release: if first { released.take() } else { None },
                        panic_close: first && panic_close,
                        panic_profile: first && panic_profile,
                    },
                    fail: first && connector_error,
                    finish_normally: natural_exhaustion,
                },
                responsibility,
                supervisor.clone(),
            ));
        }
        let graph = crate::task_execution::tests::split_component_chain_graph();
        let identity = graph.root_identity();
        let mut component = None;
        let transport = Arc::new(AcknowledgedSplitUpdates::default());
        let targets = if natural_exhaustion {
            BTreeMap::from([(
                sources[0].scan,
                vec![AssignmentTarget {
                    worker_index: 0,
                    task_key: graph.task(identity.task_id()).unwrap().task_key(),
                }],
            )])
        } else {
            BTreeMap::new()
        };
        let plan = RoundSplitAssignmentPlan::new(
            targets,
            sources,
            TaskUpdateRetryPolicy::default(),
            Duration::ZERO,
            supervisor.clone(),
        );
        let wake = Arc::new(CountingWake::default());
        let guard = SplitAssignmentSourceGuard::install(
            &mut component,
            identity.query_execution_id(),
            plan,
            if natural_exhaustion {
                transport.clone() as Arc<dyn TaskUpdateTransport>
            } else {
                Arc::new(NoCloseTaskUpdates)
            },
            data_runtime.clone(),
            wake.clone(),
        )
        .unwrap();
        let pump = component.as_mut().unwrap();
        let mut close_errors = None;
        if !natural_exhaustion {
            let wake_count_before_stop = wake.count();
            if terminal_cleanup {
                guard.request_stop();
            } else {
                pump.begin_close();
            }
            assert!(
                wake.count() > wake_count_before_stop,
                "requesting source close must wake the original component owner"
            );
        }
        let initial_turn = pump.advance();
        if natural_exhaustion {
            // Ordinary turns must enumerate, deliver and acknowledge the real
            // no-more-splits before the pump starts its own close. No stop or
            // drain is injected to manufacture this natural exhaustion.
            until(|| {
                pump.advance().unwrap();
                closes.load(Ordering::SeqCst) != 0
            });
        }
        entered
            .recv_timeout(Duration::from_secs(2))
            .expect("the original source close entered");
        root.owner.complete();
        root.business.release();
        drop(window);
        let before = control.snapshot();
        let before_finished = guard.is_finished();
        let before_closed = pump.is_closed();
        let before_drops = drops.load(Ordering::SeqCst);
        // Always release the real foreign close before any negative assertion.
        let released = release.send(());
        until(|| {
            // None retains the actual error, never pretends this poll succeeded.
            let _ = progress_original_close(pump, &mut close_errors);
            guard.is_finished()
        });
        // Actual AP/CommonHost status fairness is asserted by the original
        // runtime tests named in the migration ledger. This source component
        // neither fabricates a status counter nor selects a Task conclusion.
        let joined_turn = progress_original_close(pump, &mut close_errors);
        let local_closed = pump.is_closed();
        let close_error = close_errors.take();
        let second_turn = progress_original_close(pump, &mut close_errors);
        let repeated_error = close_errors.take();
        let computational_failure = guard.failure_source().failure();
        let result = guard.profile_source().current();
        let published_failure = guard.published_close_failure_for_test();
        drop(guard);
        let final_closes = closes.load(Ordering::SeqCst);
        let final_drops = drops.load(Ordering::SeqCst);
        // The owned slot remains until all original I/O holders are observed.
        // End the borrow, then drop the original component below.
        let _ = pump;
        drop(component);
        until(|| control.snapshot().scopes.is_empty());
        control.close_admission();
        let shutdown = control.shutdown();
        assert!(released.is_ok());
        assert!(initial_turn.is_ok(), "{initial_turn:?}");
        assert!(!before_finished && !before_closed);
        assert_eq!(before_drops, 0);
        assert_eq!(before.root_responsibilities, 1);
        assert_eq!(before.result_windows.held_positions, [0, 0, 1, 0]);
        assert!(
            local_closed,
            "only the original returned close job proves local exit"
        );
        assert_eq!(
            (final_closes, final_drops),
            if natural_exhaustion { (1, 1) } else { (2, 2) },
            "every actual source must close and drop once"
        );
        joined_turn.expect("the post-error original close method must actually return Ok");
        assert!(
            second_turn.is_some(),
            "the next original close call is actually idempotent Ok"
        );
        assert!(
            computational_failure.is_none(),
            "cleanup must not mint a computation failure"
        );
        if natural_exhaustion {
            let requests = transport.requests.lock().unwrap();
            assert_eq!(requests.len(), 1);
            assert_eq!((requests[0].1, requests[0].2), (0, true));
        }
        assert!(repeated_error.is_none());
        if panic_profile || panic_close || connector_error {
            assert!(matches!(result, SplitAssignmentProfileRead::Failed));
            let error = published_failure.expect("the original close error must not be hidden");
            let input = error
                .execution_failure()
                .expect("the source owner projected its own fact");
            let observed = close_error
                .expect("the serial round reports the new close error once")
                .preparation_input();
            assert_eq!(observed, input);
            assert_eq!(
                input.site(),
                novarocks_query::execution_error::ExecutionFailureSite::Coordinator
            );
            if connector_error {
                let original = ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::ResourceExhausted,
                    "diagnostic",
                );
                assert_eq!(input.fact(), original.failure_fact());
                assert_eq!(
                    input.detail().as_str(),
                    "closing the connector split source failed"
                );
            } else {
                assert_eq!(
                    input.fact().reason().code(),
                    if panic_profile { 180 } else { 181 }
                );
            }
        } else {
            assert!(matches!(result, SplitAssignmentProfileRead::Available(_)));
            assert!(close_error.is_none());
        }
        assert!(shutdown.is_ok());
        runtime
            .block_on(
                data_runtime.shutdown_connector_io_until(Instant::now() + Duration::from_secs(5)),
            )
            .unwrap();
    }

    #[test]
    fn normal_drain_closes_and_joins_the_original_gated_split_sources() {
        closing_round_joins_its_original_sources(false, false, false, false, false);
    }
    #[test]
    fn terminal_cleanup_closes_and_joins_the_original_gated_split_sources() {
        closing_round_joins_its_original_sources(false, true, false, false, false);
    }
    #[test]
    fn a_connector_close_error_keeps_its_fact_without_stopping_status_progress() {
        closing_round_joins_its_original_sources(false, false, false, false, true);
    }
    #[test]
    fn a_profile_panic_still_closes_and_drops_all_original_sources() {
        closing_round_joins_its_original_sources(false, false, true, false, false);
    }
    #[test]
    fn a_close_panic_still_closes_and_drops_all_original_sources_once() {
        closing_round_joins_its_original_sources(false, false, false, true, false);
    }

    #[test]
    fn naturally_exhausted_sources_keep_close_failures_out_of_computation() {
        for (panic_profile, panic_close, connector_error) in [
            (false, false, true),
            (true, false, false),
            (false, true, false),
        ] {
            closing_round_joins_its_original_sources(
                true,
                false,
                panic_profile,
                panic_close,
                connector_error,
            );
        }
    }

    struct DropPanicSource {
        inner: ObservedSource,
    }
    impl ConnectorSplitSource for DropPanicSource {
        fn profile_snapshot(&self) -> SplitSourceProfile {
            self.inner.profile_snapshot()
        }
        fn next_batch(
            &mut self,
            max: usize,
            filter: &ConnectorReadDynamicFilterSnapshot,
        ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
            self.inner.next_batch(max, filter)
        }
        fn is_finished(&self) -> bool {
            false
        }
        fn close(&mut self) -> Result<(), ConnectorError> {
            self.inner.close()
        }
    }
    impl Drop for DropPanicSource {
        fn drop(&mut self) {
            panic!("original split source destruction did not exit normally");
        }
    }

    #[test]
    fn a_source_drop_panic_retains_original_backing_and_reports_health_once() {
        use crate::task_execution::blocking_io::ConnectorBlockingIoError;
        use crate::task_execution::blocking_io::tests::{admitted, until};
        use crate::wake::CountingWake;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let mut data_runtime = CoordinatorDataRuntime::new(runtime.handle().clone());
        let supervisor = data_runtime.connector_blocking_io().clone();
        let (control, root, window) = admitted();
        let closes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let responsibility =
            ConnectorBlockingIoResponsibility::admit(&root.owner.scope(), &window.retain_alias())
                .unwrap();
        let source = owned_round_source(
            DropPanicSource {
                inner: ObservedSource {
                    closes: Arc::clone(&closes),
                    drops: Arc::clone(&drops),
                    started: None,
                    release: None,
                    panic_close: false,
                    panic_profile: false,
                },
            },
            responsibility,
            supervisor.clone(),
        );
        let identity = crate::task_execution::tests::split_component_chain_graph().root_identity();
        let mut component = None;
        let plan = RoundSplitAssignmentPlan::new(
            BTreeMap::new(),
            vec![source],
            TaskUpdateRetryPolicy::default(),
            Duration::ZERO,
            supervisor.clone(),
        );
        let guard = SplitAssignmentSourceGuard::install(
            &mut component,
            identity.query_execution_id(),
            plan,
            Arc::new(NoCloseTaskUpdates),
            data_runtime.clone(),
            Arc::new(CountingWake::default()),
        )
        .unwrap();
        let pump = component.as_mut().unwrap();
        let mut close_errors = None;
        pump.begin_close();
        // Start the original close; an immediate Err stays in close_errors.
        let _ = progress_original_close(pump, &mut close_errors);
        until(|| {
            // None retains the actual error, never pretends this poll succeeded.
            let _ = progress_original_close(pump, &mut close_errors);
            guard.is_finished()
        });
        let advanced = progress_original_close(pump, &mut close_errors);
        let local_closed = pump.is_closed();
        let health = pump
            .take_close_unresolved()
            .expect("the genuine original job panic has a health observation");
        let repeated = pump.take_close_unresolved();
        root.owner.complete();
        root.business.release();
        drop(window);
        let retained = control.snapshot();
        let computational_failure = guard.failure_source().failure();
        let captured = health
            .cause
            .downcast_ref::<ConnectorBlockingIoError>()
            .expect("the health cause is the original protected job error")
            .clone();
        let owner_name = health.owner;
        let result = guard.profile_source().current();
        drop(guard);
        drop(health);
        let _ = pump;
        drop(component);
        // Fixture teardown is explicit protected retirement of its known
        // static payload, not production permission to finish an unknown T.
        drop(close_errors);
        drop(captured);
        until(|| control.snapshot().scopes.is_empty());
        control.close_admission();
        let shutdown = control.shutdown();
        assert!(
            advanced.is_some(),
            "after the first error handoff the real close call is Ok"
        );
        assert!(!local_closed);
        assert_eq!(owner_name, "split_assignment");
        assert!(repeated.is_none());
        assert!(matches!(result, SplitAssignmentProfileRead::Failed));
        assert!(
            computational_failure.is_none(),
            "the original health cause is not a computation verdict"
        );
        assert_eq!(retained.root_responsibilities, 1);
        assert_eq!(retained.result_windows.held_positions, [0, 0, 1, 0]);
        assert_eq!(
            (closes.load(Ordering::SeqCst), drops.load(Ordering::SeqCst)),
            (1, 1)
        );
        assert!(shutdown.is_ok());
        runtime
            .block_on(
                data_runtime.shutdown_connector_io_until(Instant::now() + Duration::from_secs(5)),
            )
            .unwrap();
    }

    struct EnumeratingGateSource {
        inner: ObservedSource,
        started: Option<mpsc::Sender<()>>,
        release: mpsc::Receiver<()>,
    }
    impl ConnectorSplitSource for EnumeratingGateSource {
        fn profile_snapshot(&self) -> SplitSourceProfile {
            self.inner.profile_snapshot()
        }
        fn next_batch(
            &mut self,
            _: usize,
            _: &ConnectorReadDynamicFilterSnapshot,
        ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
            assert!(
                std::thread::current()
                    .name()
                    .unwrap()
                    .starts_with("connector-io-")
            );
            self.started
                .take()
                .unwrap()
                .send(())
                .expect("enumeration entered");
            self.release
                .recv_timeout(Duration::from_secs(5))
                .expect("release actual enumeration");
            Ok(ConnectorSplitBatch::empty())
        }
        fn is_finished(&self) -> bool {
            false
        }
        fn close(&mut self) -> Result<(), ConnectorError> {
            self.inner.close()
        }
    }

    #[tokio::test]
    async fn split_spawn_refusal_returns_the_unstarted_source_for_original_assignment_close() {
        use crate::task_execution::blocking_io::tests::{admitted, until};
        use crate::wake::CountingWake;
        use novarocks_failure_types::FailureProjection;
        use novarocks_query::execution_error::QueryFailureReason;

        let mut runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
        let supervisor = runtime.connector_blocking_io().clone();
        supervisor
            .executor_for_test()
            .fail_next_thread_spawn_for_test(std::io::Error::from_raw_os_error(35));
        let (control, root, window) = admitted();
        let closes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let responsibility =
            ConnectorBlockingIoResponsibility::admit(&root.owner.scope(), &window.retain_alias())
                .unwrap();
        let mut source = owned_round_source(
            ObservedSource {
                closes: closes.clone(),
                drops: drops.clone(),
                started: None,
                release: None,
                panic_close: false,
                panic_profile: false,
            },
            responsibility,
            supervisor.clone(),
        );
        source.initial_wait_initialized = true;
        let tasks = BTreeMap::from([(
            source.scan,
            vec![AssignmentTarget {
                worker_index: 0,
                task_key: novarocks_cluster_types::UniqueId::new(17, 19),
            }],
        )]);
        let plan = RoundSplitAssignmentPlan::new(
            tasks,
            vec![source],
            TaskUpdateRetryPolicy::default(),
            Duration::ZERO,
            supervisor,
        );
        let identity = crate::task_execution::tests::split_component_chain_graph().root_identity();
        let mut component = None;
        let guard = SplitAssignmentSourceGuard::install(
            &mut component,
            identity.query_execution_id(),
            plan,
            Arc::new(NoCloseTaskUpdates),
            runtime.clone(),
            Arc::new(CountingWake::default()),
        )
        .unwrap();
        let pump = component.as_mut().unwrap();
        until(|| {
            pump.advance().unwrap();
            guard.is_finished()
        });
        let original = guard.failure_source().failure().unwrap();
        let typed = original.execution_failure().unwrap();
        assert_eq!(
            typed.fact(),
            QueryFailureReason::ExecutorThreadSpawnFailed.failure_fact()
        );
        assert!(pump.is_closed());
        assert!(pump.take_close_unresolved().is_none());
        assert_eq!(
            (closes.load(Ordering::SeqCst), drops.load(Ordering::SeqCst)),
            (1, 1)
        );
        drop(original);
        drop(guard);
        drop(component);
        root.owner.complete();
        root.business.release();
        drop(window);
        until(|| control.snapshot().scopes.is_empty());
        control.close_admission();
        assert!(control.shutdown().is_ok());
        runtime
            .shutdown_connector_io_until(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
    }

    #[test]
    fn closing_waits_for_the_original_enumeration_before_its_gated_source_close() {
        use crate::task_execution::blocking_io::tests::{admitted, until};
        use crate::wake::CountingWake;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let mut data_runtime = CoordinatorDataRuntime::new(runtime.handle().clone());
        let supervisor = data_runtime.connector_blocking_io().clone();
        let (control, root, window) = admitted();
        let closes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (enum_started, enum_entered) = mpsc::channel();
        let (enum_release, enum_released) = mpsc::channel();
        let (close_started, close_entered) = mpsc::channel();
        let (close_release, close_released) = mpsc::channel();
        let responsibility =
            ConnectorBlockingIoResponsibility::admit(&root.owner.scope(), &window.retain_alias())
                .unwrap();
        let mut source = owned_round_source(
            EnumeratingGateSource {
                inner: ObservedSource {
                    closes: Arc::clone(&closes),
                    drops: Arc::clone(&drops),
                    started: Some(close_started),
                    release: Some(close_released),
                    panic_close: false,
                    panic_profile: false,
                },
                started: Some(enum_started),
                release: enum_released,
            },
            responsibility,
            supervisor.clone(),
        );
        source.initial_wait_initialized = true;
        let scan = source.scan;
        let identity = crate::task_execution::tests::split_component_chain_graph().root_identity();
        let mut component = None;
        let tasks = BTreeMap::from([(
            scan,
            vec![AssignmentTarget {
                worker_index: 0,
                task_key: novarocks_cluster_types::UniqueId::new(17, 19),
            }],
        )]);
        let plan = RoundSplitAssignmentPlan::new(
            tasks,
            vec![source],
            TaskUpdateRetryPolicy::default(),
            Duration::ZERO,
            supervisor.clone(),
        );
        let guard = SplitAssignmentSourceGuard::install(
            &mut component,
            identity.query_execution_id(),
            plan,
            Arc::new(NoCloseTaskUpdates),
            data_runtime.clone(),
            Arc::new(CountingWake::default()),
        )
        .unwrap();
        let pump = component.as_mut().unwrap();
        let mut close_errors = None;
        let first_turn = pump.advance();
        let publish_turn = pump.advance();
        enum_entered
            .recv_timeout(Duration::from_secs(2))
            .expect("the original enumeration entered");
        guard.request_stop();
        let close_turn = progress_original_close(pump, &mut close_errors);
        root.owner.complete();
        root.business.release();
        drop(window);
        let waiting_enum = control.snapshot();
        let falsely_closed = pump.is_closed() || guard.is_finished();
        let prematurely_closed_source = closes.load(Ordering::SeqCst);
        let released_enum = enum_release.send(());
        // This loop advances only the closing turn; it cannot enumerate again.
        let stop = Instant::now() + Duration::from_secs(2);
        let mut saw_close = false;
        while Instant::now() < stop {
            let _ = progress_original_close(pump, &mut close_errors);
            if close_entered.try_recv().is_ok() {
                saw_close = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        let waiting_close = control.snapshot();
        let closed_before_release = pump.is_closed() || guard.is_finished();
        let released_close = close_release.send(());
        until(|| {
            // None retains the actual error, never pretends this poll succeeded.
            let _ = progress_original_close(pump, &mut close_errors);
            guard.is_finished()
        });
        let joined = progress_original_close(pump, &mut close_errors);
        let closed = pump.is_closed();
        let outcome = guard.profile_source().current();
        drop(guard);
        let _ = pump;
        drop(component);
        until(|| control.snapshot().scopes.is_empty());
        control.close_admission();
        let shutdown = control.shutdown();
        assert!(first_turn.is_ok() && publish_turn.is_ok());
        assert!(
            close_turn.is_some(),
            "held enumeration has no close error yet"
        );
        assert!(
            joined.is_some(),
            "the original returned close call is actually Ok"
        );
        assert!(
            close_errors.is_none(),
            "gated successful close produces no hidden error"
        );
        assert!(released_enum.is_ok() && released_close.is_ok());
        assert!(!falsely_closed && !closed_before_release);
        assert_eq!(prematurely_closed_source, 0);
        assert!(saw_close && closed && matches!(outcome, SplitAssignmentProfileRead::Available(_)));
        assert_eq!(waiting_enum.root_responsibilities, 1);
        assert_eq!(waiting_close.root_responsibilities, 1);
        assert_eq!(waiting_close.result_windows.held_positions, [0, 0, 1, 0]);
        assert_eq!(
            (closes.load(Ordering::SeqCst), drops.load(Ordering::SeqCst)),
            (1, 1)
        );
        assert!(shutdown.is_ok());
        runtime
            .block_on(
                data_runtime.shutdown_connector_io_until(Instant::now() + Duration::from_secs(5)),
            )
            .unwrap();
    }
}

pub(crate) mod executor;
#[cfg(test)]
pub(crate) use executor::SplitAssignmentProfileRead;
