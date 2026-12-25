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
use novarocks_query::{
    api::StatementBackendHealthFailure,
    cpu::{ElasticPublishRefusal, ExecutorJobFailure},
};
use novarocks_rpc_codec::lifecycle::QueryExecutionId;

use crate::query_execution::artifact::FragmentId;
use crate::query_execution::artifact::{PreparedDistributedQuery, ValidatedFragmentSchedule};
use crate::query_execution::attempt_initialization::{
    DeferredRoundSplitSource, DeferredSourceProgress, ScopePresence,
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
    ConnectorIoJob, ConnectorOperationJob as ConnectorBlockingIoJob, ConnectorSourceCloseResult,
};
use crate::task_execution::error::TaskExecutionError;
#[cfg(test)]
use crate::task_execution::pump_health::PumpCloseUnresolved;
use crate::wake::StatusIntakeWake;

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
            access,
        })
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
/// scans. The Ready owner calls start_close if staging or Start fails;
/// dropping the plan is neither cleanup dispatch nor a successful exit proof.
pub(crate) struct RoundSplitAssignmentPlan {
    targets: BTreeMap<ScanNodeKey, Vec<AssignmentTarget>>,
    sources: Vec<RoundSplitSource>,
    initial_dynamic_filter_wait_cap: std::time::Duration,
    blocking_io: ConnectorBlockingIoSupervisor,
    deferred: BTreeMap<ScanNodeKey, DeferredSourceSlot>,
    closing_deferred: DeferredSources,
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

    pub(crate) fn take_sources(&mut self) -> (Vec<RoundSplitSource>, DeferredSources) {
        (
            std::mem::take(&mut self.sources),
            std::mem::take(&mut self.deferred),
        )
    }

    pub(crate) fn start_close(&mut self) -> Result<Option<SourceCloseJob>, ElasticPublishRefusal> {
        start_source_close(&self.blocking_io, &mut self.sources, &mut self.deferred)
    }
}

impl Drop for OpenRoundSplitSources {
    fn drop(&mut self) {
        // Only start_close retires sources.
        // A dropped invalid owner cannot publish detached cleanup work.
    }
}

/// Everything closing a set of opened sources can report. The first
/// Connector error is the reason; a panic is reported when there is none.
pub(crate) struct SourceCloseReport {
    error: Option<Arc<ConnectorError>>,
    panic: Option<ExecutorJobFailure>,
}

impl SourceCloseReport {
    pub(crate) fn of(close: impl FnOnce(&ConnectorSourceCloseResult<'_>)) -> Self {
        let (error, panic) = (Mutex::default(), Mutex::default());
        close(&ConnectorSourceCloseResult::new(&error, &panic));
        Self {
            error: error.into_inner().unwrap_or_else(|e| e.into_inner()),
            panic: panic.into_inner().unwrap_or_else(|e| e.into_inner()),
        }
    }
}

pub(crate) type SourceCloseJob = ConnectorIoJob<SourceCloseReport>;

fn start_source_close(
    blocking_io: &ConnectorBlockingIoSupervisor,
    sources: &mut Vec<RoundSplitSource>,
    deferred: &mut DeferredSources,
) -> Result<Option<SourceCloseJob>, ElasticPublishRefusal> {
    if sources.is_empty() && deferred.is_empty() {
        return Ok(None);
    }
    let mut input = Some((std::mem::take(sources), std::mem::take(deferred)));
    let started = blocking_io.start(&mut input, |(mut sources, deferred)| {
        SourceCloseReport::of(|report| {
            for source in &mut sources {
                if let Err(error) = source.source.retire_in(report) {
                    report.record_error(error);
                }
            }
            drop((sources, deferred));
        })
    });
    if let Some(refused) = input {
        (*sources, *deferred) = refused;
    }
    started.map(Some)
}

/// The close of sources whose execution never started. The caller may drop
/// its wait and come back; the same job is still running then.
#[derive(Default)]
pub(crate) struct SourceClosing {
    job: Option<SourceCloseJob>,
    failure: Option<StatementBackendHealthFailure>,
}

impl SourceClosing {
    pub(crate) const fn is_running(&self) -> bool {
        self.job.is_some()
    }

    pub(crate) async fn run(
        &mut self,
        start: impl FnOnce() -> Result<Option<SourceCloseJob>, ElasticPublishRefusal>,
    ) -> Result<(), StatementBackendHealthFailure> {
        if let Some(failure) = &self.failure {
            return Err(failure.clone());
        }
        const WORKER: &str = "attempt source-close worker failed before a proven exit";
        if self.job.is_none() {
            self.job = start().map_err(|error| {
                StatementBackendHealthFailure::actual_exit_unproven(WORKER, Arc::new(error))
            })?;
        }
        let Some(job) = &mut self.job else {
            return Ok(());
        };
        let outcome = job.finish().await;
        self.job = None;
        let failure = match outcome {
            Ok(SourceCloseReport {
                error: Some(error), ..
            }) => StatementBackendHealthFailure::actual_exit_unproven(
                "attempt source-close returned an original connector failure",
                error,
            ),
            Ok(SourceCloseReport {
                panic: Some(panic), ..
            })
            | Err(panic) => {
                StatementBackendHealthFailure::actual_exit_unproven(WORKER, Arc::new(panic))
            }
            Ok(_) => return Ok(()),
        };
        self.failure = Some(failure.clone());
        Err(failure)
    }
}

impl RoundSplitAssignmentPlan {
    pub(crate) fn has_sources(&self) -> bool {
        !self.sources.is_empty() || !self.deferred.is_empty()
    }

    /// Everything but the delivery transport.
    ///
    /// The admitted executor binds delivery after the task graph is frozen.
    /// Sources open before the attempt seals its credentials, while the task
    /// graph requires the later encoder output.
    pub(crate) fn new(
        targets: BTreeMap<ScanNodeKey, Vec<AssignmentTarget>>,
        sources: Vec<RoundSplitSource>,
        initial_dynamic_filter_wait_cap: std::time::Duration,
        blocking_io: ConnectorBlockingIoSupervisor,
    ) -> Self {
        Self {
            targets,
            sources,
            initial_dynamic_filter_wait_cap,
            blocking_io,
            deferred: BTreeMap::new(),
            closing_deferred: BTreeMap::new(),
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

    pub(crate) fn start_close(&mut self) -> Result<Option<SourceCloseJob>, ElasticPublishRefusal> {
        // A refused thread leaves the unopened sources where a retry finds them.
        self.closing_deferred.extend(
            std::mem::take(&mut self.deferred)
                .into_iter()
                .map(|(scan, slot)| (scan, slot.source)),
        );
        start_source_close(
            &self.blocking_io,
            &mut self.sources,
            &mut self.closing_deferred,
        )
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
        // Only start_close retires sources.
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
    if let Some(Err(error)) = unused {
        tracing::warn!(error = %error, "split source operation failed after the round stopped");
    }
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
                Some((scan, Ok(ScopePresence::Empty))) => {
                    self.retire_deferred(scan);
                    if let Err(error) = self.assignment.as_mut().unwrap().deliver_empty_scope(scan)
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
            let mut worker_failure = None;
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
                    if result.batch.is_err()
                        && let Some(primary) = job.source_close_failure()
                    {
                        self.unresolved
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .connector_close = Some(primary);
                    }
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
                    worker_failure = Some(error);
                    if withdrawn {
                        drop(self.enumeration.take());
                    }
                    // Published failures retain their original job and input.
                    changed += 1;
                }
            }
            if !self.enumeration_in_flight {
                if self.closing || self.stop.is_stopped() {
                    self.start_close(None);
                } else if let Some(result) = self
                    .enumeration_result
                    .take_if(|result| result.batch.is_err())
                {
                    // A caught callback panic may produce both the original
                    // scan failure and a worker fault. Restore its owner and
                    // report the scan cause first, retaining worker health.
                    let failure = self
                        .assignment
                        .as_mut()
                        .expect("the original split assignment")
                        .adopt_enumeration(result)
                        .expect_err("failed source operation");
                    self.start_close(Some(failure));
                } else if let Some(error) = worker_failure {
                    self.start_close(Some(SplitAssignmentSchedulerError::Executor(
                        novarocks_failure_types::SharedFailureCause::new(error),
                    )));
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
                            observation.connector_close.get_or_insert(primary);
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
                        if unresolved.connector_close.is_none() {
                            unresolved.connector_close = primary;
                        }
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
        // An outstanding Connector call does not own the delivery lane, and
        // accepted progress is applied even with nothing left to deliver. It can
        // free window space or show that no target needs a source any more.
        let assignment = self.assignment.as_mut().expect("live assignment");
        match assignment.drive_delivery() {
            Ok(true) => return Ok(1),
            Ok(false) => {}
            Err(error) => {
                self.start_close(Some(error));
                return Ok(1);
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
            sources,
            plan.initial_dynamic_filter_wait_cap,
        );
        for deferred in deferred.values() {
            assignment.install_deferred_encoder(deferred.source.scan(), deferred.source.encoder());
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
pub(crate) use tests::failure_observation_plan_with_close;

#[cfg(test)]
mod tests;

pub(crate) mod executor;
#[cfg(test)]
pub(crate) use executor::SplitAssignmentProfileRead;
