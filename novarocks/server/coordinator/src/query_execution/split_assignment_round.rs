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

//! Opening the split sources of an attempt, and closing them if it never runs.

use std::collections::BTreeMap;
use std::sync::Arc;

use novarocks_connector_types::ConnectorError;
use novarocks_query::{api::StatementBackendHealthFailure, cpu::ElasticPublishRefusal};

use crate::query_execution::attempt_initialization::DeferredRoundSplitSource;
use crate::query_execution::split_assignment::source::RetiredSource;
use crate::task_execution::blocking_io::{ConnectorBlockingIoSupervisor, ConnectorIoJob};
use novarocks_coordination::split::{AssignmentTarget, ScanNodeKey};
use novarocks_query::filter::feedback::RuntimeFilterFeedbackState;
use novarocks_query::preparation::artifact::FragmentId;
use novarocks_query::preparation::artifact::{PreparedDistributedQuery, ValidatedFragmentSchedule};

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
    dynamic_filters: FilterBindings,
    constraint: novarocks_connector_api::connector::read_stack::ConnectorReadConstraint,
    access: Arc<novarocks_query::preparation::attempt_access::ConnectorAttemptAccessEntry>,
}

impl RoundSplitSourceRecipe {
    #[cfg(test)]
    pub(crate) fn for_initializer_test(
        fragment_id: FragmentId,
        plan_node_id: i32,
        dynamic_filters: FilterBindings,
        access: Arc<novarocks_query::preparation::attempt_access::ConnectorAttemptAccessEntry>,
    ) -> Self {
        Self {
            fragment_id,
            plan_node_id,
            access,
            assignments: Vec::new(),
            dynamic_filters,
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

    pub(crate) fn dynamic_filters(&self) -> &FilterBindings {
        &self.dynamic_filters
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
        feedback: Arc<RuntimeFilterFeedbackState>,
        responsibility: ConnectorBlockingIoResponsibility,
    ) -> OwnedSource {
        OwnedSource::new(
            ScanNodeKey::new(self.fragment_id, self.plan_node_id),
            raw,
            capabilities.encoder(),
            feedback,
            self.dynamic_filters,
            Some(responsibility),
        )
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
    sources: Vec<OwnedSource>,
    initial_dynamic_filter_wait_cap: std::time::Duration,
    blocking_io: ConnectorBlockingIoSupervisor,
    deferred: DeferredSources,
}

pub(crate) type DeferredSources = BTreeMap<ScanNodeKey, Box<DeferredRoundSplitSource>>;

/// Sources opened while one round is still being assembled.
///
/// Any later scan or target-validation error drops this owner before a plan
/// exists. Its drop therefore schedules exact close work through protected
/// lifecycle work instead of relying on `Box` destruction to release a
/// Connector's enumeration state.
pub(crate) struct OpenRoundSplitSources {
    sources: Vec<OwnedSource>,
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

    pub(crate) fn push(&mut self, source: OwnedSource) {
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
            .map(OwnedSource::scan)
            .chain(self.deferred.keys().copied())
    }

    pub(crate) fn take_sources(&mut self) -> (Vec<OwnedSource>, DeferredSources) {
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

/// The first Connector error, or the first panic when there is none.
pub(crate) type SourceCloseReport = Option<SourceCloseCause>;

pub(crate) type SourceCloseJob = ConnectorIoJob<SourceCloseReport>;

fn close_all(sources: impl Iterator<Item = RetiredSource>) -> SourceCloseReport {
    let mut first = None;
    for source in sources {
        let Some(failure) = source.close().error else {
            continue;
        };
        if first.is_none()
            || matches!(
                (&first, &failure.cause),
                (
                    Some(SourceCloseCause::Panic(_)),
                    SourceCloseCause::Connector(_)
                )
            )
        {
            first = Some(failure.cause);
        }
    }
    first
}

fn start_source_close(
    blocking_io: &ConnectorBlockingIoSupervisor,
    sources: &mut Vec<OwnedSource>,
    deferred: &mut DeferredSources,
) -> Result<Option<SourceCloseJob>, ElasticPublishRefusal> {
    if sources.is_empty() && deferred.is_empty() {
        return Ok(None);
    }
    let mut input = Some((std::mem::take(sources), std::mem::take(deferred)));
    let started = blocking_io.start(&mut input, |(sources, deferred)| {
        let opened = sources.into_iter().map(RetiredSource::Opened);
        close_all(opened.chain(deferred.into_values().map(RetiredSource::Unopened)))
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
            Ok(Some(SourceCloseCause::Connector(error))) => {
                StatementBackendHealthFailure::actual_exit_unproven(
                    "attempt source-close returned an original connector failure",
                    Arc::new(error),
                )
            }
            Ok(Some(SourceCloseCause::Panic(panic))) | Err(panic) => {
                StatementBackendHealthFailure::actual_exit_unproven(WORKER, Arc::new(panic))
            }
            Ok(None) => return Ok(()),
        };
        self.failure = Some(failure.clone());
        Err(failure)
    }
}

impl RoundSplitAssignmentPlan {
    pub(crate) fn has_sources(&self) -> bool {
        !self.sources.is_empty() || !self.deferred.is_empty()
    }

    /// Sources open before the attempt seals its credentials, while the task
    /// graph requires the later encoder output.
    pub(crate) fn new(
        targets: BTreeMap<ScanNodeKey, Vec<AssignmentTarget>>,
        sources: Vec<OwnedSource>,
        initial_dynamic_filter_wait_cap: std::time::Duration,
        blocking_io: ConnectorBlockingIoSupervisor,
    ) -> Self {
        Self {
            targets,
            sources,
            initial_dynamic_filter_wait_cap,
            blocking_io,
            deferred: BTreeMap::new(),
        }
    }

    pub(crate) fn with_deferred_sources(mut self, sources: DeferredSources) -> Self {
        self.deferred = sources;
        self
    }

    pub(crate) fn take_sources(&mut self) -> (Vec<OwnedSource>, DeferredSources) {
        (
            std::mem::take(&mut self.sources),
            std::mem::take(&mut self.deferred),
        )
    }

    pub(crate) fn take_targets(&mut self) -> BTreeMap<ScanNodeKey, Vec<AssignmentTarget>> {
        std::mem::take(&mut self.targets)
    }

    pub(crate) const fn first_wait_cap(&self) -> std::time::Duration {
        self.initial_dynamic_filter_wait_cap
    }

    pub(crate) fn start_close(&mut self) -> Result<Option<SourceCloseJob>, ElasticPublishRefusal> {
        start_source_close(&self.blocking_io, &mut self.sources, &mut self.deferred)
    }
}

impl Drop for RoundSplitAssignmentPlan {
    fn drop(&mut self) {
        // Only start_close retires sources.
        // A dropped invalid owner cannot publish detached cleanup work.
    }
}

#[cfg(test)]
mod tests;

use novarocks_query::preparation::scan_source::{FilterBindings, OwnedSource, SourceCloseCause};

use novarocks_query::preparation::connector_io::ConnectorBlockingIoResponsibility;
