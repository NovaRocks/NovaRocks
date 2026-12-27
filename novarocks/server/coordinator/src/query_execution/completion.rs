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

//! Request/result pairing for one admitted distributed query.
//!
//! The application can submit the request once and then consume its paired
//! completion. It cannot construct a replacement completion for a different
//! query intent or rehydrate planning inputs after admission.

use crate::query_execution::lifecycle_plan::{
    AttemptCredentialLeaseCollector, AttemptTerminalCredentialResolver, QueryCredentialLeases,
};
use novarocks_connector_api::connector::{ConnectorRequestContext, ConnectorRequestScope};
use novarocks_execution_types::QueryExecutionId;
#[cfg(test)]
use novarocks_execution_types::{AttemptId, QueryId};
use std::sync::Arc;

/// FE-local identity for one distributed attempt.
///
/// The QA process owner reserves the actual identity; `from_reserved` binds
/// this first-attempt credential custody to that same move-only reservation.
/// Credential collection and terminal material remain Coordinator-owned.
pub struct QueryAttemptReservation {
    credential_collector: Arc<AttemptCredentialLeaseCollector>,
    request_scope: ConnectorRequestScope,
    #[cfg(novarocks_dev_controls)]
    test_nomination:
        std::sync::OnceLock<Arc<novarocks_dev_controls::target_binding::StatementWorkNomination>>,
}

impl QueryAttemptReservation {
    #[cfg(test)]
    pub(crate) fn retry(
        query_id: QueryId,
        attempt: u32,
    ) -> Result<Self, crate::query_execution::contract::DistributedQueryError> {
        Self::for_round(query_id, attempt)
    }

    #[cfg(test)]
    fn for_round(
        query_id: QueryId,
        attempt: u32,
    ) -> Result<Self, crate::query_execution::contract::DistributedQueryError> {
        let execution_id = QueryExecutionId::new(
            query_id,
            AttemptId::new(u64::from(attempt)).map_err(|error| {
                crate::query_execution::contract::DistributedQueryError::new(
                    crate::query_execution::contract::DistributedQueryErrorKind::ContractViolation,
                    error.to_string(),
                )
            })?,
        )
        .map_err(|error| {
            crate::query_execution::contract::DistributedQueryError::new(
                crate::query_execution::contract::DistributedQueryErrorKind::ContractViolation,
                error.to_string(),
            )
        })?;
        Ok(Self::for_execution(execution_id))
    }

    /// Retains the exact initial identity allocated by the QA process owner.
    /// The original move-only token still has to pass QA's issuer check at start.
    pub(super) fn from_reserved(
        reserved: &novarocks_query::api::ReservedExecutionIdentity,
    ) -> Result<Self, crate::query_execution::contract::DistributedQueryError> {
        let execution_id = reserved.execution();
        if execution_id.attempt_id().get() != 1 {
            return Err(
                crate::query_execution::contract::DistributedQueryError::new(
                    crate::query_execution::contract::DistributedQueryErrorKind::ContractViolation,
                    "initial computation reservation must name the original first attempt",
                ),
            );
        }
        Ok(Self::for_execution(execution_id))
    }

    fn for_execution(execution_id: QueryExecutionId) -> Self {
        Self {
            credential_collector: AttemptCredentialLeaseCollector::new(execution_id),
            request_scope: ConnectorRequestScope::new(),
            #[cfg(novarocks_dev_controls)]
            test_nomination: std::sync::OnceLock::new(),
        }
    }

    pub(super) fn terminal_storage_resolver(&self) -> Arc<AttemptTerminalCredentialResolver> {
        self.credential_collector.terminal_storage_resolver()
    }

    pub(super) fn seal_for_terminal(
        &self,
    ) -> Result<(), crate::query_execution::contract::DistributedQueryError> {
        self.credential_collector.seal_for_terminal().map(|_| ())
    }

    pub(crate) fn credential_lease_sink(
        &self,
    ) -> Arc<dyn novarocks_connector_api::connector::ConnectorVendedCredentialLeaseSink> {
        self.credential_collector.sink()
    }

    pub(crate) fn credential_storage_resolver(
        &self,
    ) -> Arc<dyn novarocks_connector_api::connector::ConnectorStorageResolver> {
        self.credential_collector.storage_resolver()
    }

    /// Bind one application request context to this exact candidate attempt.
    /// The sidecar is local-only and fresh for every retry, while the lease
    /// collector remains the sole owner of response-local secret material.
    pub(crate) fn connector_request_context(
        &self,
        context: ConnectorRequestContext,
        #[cfg(novarocks_dev_controls)] nomination: Option<
            &Arc<novarocks_dev_controls::target_binding::StatementWorkNomination>,
        >,
    ) -> Result<ConnectorRequestContext, String> {
        let context = context
            .with_request_scope(self.request_scope.clone())
            .with_storage_resolver(self.credential_storage_resolver())
            .with_vended_credential_lease_sink(self.credential_lease_sink());
        #[cfg(novarocks_dev_controls)]
        if let Some(nomination) = nomination {
            nomination.validate().map_err(|error| error.to_string())?;
            if let Err(candidate) = self.test_nomination.set(nomination.clone())
                && self.test_nomination.get() != Some(&candidate)
            {
                return Err("attempt reservation already names another statement".into());
            }
            let installed =
                context.request_scope_extension_or_insert_with(|| nomination.as_ref().clone());
            if installed != *nomination {
                return Err("attempt scope has a foreign statement nomination".into());
            }
        }
        Ok(context)
    }

    pub(crate) fn has_collected_credential_leases(&self) -> bool {
        self.credential_collector.has_collected_leases()
    }

    /// The initializer borrows its original reservation through the one-shot
    /// drain. The reservation continues to anchor terminal material.
    pub(crate) fn drain_credential_leases(
        &self,
    ) -> Result<QueryCredentialLeases, crate::query_execution::contract::DistributedQueryError>
    {
        self.credential_collector.drain_credential_leases()
    }
}

impl Drop for QueryAttemptReservation {
    fn drop(&mut self) {
        // Abandonment closes collection/transfer rights. It does not
        // prove any asynchronous initializer or external operation has exited.
        // An explicit terminal owner observes validation errors before Drop.
        let _ = self.seal_for_terminal();
    }
}

pub enum PreparedQueryOperation {
    /// Plain read query owned by Query Application. The carrier retains the
    /// frozen logical description and the reusable attempt template;
    /// it cannot be downgraded to one legacy coordinator round.
    LogicalRead(PreparedLogicalRead),
}

/// Move-only plain SELECT handoff into the Query Application runtime.
///
/// The three fields originate in one semantic/finalization. Keeping
/// them private prevents callers from pairing an immutable description with a
/// different attempt template or resolved option set.
pub struct PreparedLogicalRead {
    description: novarocks_query::preparation::FrozenExecutionDescription,
    attempt_template: crate::query_execution::artifact::PreparedDistributedAttemptTemplate,
    options: Arc<crate::query_execution::contract::ResolvedQueryOptions>,
}

impl PreparedLogicalRead {
    pub(crate) fn new(
        description: novarocks_query::preparation::FrozenExecutionDescription,
        attempt_template: crate::query_execution::artifact::PreparedDistributedAttemptTemplate,
        options: Arc<crate::query_execution::contract::ResolvedQueryOptions>,
    ) -> Self {
        Self {
            description,
            attempt_template,
            options,
        }
    }

    pub(crate) fn validate_read_start(&self) -> Result<(), &'static str> {
        use novarocks_coordination_types::ExecutionEffect;
        use novarocks_query::preparation::ExecutionFinishBoundary;
        if self.description.finish_boundary() != ExecutionFinishBoundary::ClientEof
            || self.description.effect() != ExecutionEffect::None
            || !self
                .description
                .matches_plan_seal(self.attempt_template.manifest_template().plan())
        {
            return Err("ordinary Read has a foreign output, recovery, or plan seal");
        }
        Ok(())
    }
    pub(crate) fn row_carrier(
        &self,
    ) -> Result<novarocks_coordination::delivery::ResultRowCarrier, String> {
        self.description.row_carrier()
    }

    pub(super) fn into_parts(
        self,
    ) -> (
        novarocks_query::preparation::FrozenExecutionDescription,
        crate::query_execution::artifact::PreparedDistributedAttemptTemplate,
        Arc<crate::query_execution::contract::ResolvedQueryOptions>,
    ) {
        (self.description, self.attempt_template, self.options)
    }
}

/// Core-owned completion formatter paired with a distributed request.
pub struct PreparedQueryCompletion {
    formatter: PreparedQueryFormatter,
}

enum PreparedQueryFormatter {
    Profile(PreparedProfileFormatter),
}

struct PreparedProfileFormatter {
    plan: ProfilePlan,
    control: novarocks_sql::compiler::SqlCompileControl,
    planning_elapsed: std::time::Duration,
    execution_started_at: std::time::Instant,
}

enum ProfilePlan {
    Completed {
        level: novarocks_sql::compiler::ExplainLevel,
        plan: std::sync::Arc<novarocks_physical_plan::PhysicalPlan>,
        annotations: std::sync::Arc<[novarocks_sql::compiler::SqlDisplayAnnotation]>,
    },
}

impl PreparedQueryCompletion {
    pub(crate) fn completed_profile(
        level: novarocks_sql::compiler::ExplainLevel,
        plan: std::sync::Arc<novarocks_physical_plan::PhysicalPlan>,
        annotations: std::sync::Arc<[novarocks_sql::compiler::SqlDisplayAnnotation]>,
        planning_elapsed: std::time::Duration,
        execution_started_at: std::time::Instant,
        control: novarocks_sql::compiler::SqlCompileControl,
    ) -> Self {
        Self {
            formatter: PreparedQueryFormatter::Profile(PreparedProfileFormatter {
                plan: ProfilePlan::Completed {
                    level,
                    plan,
                    annotations,
                },
                control,
                planning_elapsed,
                execution_started_at,
            }),
        }
    }
}

fn render_profile_result(
    formatter: PreparedProfileFormatter,
    output_rows: u64,
    profiles: crate::query_execution::profile::ProfileTerminalBuilder,
    diagnostics: Vec<String>,
) -> Result<Vec<String>, String> {
    let (profiles, lane_inputs) = profiles.finish_analysis();
    let fragment_profiles = profiles.into_profiles();
    let per_fragment =
        crate::query_execution::profile::collect_per_fragment_profile_summaries(&fragment_profiles);
    let actuals = crate::query_execution::profile::collect_per_fragment_actuals(&fragment_profiles);
    let reported_runtime = fragment_profiles
        .iter()
        .any(|profile| profile.fragment_id().is_some() && profile.has_runtime_statistics());
    let fragment_profiles = fragment_profiles
        .into_iter()
        .map(crate::query_execution::profile::FragmentProfileTree::into_tree)
        .collect::<Vec<_>>();
    let profile_summary =
        crate::query_execution::profile::collect_distributed_profile_summary_from_profile_trees(
            &fragment_profiles,
        );
    let mut lines = Vec::new();
    lines.push(format!(
        "Planning: {} / Execution: {} / Rows: {}",
        format_explain_analyze_duration(formatter.planning_elapsed),
        format_explain_analyze_duration(formatter.execution_started_at.elapsed()),
        output_rows
    ));
    if reported_runtime || diagnostics.is_empty() {
        lines.push(format_distributed_profile_summary(&profile_summary));
    }
    lines.extend(diagnostics);
    if let Some(apply) =
        crate::query_execution::profile::collect_worker_runtime_filter_apply_from_profile_trees(
            &fragment_profiles,
        )
    {
        lines.push(apply.to_string());
    }
    if let Some(apply) =
        crate::query_execution::profile::collect_scan_conjunct_apply_from_profile_trees(
            &fragment_profiles,
        )
    {
        lines.push(apply.to_string());
    }
    for (names, label) in [
        (
            ICEBERG_RUNTIME_FILE_PRUNING_COUNTER_NAMES,
            "ProfileCounters",
        ),
        (CONNECTOR_FILE_COUNTER_NAMES, "ConnectorFileMetrics"),
        (CONNECTOR_COUNTER_NAMES, "ConnectorMetrics"),
        (
            COORDINATOR_SPLIT_ASSIGNMENT_COUNTER_NAMES,
            "CoordinatorSplitAssignmentMetrics",
        ),
    ] {
        if let Some(counters) =
            crate::query_execution::profile::format_counter_sums_from_profile_trees(
                &fragment_profiles,
                names,
                label,
            )
        {
            lines.push(counters);
        }
    }
    lines.extend(
        crate::query_execution::profile::format_join_key_work_from_profile_trees(
            &fragment_profiles,
        ),
    );
    lines.extend(
        crate::query_execution::profile::format_exchange_output_from_profile_trees(
            &fragment_profiles,
        ),
    );
    lines.extend(match formatter.plan {
        ProfilePlan::Completed {
            level,
            plan,
            annotations,
        } => render_completed_profile(
            level,
            &plan,
            &annotations,
            &actuals,
            &lane_inputs,
            &per_fragment,
            &formatter.control,
        )?,
    });
    Ok(lines)
}

impl PreparedQueryCompletion {
    /// Render the accepted computation with its independent, exact
    /// diagnostic snapshot. A missing diagnostic is not a missing Ready cut.
    pub(crate) fn complete_profile_observation(
        self,
        ready: &crate::query_execution::internal_consumer::profile::ReadyProfileComputation,
        observation: Result<
            &crate::task_execution::profile_diagnostics::ProfileDiagnosticSnapshot,
            crate::query_execution::internal_consumer::profile::ProfileSnapshotMissing,
        >,
    ) -> Result<Vec<String>, String> {
        let PreparedQueryFormatter::Profile(formatter) = self.formatter;
        let ProfilePlan::Completed { plan, .. } = &formatter.plan;
        let mut profiles = crate::query_execution::profile::ProfileTerminalBuilder::new();
        let mut diagnostics = Vec::new();
        match observation {
            Ok(snapshot) => {
                if snapshot.ready != ready.ready_token()
                    || !snapshot
                        .tasks
                        .iter()
                        .map(|(task, _)| *task)
                        .eq(ready.expected_tasks().iter().copied())
                    || snapshot.fragments.len() != snapshot.tasks.len()
                    || !snapshot
                        .fragments
                        .iter()
                        .map(|(task, _)| *task)
                        .eq(snapshot.tasks.iter().map(|(task, _)| *task))
                {
                    return Err(
                        "EXPLAIN ANALYZE diagnostics do not match the accepted computation"
                            .to_string(),
                    );
                }
                if !snapshot.complete() {
                    diagnostics.push(format!("Diagnostics: {:?}; complete=false", snapshot.closure));
                }
                for ((task, fact), (_, fragment)) in
                    snapshot.tasks.iter().zip(snapshot.fragments.iter())
                {
                    let fragment = novarocks_physical_plan::FragmentId::new(*fragment);
                    if !plan.fragments().contains_key(&fragment) {
                        return Err("EXPLAIN ANALYZE diagnostic Task names an absent plan fragment".to_string());
                    }
                    apply_profile_task(*task, fragment, fact, &mut profiles, &mut diagnostics)?;
                }
                if !snapshot.runtime_filters.is_complete() {
                    diagnostics.push("RuntimeFilter diagnostics unavailable: node execution contributions incomplete".to_string());
                }
                for (process, telemetry) in snapshot.runtime_filters.contributions() {
                    if matches!(telemetry, novarocks_coordination::diagnostics::rollup::RuntimeFilterParticipantTerminalTelemetryValue::Unavailable(_)) {
                        diagnostics.push(format!("RuntimeFilter diagnostics unavailable: worker={process}"));
                    }
                    profiles.apply_runtime_filter_contribution(ready.ready_token().root().query_execution_id(), *process, telemetry)
                        .map_err(|error| error.to_string())?;
                }
                match snapshot.split {
                    crate::task_execution::profile_diagnostics::ProfileSplitDiagnostic::Available(profile) => profiles.apply_split_assignment_profile(profile),
                    crate::task_execution::profile_diagnostics::ProfileSplitDiagnostic::Missing(reason) => diagnostics.push(format!("CoordinatorSplitAssignment diagnostics unavailable: {reason:?}")),
                }
            }
            Err(crate::query_execution::internal_consumer::profile::ProfileSnapshotMissing::ForeignComputationCut) => {
                return Err("EXPLAIN ANALYZE diagnostic observer has a foreign computation cut".to_string());
            }
            Err(reason) => diagnostics.push(format!("Diagnostics unavailable: {reason:?}")),
        }
        render_profile_result(formatter, ready.output_rows(), profiles, diagnostics)
    }
}

fn apply_profile_task(
    task: novarocks_execution_types::TaskIdentity,
    fragment: novarocks_physical_plan::FragmentId,
    fact: &crate::task_execution::profile_diagnostics::ProfileTaskDiagnostic,
    profiles: &mut crate::query_execution::profile::ProfileTerminalBuilder,
    diagnostics: &mut Vec<String>,
) -> Result<(), String> {
    use crate::task_execution::profile_diagnostics::ProfileTaskDiagnostic;
    match fact {
        ProfileTaskDiagnostic::Available(info) => {
            if info.key().identity() != task {
                return Err("EXPLAIN ANALYZE final info has a foreign Task identity".to_string());
            }
            profiles
                .apply_task_operator_stats(info, fragment)
                .map_err(|error| error.to_string())?;
            if info.operator_stats_truncated() {
                diagnostics.push(format!(
                    "Operator statistics truncated: stage={} task={}",
                    task.stage_id(),
                    task.task_id()
                ));
            }
        }
        ProfileTaskDiagnostic::Missing(reason) => {
            profiles.apply_missing_task_information(task, fragment);
            diagnostics.push(format!(
                "Diagnostics missing: stage={} task={}; reason={reason:?}",
                task.stage_id(),
                task.task_id()
            ));
        }
    }
    Ok(())
}

fn render_completed_profile(
    level: novarocks_sql::compiler::ExplainLevel,
    plan: &novarocks_physical_plan::PhysicalPlan,
    annotations: &[novarocks_sql::compiler::SqlDisplayAnnotation],
    actuals: &std::collections::HashMap<
        novarocks_physical_plan::FragmentId,
        std::collections::HashMap<i32, crate::query_execution::profile::ActualMetrics>,
    >,
    lane_inputs: &crate::query_execution::profile::LaneInputsByNode,
    per_fragment: &std::collections::HashMap<
        novarocks_physical_plan::FragmentId,
        crate::query_execution::profile::DistributedProfileSummary,
    >,
    control: &novarocks_sql::compiler::SqlCompileControl,
) -> Result<Vec<String>, String> {
    use novarocks_sql::compiler::{
        SqlCompletedExplainProfile, SqlExplainFragmentMetrics, SqlExplainNodeKey,
        SqlExplainObservation, SqlExplainOperatorMetrics, SqlExplainUnavailableReason,
    };

    let operators = plan
        .fragments()
        .iter()
        .flat_map(|(fragment_id, fragment)| {
            fragment.nodes().keys().map(move |node_id| {
                let wire_id = i32::try_from(node_id.get()).map_err(|_| {
                    "completed EXPLAIN ANALYZE node ID exceeds execution profile range".to_string()
                })?;
                let observation = actuals
                    .get(fragment_id)
                    .and_then(|nodes| nodes.get(&wire_id))
                    .map_or(
                        SqlExplainObservation::Unavailable(
                            SqlExplainUnavailableReason::RuntimeDidNotReport,
                        ),
                        |metrics| {
                            SqlExplainObservation::Available(
                                SqlExplainOperatorMetrics::new(
                                    metrics.reported_output_rows(),
                                    metrics.total_time_ns,
                                    metrics.peak_mem_bytes,
                                )
                                .with_lane_inputs(
                                    lane_inputs
                                        .get(&(*fragment_id, wire_id))
                                        .cloned()
                                        .unwrap_or_default(),
                                )
                                .with_time_range(
                                    metrics.total_time_min_ns,
                                    metrics.total_time_max_ns,
                                )
                                .with_hash_join_times(
                                    metrics.build_ht_ns,
                                    metrics.search_ns,
                                    metrics.out_build_ns,
                                    metrics.out_probe_ns,
                                )
                                .with_dictionary_counts(
                                    metrics.dict_input_rows,
                                    metrics.dict_input_columns,
                                    metrics.dict_kept_rows,
                                    metrics.dict_kept_columns,
                                    metrics.dict_hydrated_rows,
                                    metrics.dict_hydrated_columns,
                                    metrics.dict_unsupported_columns,
                                ),
                            )
                        },
                    );
                Ok((SqlExplainNodeKey::new(*fragment_id, *node_id), observation))
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    let fragments = plan
        .fragments()
        .keys()
        .map(|fragment_id| {
            let observation = per_fragment.get(fragment_id).map_or(
                SqlExplainObservation::Unavailable(
                    SqlExplainUnavailableReason::RuntimeDidNotReport,
                ),
                |summary| {
                    SqlExplainObservation::Available(
                        SqlExplainFragmentMetrics::new(
                            summary.operator_active_time_ns,
                            summary.driver_blocked_time_ns,
                        )
                        .with_wait_times(
                            summary.dependency_wait_time_ns,
                            summary.exchange_wait_time_ns,
                            summary.network_time_ns,
                            summary.scan_io_time_ns,
                        ),
                    )
                },
            );
            (*fragment_id, observation)
        })
        .collect::<Vec<_>>();
    let profile = SqlCompletedExplainProfile::try_new(plan.version(), operators, fragments)
        .map_err(|error| error.to_string())?;
    novarocks_sql::compiler::render_completed_plan(
        plan,
        annotations,
        level,
        Some(&profile),
        novarocks_sql::compiler::ExplainRenderBudget::default(),
        control,
    )
    .map_err(|error| error.to_string())
}

const ICEBERG_RUNTIME_FILE_PRUNING_COUNTER_NAMES: &[&str] = &[
    "IcebergRuntimeFilePruning/FilesTotal",
    "IcebergRuntimeFilePruning/FilesSelected",
    "IcebergRuntimeFilePruning/FilesPruned",
    "IcebergRuntimeFilePruning/Predicates",
    "IcebergRuntimeFilePruning/Unsupported",
    "IcebergRuntimeFilePruning/Unavailable",
];
const CONNECTOR_FILE_COUNTER_NAMES: &[&str] = &[
    "ConnectorFileCacheHits",
    "ConnectorFileCacheMisses",
    "ConnectorFileRowGroupsRead",
    "ConnectorFileRowGroupsPruned",
    "ConnectorUnitReadersOpened",
    "ConnectorFilePageIndexAttempts",
    "ConnectorFilePageIndexFallbacks",
    "ConnectorFilePageIndexRowsConsidered",
    "ConnectorFilePageIndexRowsPruned",
];
const CONNECTOR_COUNTER_NAMES: &[&str] = &["ConnectorPageSourcesOpened", "ConnectorSplitsRead"];
const COORDINATOR_SPLIT_ASSIGNMENT_COUNTER_NAMES: &[&str] = &[
    "ConnectorManifestsSelected",
    "ConnectorManifestsPrunedByStaticPredicate",
    "ConnectorManifestsPrunedByDynamicFilter",
    "ConnectorFilesConsidered",
    "ConnectorWholeFilesPruned",
    "ConnectorFilesExpanded",
    "ConnectorSplitsEmitted",
];

fn format_distributed_profile_summary(
    summary: &crate::query_execution::profile::DistributedProfileSummary,
) -> String {
    format!(
        "Profile: tasks={} task_wall_max={} task_wall_sum={} driver_total={} driver_blocked={} source_wait={} sink_wait={} dependency_wait={} operator_active={} exchange_wait={} exchange_process={} network={} scan_io={}",
        summary.task_count,
        format_explain_analyze_duration_ns(summary.task_wall_max_ns),
        format_explain_analyze_duration_ns(summary.task_wall_sum_ns),
        format_explain_analyze_duration_ns(summary.driver_total_time_ns),
        format_explain_analyze_duration_ns(summary.driver_blocked_time_ns),
        format_explain_analyze_duration_ns(summary.source_wait_time_ns),
        format_explain_analyze_duration_ns(summary.sink_wait_time_ns),
        format_explain_analyze_duration_ns(summary.dependency_wait_time_ns),
        format_explain_analyze_duration_ns(summary.operator_active_time_ns),
        format_explain_analyze_duration_ns(summary.exchange_wait_time_ns),
        format_explain_analyze_duration_ns(summary.exchange_process_time_ns),
        format_explain_analyze_duration_ns(summary.network_time_ns),
        format_explain_analyze_duration_ns(summary.scan_io_time_ns)
    )
}

fn format_explain_analyze_duration_ns(ns: i64) -> String {
    format_explain_analyze_duration(std::time::Duration::from_nanos(ns.max(0) as u64))
}

fn format_explain_analyze_duration(duration: std::time::Duration) -> String {
    let ms = duration.as_secs_f64() * 1000.0;
    if ms < 1.0 {
        format!("{ms:.3}ms")
    } else if ms < 1000.0 {
        format!("{ms:.1}ms")
    } else {
        format!("{:.2}s", duration.as_secs_f64())
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn completed_profile_reports_empty_truncated_task_and_keeps_other_peaks() {
        use super::{
            PreparedProfileFormatter, ProfilePlan, apply_profile_task, render_profile_result,
        };
        use crate::query_execution::profile::ProfileTerminalBuilder;
        use crate::task_execution::profile_diagnostics::ProfileTaskDiagnostic;
        use novarocks_execution_types::{
            AttemptId, FinalTaskInfo, FinalTaskInfoKey, OperatorStats, QueryExecutionId, QueryId,
            SafeDetail, StageId, TaskId, TaskIdentity, TaskStopVersion,
        };
        use std::sync::Arc;

        let (plan, _session) = crate::query_execution::package_writes::tests::insert_values_plan();
        let (&fragment, definition) = plan.fragments().iter().next().unwrap();
        let node = i32::try_from(definition.nodes().keys().next().unwrap().get()).unwrap();
        let execution =
            QueryExecutionId::new(QueryId::new(31, 41), AttemptId::new(1).unwrap()).unwrap();
        let mut profiles = ProfileTerminalBuilder::new();
        let mut diagnostics = Vec::new();
        // A clipped counter set is distinct from loss of a whole operator.
        let measured = OperatorStats::new(node, SafeDetail::truncating("source"))
            .with_output_rows(2)
            .with_peak_memory_bytes(32)
            .with_counters_truncated();
        for (id, rows, truncated) in [(4, vec![measured], false), (5, vec![], true)] {
            let task = TaskIdentity::new(
                execution,
                StageId::new(7).unwrap(),
                TaskId::new(id).unwrap(),
                novarocks_cluster_types::testkit::worker_process_id(),
            );
            let key = FinalTaskInfoKey::new(task, TaskStopVersion::FIRST);
            let info = FinalTaskInfo::try_new(key, rows, truncated).unwrap();
            apply_profile_task(
                task,
                fragment,
                &ProfileTaskDiagnostic::Available(Arc::new(info)),
                &mut profiles,
                &mut diagnostics,
            )
            .unwrap();
        }
        let formatter = PreparedProfileFormatter {
            plan: ProfilePlan::Completed {
                level: novarocks_sql::compiler::ExplainLevel::Analyze { verbose: false },
                plan: Arc::new(plan),
                annotations: Arc::from([]),
            },
            control: novarocks_sql::compiler::SqlCompileControl::unbounded(),
            planning_elapsed: std::time::Duration::ZERO,
            execution_started_at: std::time::Instant::now(),
        };
        let text = render_profile_result(formatter, 2, profiles, diagnostics)
            .unwrap()
            .join("\n");
        assert!(
            text.contains("Operator statistics truncated: stage=7 task=5"),
            "{text}"
        );
        assert!(
            !text.contains("Operator statistics truncated: stage=7 task=4"),
            "{text}"
        );
        assert!(!text.contains("Diagnostics missing"), "{text}");
        assert!(text.contains("peak-mem=32B"), "{text}");
    }

    #[test]
    fn connector_file_summary_includes_cache_and_page_index_effect_counters() {
        assert_eq!(
            super::CONNECTOR_FILE_COUNTER_NAMES,
            [
                "ConnectorFileCacheHits",
                "ConnectorFileCacheMisses",
                "ConnectorFileRowGroupsRead",
                "ConnectorFileRowGroupsPruned",
                "ConnectorUnitReadersOpened",
                "ConnectorFilePageIndexAttempts",
                "ConnectorFilePageIndexFallbacks",
                "ConnectorFilePageIndexRowsConsidered",
                "ConnectorFilePageIndexRowsPruned",
            ]
        );
    }

    #[test]
    fn connector_summary_includes_carrier_counters() {
        assert_eq!(
            super::CONNECTOR_COUNTER_NAMES,
            ["ConnectorPageSourcesOpened", "ConnectorSplitsRead"]
        );
    }

    #[test]
    fn coordinator_split_assignment_summary_includes_dynamic_file_pruning_counters() {
        assert_eq!(
            super::COORDINATOR_SPLIT_ASSIGNMENT_COUNTER_NAMES,
            [
                "ConnectorManifestsSelected",
                "ConnectorManifestsPrunedByStaticPredicate",
                "ConnectorManifestsPrunedByDynamicFilter",
                "ConnectorFilesConsidered",
                "ConnectorWholeFilesPruned",
                "ConnectorFilesExpanded",
                "ConnectorSplitsEmitted",
            ]
        );
    }
}
