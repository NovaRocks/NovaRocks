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

pub use crate::logical_execution::PreparedLogicalRead;

pub enum PreparedQueryOperation {
    /// Plain read query owned by Query Application. The carrier retains the
    /// frozen logical description and the reusable attempt template;
    /// it cannot be downgraded to one legacy coordinator round.
    LogicalRead(PreparedLogicalRead),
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
    pub fn completed_profile(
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
    mut profiles: crate::completion::profile::ProfileTerminalBuilder,
    diagnostics: Vec<String>,
) -> Result<Vec<String>, String> {
    let scans = std::mem::take(&mut profiles.scans);
    let (profiles, node_inputs) = profiles.finish_analysis();
    let fragment_profiles = profiles.into_profiles();
    let ProfilePlan::Completed {
        level,
        plan,
        annotations,
    } = &formatter.plan;
    let rendered = render_completed_profile(
        *level,
        plan,
        annotations,
        &fragment_profiles,
        &node_inputs,
        scans,
        &formatter.control,
    )?;
    let reported_runtime = fragment_profiles
        .iter()
        .any(|profile| profile.fragment_id().is_some() && profile.has_runtime_statistics());
    let fragment_profiles = fragment_profiles
        .into_iter()
        .map(crate::completion::profile::FragmentProfileTree::into_tree)
        .collect::<Vec<_>>();
    let profile_summary =
        crate::completion::profile::collect_distributed_profile_summary_from_profile_trees(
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
        crate::completion::profile::collect_worker_runtime_filter_apply_from_profile_trees(
            &fragment_profiles,
        )
    {
        lines.push(apply.to_string());
    }
    if let Some(apply) = crate::completion::profile::collect_scan_conjunct_apply_from_profile_trees(
        &fragment_profiles,
    ) {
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
        if let Some(counters) = crate::completion::profile::format_counter_sums_from_profile_trees(
            &fragment_profiles,
            names,
            label,
        ) {
            lines.push(counters);
        }
    }
    lines.extend(
        crate::completion::profile::format_join_key_work_from_profile_trees(&fragment_profiles),
    );
    lines.extend(
        crate::completion::profile::format_scan_parallelism_from_profile_trees(&fragment_profiles),
    );
    lines.extend(
        crate::completion::profile::format_exchange_output_from_profile_trees(&fragment_profiles),
    );
    lines.extend(rendered);
    Ok(lines)
}

impl PreparedQueryCompletion {
    /// Render the accepted computation with its independent, exact
    /// diagnostic snapshot. A missing diagnostic is not a missing Ready cut.
    pub fn complete_profile_observation(
        self,
        ready: &crate::preparation::profile::ReadyProfileComputation,
        observation: Result<
            &novarocks_coordination::diagnostics::profile::ProfileDiagnosticSnapshot,
            crate::preparation::profile::ProfileSnapshotMissing,
        >,
    ) -> Result<Vec<String>, String> {
        let PreparedQueryFormatter::Profile(formatter) = self.formatter;
        let ProfilePlan::Completed { plan, .. } = &formatter.plan;
        let mut profiles = crate::completion::profile::ProfileTerminalBuilder::new();
        let mut diagnostics = Vec::new();
        match observation {
            Ok(snapshot) => {
                if snapshot.ready != ready.ready_token()
                    || !snapshot
                        .tasks
                        .iter()
                        .map(|(task, _)| *task)
                        .eq(ready.expected_tasks().iter().copied())
                    || snapshot.origins.len() != snapshot.tasks.len()
                    || !snapshot
                        .origins
                        .iter()
                        .map(|origin| origin.task)
                        .eq(snapshot.tasks.iter().map(|(task, _)| *task))
                {
                    return Err(
                        "EXPLAIN ANALYZE diagnostics do not match the accepted computation"
                            .to_string(),
                    );
                }
                if !snapshot.complete() {
                    diagnostics.push(format!(
                        "Diagnostics: {:?}; complete=false",
                        snapshot.closure
                    ));
                }
                let numbers =
                    novarocks_sql::compiler::FragmentNumbers::new(plan, &formatter.control)
                        .map_err(|error| error.to_string())?;
                for ((_, fact), origin) in snapshot.tasks.iter().zip(snapshot.origins.iter()) {
                    let fragment = novarocks_physical_plan::FragmentId::new(origin.fragment);
                    let name = crate::completion::profile::PublicTask {
                        stage: numbers.get(fragment).ok_or(
                            "EXPLAIN ANALYZE diagnostic Task names an absent plan fragment",
                        )?,
                        instance: origin.instance,
                    };
                    apply_profile_task(
                        origin.task,
                        fragment,
                        name,
                        fact,
                        &mut profiles,
                        &mut diagnostics,
                    )?;
                }
                if !snapshot.runtime_filters.is_complete() {
                    diagnostics.push("RuntimeFilter diagnostics unavailable: node execution contributions incomplete".to_string());
                }
                for (process, telemetry) in snapshot.runtime_filters.contributions() {
                    if matches!(telemetry, novarocks_coordination::diagnostics::rollup::RuntimeFilterParticipantTerminalTelemetryValue::Unavailable(_)) {
                        diagnostics.push(format!("RuntimeFilter diagnostics unavailable: worker={process}"));
                    }
                    profiles
                        .apply_runtime_filter_contribution(
                            ready.ready_token().root().query_execution_id(),
                            *process,
                            telemetry,
                        )
                        .map_err(|error| error.to_string())?;
                }
                profiles.scans = scan_supply::collect(snapshot)?;
                match snapshot.split {
                    novarocks_coordination::diagnostics::profile::ProfileSplitDiagnostic::Available(profile) => profiles.apply_split_assignment_profile(profile),
                    novarocks_coordination::diagnostics::profile::ProfileSplitDiagnostic::Missing(reason) => diagnostics.push(format!("CoordinatorSplitAssignment diagnostics unavailable: {reason:?}")),
                }
            }
            Err(crate::preparation::profile::ProfileSnapshotMissing::ForeignComputationCut) => {
                return Err(
                    "EXPLAIN ANALYZE diagnostic observer has a foreign computation cut".to_string(),
                );
            }
            Err(reason) => diagnostics.push(format!("Diagnostics unavailable: {reason:?}")),
        }
        render_profile_result(formatter, ready.output_rows(), profiles, diagnostics)
    }
}

fn apply_profile_task(
    task: novarocks_execution_types::TaskIdentity,
    fragment: novarocks_physical_plan::FragmentId,
    name: crate::completion::profile::PublicTask,
    fact: &novarocks_coordination::diagnostics::profile::ProfileTaskDiagnostic,
    profiles: &mut crate::completion::profile::ProfileTerminalBuilder,
    diagnostics: &mut Vec<String>,
) -> Result<(), String> {
    use novarocks_coordination::diagnostics::profile::ProfileTaskDiagnostic;
    match fact {
        ProfileTaskDiagnostic::Available(info) => {
            if info.key().identity() != task {
                return Err("EXPLAIN ANALYZE final info has a foreign Task identity".to_string());
            }
            profiles
                .apply_task_operator_stats(info, fragment, name)
                .map_err(|error| error.to_string())?;
            if info.operator_stats_truncated() {
                diagnostics.push(format!("Operator statistics truncated: {name}"));
            }
        }
        ProfileTaskDiagnostic::Missing(reason) => {
            profiles.apply_missing_task_information(fragment, name);
            diagnostics.push(format!("Diagnostics missing: {name}; reason={reason:?}"));
        }
    }
    Ok(())
}

fn render_completed_profile(
    level: novarocks_sql::compiler::ExplainLevel,
    plan: &novarocks_physical_plan::PhysicalPlan,
    annotations: &[novarocks_sql::compiler::SqlDisplayAnnotation],
    profiles: &[crate::completion::profile::FragmentProfileTree],
    node_inputs: &crate::completion::profile::InputsByNode,
    scans: scan_supply::ScanSupplies,
    control: &novarocks_sql::compiler::SqlCompileControl,
) -> Result<Vec<String>, String> {
    use novarocks_sql::compiler::{
        SqlCompletedExplainProfile, SqlExplainFragmentMetrics, SqlExplainNodeKey,
        SqlExplainObservation, SqlExplainOperatorMetrics, SqlExplainUnavailableReason,
    };

    let per_fragment = crate::completion::profile::collect_per_fragment_profile_summaries(profiles);
    let actuals = crate::completion::profile::collect_per_fragment_actuals(profiles);
    let actuals = &actuals;
    let operators = plan
        .fragments()
        .iter()
        .flat_map(|(fragment_id, fragment)| {
            fragment.nodes().iter().map(move |(node_id, node)| {
                let wire_id = i32::try_from(node_id.get()).map_err(|_| {
                    "completed EXPLAIN ANALYZE node ID exceeds execution profile range".to_string()
                })?;
                let key = SqlExplainNodeKey::new(*fragment_id, *node_id);
                if let novarocks_physical_plan::NodeKind::ExchangeSource { edge, .. } = &node.kind
                    && plan
                        .edges()
                        .get(edge)
                        .is_some_and(|edge| edge.merge_keys.is_some())
                {
                    let tasks = crate::completion::profile::collect_merge_tasks(
                        profiles,
                        *fragment_id,
                        wire_id,
                    );
                    let observation = if tasks.is_empty() {
                        SqlExplainObservation::Unavailable(
                            SqlExplainUnavailableReason::RuntimeDidNotReport,
                        )
                    } else {
                        SqlExplainObservation::Available(
                            SqlExplainOperatorMetrics::for_merge(tasks).with_lane_inputs(
                                node_inputs
                                    .get(&(*fragment_id, wire_id))
                                    .map(|input| input.lanes.clone())
                                    .unwrap_or_default(),
                            ),
                        )
                    };
                    return Ok((key, observation));
                }
                // One lane needs no exchange operator. Its absence only means
                // that when every Task reported all of its operators.
                let absent = if matches!(
                    node.kind,
                    novarocks_physical_plan::NodeKind::LocalExchange(_)
                ) && crate::completion::profile::operators_are_complete(
                    node_inputs,
                    *fragment_id,
                ) {
                    SqlExplainUnavailableReason::PassedThrough
                } else {
                    SqlExplainUnavailableReason::RuntimeDidNotReport
                };
                let observation = actuals
                    .get(fragment_id)
                    .and_then(|nodes| nodes.get(&wire_id))
                    .map_or(SqlExplainObservation::Unavailable(absent), |metrics| {
                        let inputs = node_inputs
                            .get(&(*fragment_id, wire_id))
                            .cloned()
                            .unwrap_or_default();
                        SqlExplainObservation::Available(
                            SqlExplainOperatorMetrics::new(
                                metrics.reported_output_rows(),
                                metrics.total_time_ns,
                                metrics.peak_mem_bytes,
                            )
                            .with_lane_inputs(inputs.lanes)
                            .with_scan_bytes(inputs.from_cache, inputs.external)
                            .with_cpu_time(metrics.cpu_time_ns)
                            .with_time_range(metrics.total_time_min_ns, metrics.total_time_max_ns)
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
                    });
                Ok((key, observation))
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
                            summary.operator_blocked_time_ns,
                        )
                        .with_cpu_time(summary.operator_cpu_time_ns)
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
        .map_err(|error| error.to_string())?
        .with_scan_supply(scans);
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
    "ConnectorFileRowGroupsRead",
    "ConnectorFileRowGroupsPruned",
    "ConnectorFileOrcStripesConsidered",
    "ConnectorFileOrcStripesPruned",
    "ConnectorFileOrcStripesOpened",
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
    summary: &crate::completion::profile::DistributedProfileSummary,
) -> String {
    format!(
        "Profile: tasks={} task_wall_max={} task_wall_sum={} driver_total={} source_wait={} sink_wait={} dependency_wait={} operator_active={} operator_cpu={} operator_blocked={} exchange_wait={} exchange_process={} network={} scan_io={}",
        summary.task_count,
        format_explain_analyze_duration_ns(summary.task_wall_max_ns),
        format_explain_analyze_duration_ns(summary.task_wall_sum_ns),
        format_explain_analyze_duration_ns(summary.driver_total_time_ns),
        format_explain_analyze_duration_ns(summary.source_wait_time_ns),
        format_explain_analyze_duration_ns(summary.sink_wait_time_ns),
        format_explain_analyze_duration_ns(summary.dependency_wait_time_ns),
        format_explain_analyze_duration_ns(summary.operator_active_time_ns),
        format_explain_analyze_duration_ns(summary.operator_cpu_time_ns),
        format_explain_analyze_duration_ns(summary.operator_blocked_time_ns),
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
    mod connector_file_metrics;

    #[test]
    fn completed_profile_reports_empty_truncated_task_and_keeps_other_peaks() {
        use super::{
            PreparedProfileFormatter, ProfilePlan, apply_profile_task, render_profile_result,
        };
        use crate::completion::profile::ProfileTerminalBuilder;
        use novarocks_coordination::diagnostics::profile::ProfileTaskDiagnostic;
        use novarocks_execution_types::{
            AttemptId, FinalTaskInfo, FinalTaskInfoKey, OperatorStats, QueryExecutionId, QueryId,
            SafeDetail, StageId, TaskId, TaskIdentity, TaskStopVersion,
        };
        use std::sync::Arc;

        let (plan, _session) = crate::preparation::writer_fixture::insert_values_plan();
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
            let info = FinalTaskInfo::new(key, rows, truncated);
            apply_profile_task(
                task,
                fragment,
                crate::completion::profile::PublicTask {
                    stage: 3,
                    instance: id as usize,
                },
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
            text.contains("Operator statistics truncated: Task 3.5.0"),
            "{text}"
        );
        assert!(
            !text.contains("Operator statistics truncated: Task 3.4.0"),
            "{text}"
        );
        assert!(!text.contains("Diagnostics missing"), "{text}");
        assert!(text.contains("peak-mem=32B"), "{text}");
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

mod outcome;
mod profile;
mod scan_supply;
