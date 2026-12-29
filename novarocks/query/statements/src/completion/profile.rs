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

use novarocks_execution::runtime::profile::{
    OPERATOR_PEAK_MEMORY_USAGE, ProfileNode, ProfileUnit, RUNTIME_FILTER_INPUT_ROWS,
    RUNTIME_FILTER_OUTPUT_ROWS, RuntimeProfile, RuntimeProfileTree, SCAN_SOURCE_ROWS_READ,
};
use std::collections::{BTreeMap, HashMap, HashSet};

use crate::completion::outcome::FragmentProfileSet;
use crate::preparation::contract::{DistributedQueryError, DistributedQueryErrorKind};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_connector_api::connector::read_stack::SplitSourceProfile;
use novarocks_coordination::diagnostics::rollup::{
    RuntimeFilterParticipantTerminalDetails, RuntimeFilterParticipantTerminalTelemetryValue,
};
use novarocks_execution_types::{
    FinalTaskInfo, FinalTaskInfoKey, LaneInputStats, QueryExecutionId,
};
use novarocks_physical_plan::FragmentId;
use novarocks_sql::compiler::SqlExplainLaneInput;

/// The counters a task's operator statistics are rendered as.
///
/// The same names the backend's own projection reads, so a profile built here
/// and a profile projected there describe one operator in one vocabulary.
const TASK_OPERATOR_INPUT_ROWS: &str = "PushRowNum";
const TASK_OPERATOR_OUTPUT_ROWS: &str = "PullRowNum";
const TASK_OPERATOR_TOTAL_TIME: &str = "OperatorTotalTime";
/// Set when a task had more operators than its final info could carry.
const OPERATOR_STATS_TRUNCATED: &str = "OperatorStatsTruncated";
const FINAL_TASK_INFO_UNAVAILABLE: &str = "FinalTaskInfoUnavailable";
/// Where one operator's own named counters are rebuilt.
///
/// A node of its own, because on the backend these live in the operator's
/// private profile structure rather than in the shared `CommonMetrics` child.
const OPERATOR_COUNTERS: &str = "OperatorCounters";
/// Set when an operator's subtree carried more counters than fitted.
const OPERATOR_COUNTERS_TRUNCATED: &str = "OperatorCountersTruncated";

/// Counters are signed; a value past the positive range is clamped rather than
/// wrapped, because a wrapped count reads as a negative row count.
const fn clamp_counter(value: u64) -> i64 {
    if value > i64::MAX as u64 {
        i64::MAX
    } else {
        value as i64
    }
}

const SCAN_CONJUNCT_INPUT_ROWS: &str = "ScanConjunctInputRows";
const SCAN_CONJUNCT_OUTPUT_ROWS: &str = "ScanConjunctOutputRows";

#[derive(Clone, Debug, Eq, PartialEq)]
struct OperatorPeak {
    node: i32,
    remote_source: bool,
    bytes: u64,
}

/// One runtime profile tree together with the fragment its facts belong to.
///
/// The sealed FragmentId travels beside the tree. Plan node IDs are local to
/// a fragment, so a root plan node cannot identify the fragment that owns it.
///
/// A tree that describes no single fragment -- the coordinator's own split
/// assignment counters, one participant's runtime-filter contribution --
/// carries `None` and contributes no per-fragment facts. There is deliberately
/// no rule here for deriving a key that was not supplied: EXPLAIN ANALYZE
/// validates every fragment key against the sealed plan, and a guessed key
/// fails that check far from the place that guessed it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FragmentProfileTree {
    fragment_id: Option<FragmentId>,
    tree: RuntimeProfileTree,
    // FinalTaskInfo carries unsigned peaks. Preserve their full range and
    // original node identity outside the signed diagnostic counter tree.
    operator_peaks: Vec<OperatorPeak>,
}

impl FragmentProfileTree {
    /// A tree whose facts belong to one sealed plan fragment.
    pub(crate) const fn for_fragment(fragment_id: FragmentId, tree: RuntimeProfileTree) -> Self {
        Self {
            fragment_id: Some(fragment_id),
            tree,
            operator_peaks: Vec::new(),
        }
    }

    /// A tree that belongs to no single fragment.
    pub(crate) const fn unattributed(tree: RuntimeProfileTree) -> Self {
        Self {
            fragment_id: None,
            tree,
            operator_peaks: Vec::new(),
        }
    }

    pub(crate) const fn fragment_id(&self) -> Option<FragmentId> {
        self.fragment_id
    }

    pub(crate) fn has_runtime_statistics(&self) -> bool {
        profile_tree_has_runtime_statistics(&self.tree)
    }

    pub(crate) fn into_tree(self) -> RuntimeProfileTree {
        self.tree
    }
}

/// Count expected Tasks even when no operator statistics survived. The
/// completion owner supplies each Task from the accepted fragment roster.
#[derive(Default)]
struct FragmentLanes {
    tasks: usize,
    truncated: bool,
    operators: BTreeMap<(i32, String), OperatorLanes>,
}

#[derive(Default)]
struct OperatorLanes {
    reports: usize,
    summary: Option<LaneInputStats>,
}

impl OperatorLanes {
    fn record(&mut self, summary: Option<LaneInputStats>) {
        self.summary = match (self.reports, self.summary, summary) {
            (0, _, current) => current,
            (_, None, None) => None,
            (_, Some(previous), Some(current)) => Some(previous.merge(current)),
            _ => Some(LaneInputStats::Incomplete),
        };
        self.reports += 1;
    }

    fn project(self, tasks: usize, truncated: bool) -> SqlExplainLaneInput {
        if truncated || self.reports != tasks {
            return SqlExplainLaneInput::Incomplete;
        }
        match self.summary {
            None => SqlExplainLaneInput::Unavailable,
            Some(LaneInputStats::NotApplicable) => SqlExplainLaneInput::NotApplicable,
            Some(LaneInputStats::Incomplete) => SqlExplainLaneInput::Incomplete,
            Some(LaneInputStats::Complete {
                instances,
                nonempty,
                sum,
                sum_squares,
            }) => SqlExplainLaneInput::Complete {
                instances,
                nonempty,
                sum,
                sum_squares,
            },
        }
    }
}

pub(crate) type LaneInputsByNode =
    HashMap<(FragmentId, i32), BTreeMap<String, SqlExplainLaneInput>>;

/// Pure consuming builder from neutral reports to the intent-safe
/// profile completion payload.
///
/// An execution can legitimately produce no fragment profile, so completion
/// deliberately does not impose a non-empty production invariant.
pub struct ProfileTerminalBuilder {
    final_keys: HashSet<FinalTaskInfoKey>,
    lanes: HashMap<FragmentId, FragmentLanes>,
    profiles: Vec<FragmentProfileTree>,
    runtime_filter_totals: RuntimeFilterProfileTotals,
}

impl ProfileTerminalBuilder {
    pub fn new() -> Self {
        Self {
            final_keys: HashSet::new(),
            lanes: HashMap::new(),
            profiles: Vec::new(),
            runtime_filter_totals: RuntimeFilterProfileTotals::default(),
        }
    }

    /// Applies the shared runtime-filter diagnostics read by GetFinalNodeExecutionInfo.
    /// The original execution and worker process identify the contribution.
    pub(crate) fn apply_runtime_filter_contribution(
        &mut self,
        execution_id: QueryExecutionId,
        process_id: WorkerProcessId,
        telemetry: &RuntimeFilterParticipantTerminalTelemetryValue,
    ) -> Result<(), DistributedQueryError> {
        let RuntimeFilterParticipantTerminalTelemetryValue::Available(contribution) = telemetry
        else {
            return Ok(());
        };
        if contribution.channels.is_empty()
            && contribution.producer_streams.is_empty()
            && contribution.transport_routes.is_empty()
            && contribution.consumers.is_empty()
        {
            return Ok(());
        }
        let participant_totals = RuntimeFilterProfileTotals::from_contribution(contribution)?;
        let execution_totals = self
            .runtime_filter_totals
            .checked_merged(participant_totals)?;
        execution_totals.validate_profile_range()?;
        self.profiles.push(FragmentProfileTree::unattributed(
            runtime_filter_profile_tree(
                execution_id,
                process_id,
                contribution,
                participant_totals,
            )?,
        ));
        self.runtime_filter_totals = execution_totals;
        Ok(())
    }

    /// Applies one task's operator statistics from its final info.
    ///
    /// The profile only contains observations the original Task supplied.
    /// Missing counters and instance peaks must stay distinguishable from zero.
    /// The caller resolves `fragment_id` from the Task's frozen provenance.
    pub(crate) fn apply_task_operator_stats(
        &mut self,
        info: &FinalTaskInfo,
        fragment_id: FragmentId,
    ) -> Result<(), DistributedQueryError> {
        // The collector already checked the requested actual-stop version.
        // Re-reading this exact final info cannot add another population.
        if !self.final_keys.insert(info.key()) {
            return Ok(());
        }
        let lanes = self.lanes.entry(fragment_id).or_default();
        lanes.tasks += 1;
        lanes.truncated |= info.operator_stats_truncated();
        let identity = info.key().identity();
        let task = RuntimeProfile::new(format!(
            "Task (stage={} task={})",
            identity.stage_id(),
            identity.task_id()
        ));
        if info.operator_stats_truncated() {
            // Recorded on the task rather than dropped: a missing operator and
            // an operator that did no work must not read the same way.
            task.child(COMMON_METRICS)
                .counter_set(OPERATOR_STATS_TRUNCATED, ProfileUnit::Unit, 1);
        }
        let mut operator_peaks = Vec::new();
        for statistics in info.operator_stats() {
            lanes
                .operators
                .entry((
                    statistics.plan_node_id(),
                    statistics.operator().as_str().to_owned(),
                ))
                .or_default()
                .record(statistics.lane_inputs());
            if let Some(peak) = statistics.peak_memory_bytes() {
                operator_peaks.push(OperatorPeak {
                    node: statistics.plan_node_id(),
                    remote_source: statistics.operator().as_str() == "remoteSource",
                    bytes: peak,
                });
            }
            // The plan node id travels in the name because that is where every
            // reader of these trees already looks for it: `ProfileNode.node_id`
            // is set only on a fragment root, so a real plan node zero and an
            // unset field are indistinguishable there.
            let operator = task.child(format!(
                "{} (plan_node_id={})",
                statistics.operator().as_str(),
                statistics.plan_node_id()
            ));
            let common = operator.child(COMMON_METRICS);
            if let Some(rows) = statistics.input_rows() {
                common.counter_set(
                    TASK_OPERATOR_INPUT_ROWS,
                    ProfileUnit::Unit,
                    clamp_counter(rows),
                );
            }
            if let Some(rows) = statistics.output_rows() {
                common.counter_set(
                    TASK_OPERATOR_OUTPUT_ROWS,
                    ProfileUnit::Unit,
                    clamp_counter(rows),
                );
            }
            if let Some(wall_time) = statistics.wall_time() {
                common.counter_set(
                    TASK_OPERATOR_TOTAL_TIME,
                    ProfileUnit::TimeNs,
                    clamp_counter(wall_time.as_nanos().min(u128::from(u64::MAX)) as u64),
                );
            }
            // The operator's own counters go under a node of their own rather
            // than into `CommonMetrics`: on the backend they live in the
            // operator's private profile structure, and folding them into the
            // shared child would say every operator reports them.
            if !statistics.counters().is_empty() || statistics.counters_truncated() {
                let counters = operator.child(OPERATOR_COUNTERS);
                for counter in statistics.counters() {
                    counters.counter_set(
                        counter.name().as_str(),
                        ProfileUnit::Unit,
                        counter.value(),
                    );
                }
                if statistics.counters_truncated() {
                    counters.counter_set(OPERATOR_COUNTERS_TRUNCATED, ProfileUnit::Unit, 1);
                }
            }
        }
        let mut profile = FragmentProfileTree::for_fragment(fragment_id, task.to_tree());
        profile.operator_peaks = operator_peaks;
        self.profiles.push(profile);
        Ok(())
    }

    /// Preserve an exact Task whose final info was unavailable. No operator,
    /// row count or wall time is fabricated for this missing observation.
    pub(crate) fn apply_missing_task_information(
        &mut self,
        identity: novarocks_execution_types::TaskIdentity,
        fragment_id: FragmentId,
    ) {
        self.lanes.entry(fragment_id).or_default().tasks += 1;
        let task = RuntimeProfile::new(format!(
            "Task (stage={} task={})",
            identity.stage_id(),
            identity.task_id()
        ));
        task.child(COMMON_METRICS)
            .counter_set(FINAL_TASK_INFO_UNAVAILABLE, ProfileUnit::Unit, 1);
        self.profiles.push(FragmentProfileTree::for_fragment(
            fragment_id,
            task.to_tree(),
        ));
    }

    pub(crate) fn finish_analysis(mut self) -> (FragmentProfileSet, LaneInputsByNode) {
        let mut inputs = LaneInputsByNode::new();
        for (fragment, lanes) in self.lanes.drain() {
            for ((node, operator), observations) in lanes.operators {
                inputs
                    .entry((fragment, node))
                    .or_default()
                    .insert(operator, observations.project(lanes.tasks, lanes.truncated));
            }
        }
        (self.finish(), inputs)
    }

    pub fn finish(self) -> FragmentProfileSet {
        FragmentProfileSet::new(self.profiles)
    }

    pub(crate) fn apply_split_assignment_profile(&mut self, profile: SplitSourceProfile) {
        if profile == SplitSourceProfile::default() {
            return;
        }
        let node = RuntimeProfile::new("CoordinatorSplitAssignment".to_string());
        let common = node.child(COMMON_METRICS);
        for (name, value) in [
            ("ConnectorManifestsSelected", profile.manifests_selected),
            (
                "ConnectorManifestsPrunedByStaticPredicate",
                profile.manifests_pruned_static,
            ),
            (
                "ConnectorManifestsPrunedByDynamicFilter",
                profile.manifests_pruned_dynamic,
            ),
            ("ConnectorFilesConsidered", profile.files_considered),
            ("ConnectorWholeFilesPruned", profile.files_pruned),
            ("ConnectorFilesExpanded", profile.files_expanded),
            ("ConnectorSplitsEmitted", profile.splits_emitted),
        ] {
            common.counter_set(name, ProfileUnit::Unit, value.min(i64::MAX as u64) as i64);
        }
        // Split assignment happens on the coordinator, before any fragment runs.
        // It belongs to the query, not to one of its fragments.
        self.profiles
            .push(FragmentProfileTree::unattributed(node.to_tree()));
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct RuntimeFilterProfileTotals {
    has_row_evaluation: bool,
    input_rows: u64,
    output_rows: u64,
}

impl RuntimeFilterProfileTotals {
    fn from_contribution(
        contribution: &RuntimeFilterParticipantTerminalDetails,
    ) -> Result<Self, DistributedQueryError> {
        let mut totals = Self::default();
        for consumer in &contribution.consumers {
            totals.has_row_evaluation |= consumer.row_evaluations != 0;
            checked_add_profile_counter(
                &mut totals.input_rows,
                consumer.input_rows,
                RUNTIME_FILTER_INPUT_ROWS,
            )?;
            checked_add_profile_counter(
                &mut totals.output_rows,
                consumer.output_rows,
                RUNTIME_FILTER_OUTPUT_ROWS,
            )?;
        }
        totals.validate_profile_range()?;
        Ok(totals)
    }

    fn checked_merged(self, other: Self) -> Result<Self, DistributedQueryError> {
        Ok(Self {
            has_row_evaluation: self.has_row_evaluation || other.has_row_evaluation,
            input_rows: checked_profile_counter_sum(
                self.input_rows,
                other.input_rows,
                RUNTIME_FILTER_INPUT_ROWS,
            )?,
            output_rows: checked_profile_counter_sum(
                self.output_rows,
                other.output_rows,
                RUNTIME_FILTER_OUTPUT_ROWS,
            )?,
        })
    }

    fn validate_profile_range(self) -> Result<(), DistributedQueryError> {
        for (name, value) in [
            (RUNTIME_FILTER_INPUT_ROWS, self.input_rows),
            (RUNTIME_FILTER_OUTPUT_ROWS, self.output_rows),
        ] {
            profile_counter_value(name, value)?;
        }
        Ok(())
    }
}

fn runtime_filter_profile_tree(
    execution_id: QueryExecutionId,
    process_id: WorkerProcessId,
    contribution: &RuntimeFilterParticipantTerminalDetails,
    totals: RuntimeFilterProfileTotals,
) -> Result<RuntimeProfileTree, DistributedQueryError> {
    let participant = RuntimeProfile::new(format!(
        "RuntimeFilterParticipant (process_id={process_id})"
    ));
    participant.add_info_string("QueryId", execution_id.query_id().to_string());
    participant.add_info_string("AttemptId", execution_id.attempt_id().get().to_string());
    participant.add_info_string("WorkerProcessId", process_id.to_string());

    let common = participant.child(COMMON_METRICS);
    if totals.has_row_evaluation {
        common.counter_set(
            RUNTIME_FILTER_INPUT_ROWS,
            ProfileUnit::Unit,
            profile_counter_value(RUNTIME_FILTER_INPUT_ROWS, totals.input_rows)?,
        );
        common.counter_set(
            RUNTIME_FILTER_OUTPUT_ROWS,
            ProfileUnit::Unit,
            profile_counter_value(RUNTIME_FILTER_OUTPUT_ROWS, totals.output_rows)?,
        );
    }

    for channel in &contribution.channels {
        let channel_profile = participant.child(format!(
            "RuntimeFilterChannel (channel_binding_id={}, channel_id={})",
            channel.channel_binding_id, channel.channel_id
        ));
        channel_profile.add_info_string(
            "LatestPublishedLogicalVersion",
            channel
                .latest_published_logical_version
                .map_or_else(|| "none".to_string(), |version| version.to_string()),
        );
        for consumer in contribution.consumers.iter().filter(|consumer| {
            consumer.channel_binding_id == channel.channel_binding_id
                && consumer.channel_id == channel.channel_id
        }) {
            let consumer_profile = channel_profile.child(format!(
                "RuntimeFilterConsumer (consumer_binding_id={}, task_key={})",
                consumer.consumer_binding_id, consumer.task_key
            ));
            consumer_profile.add_info_string(
                "LatestDeliveredLogicalVersion",
                consumer
                    .latest_delivered_logical_version
                    .map_or_else(|| "none".to_string(), |version| version.to_string()),
            );
            consumer_profile.add_info_string(
                "LatestAppliedLogicalVersion",
                consumer
                    .latest_applied_logical_version
                    .map_or_else(|| "none".to_string(), |version| version.to_string()),
            );
        }
    }

    Ok(participant.to_tree())
}

fn checked_add_profile_counter(
    current: &mut u64,
    delta: u64,
    name: &str,
) -> Result<(), DistributedQueryError> {
    *current = checked_profile_counter_sum(*current, delta, name)?;
    Ok(())
}

fn checked_profile_counter_sum(
    left: u64,
    right: u64,
    name: &str,
) -> Result<u64, DistributedQueryError> {
    left.checked_add(right).ok_or_else(|| {
        DistributedQueryError::new(
            DistributedQueryErrorKind::ContractViolation,
            format!("runtime-filter terminal profile counter {name} overflowed u64"),
        )
    })
}

fn profile_counter_value(name: &str, value: u64) -> Result<i64, DistributedQueryError> {
    i64::try_from(value).map_err(|_| {
        DistributedQueryError::new(
            DistributedQueryErrorKind::ContractViolation,
            format!("runtime-filter terminal profile counter {name} exceeds i64"),
        )
    })
}

impl Default for ProfileTerminalBuilder {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct WorkerRuntimeFilterApply {
    pub(crate) input_rows: i64,
    pub(crate) output_rows: i64,
}

impl std::fmt::Display for WorkerRuntimeFilterApply {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "RuntimeFilterApply: input_rows={} output_rows={}",
            self.input_rows, self.output_rows
        )
    }
}

pub(crate) fn collect_worker_runtime_filter_apply_from_profile_trees(
    trees: &[RuntimeProfileTree],
) -> Option<WorkerRuntimeFilterApply> {
    fn visit(
        node: &ProfileNode,
        input_rows: &mut i64,
        output_rows: &mut i64,
        counters_present: &mut bool,
    ) {
        if node.name == COMMON_METRICS {
            *counters_present |= node.counters.iter().any(|counter| {
                counter.name == RUNTIME_FILTER_INPUT_ROWS
                    || counter.name == RUNTIME_FILTER_OUTPUT_ROWS
            });
            *input_rows =
                input_rows.saturating_add(profile_counter(node, RUNTIME_FILTER_INPUT_ROWS));
            *output_rows =
                output_rows.saturating_add(profile_counter(node, RUNTIME_FILTER_OUTPUT_ROWS));
        }
        for child in &node.children {
            visit(child, input_rows, output_rows, counters_present);
        }
    }

    let mut input_rows = 0_i64;
    let mut output_rows = 0_i64;
    let mut counters_present = false;
    for tree in trees {
        visit(
            &tree.root,
            &mut input_rows,
            &mut output_rows,
            &mut counters_present,
        );
    }
    counters_present.then_some(WorkerRuntimeFilterApply {
        input_rows,
        output_rows,
    })
}

/// Core residual scan-conjunct application observed on backend profiles.
///
/// Connector predicates declared `PruningOnly` intentionally remain in this
/// path, so this summary is the execution-side proof that correctness did not
/// depend on connector pruning.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ScanConjunctApply {
    pub(crate) input_rows: i64,
    pub(crate) output_rows: i64,
}

impl std::fmt::Display for ScanConjunctApply {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "ScanConjunctApply: input_rows={} output_rows={}",
            self.input_rows, self.output_rows
        )
    }
}

pub(crate) fn collect_scan_conjunct_apply_from_profile_trees(
    trees: &[RuntimeProfileTree],
) -> Option<ScanConjunctApply> {
    fn visit(
        node: &ProfileNode,
        input_rows: &mut i64,
        output_rows: &mut i64,
        counters_present: &mut bool,
    ) {
        if node.name == COMMON_METRICS {
            *counters_present |= node.counters.iter().any(|counter| {
                counter.name == SCAN_CONJUNCT_INPUT_ROWS
                    || counter.name == SCAN_CONJUNCT_OUTPUT_ROWS
            });
            *input_rows =
                input_rows.saturating_add(profile_counter(node, SCAN_CONJUNCT_INPUT_ROWS));
            *output_rows =
                output_rows.saturating_add(profile_counter(node, SCAN_CONJUNCT_OUTPUT_ROWS));
        }
        for child in &node.children {
            visit(child, input_rows, output_rows, counters_present);
        }
    }

    let mut input_rows = 0_i64;
    let mut output_rows = 0_i64;
    let mut counters_present = false;
    for tree in trees {
        visit(
            &tree.root,
            &mut input_rows,
            &mut output_rows,
            &mut counters_present,
        );
    }
    counters_present.then_some(ScanConjunctApply {
        input_rows,
        output_rows,
    })
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ActualMetrics {
    pub(crate) output_rows: i64,
    scan_source_rows: Option<i64>,
    pub(crate) total_time_ns: i64,
    pub(crate) peak_mem_bytes: Option<u64>,
    pub(crate) total_time_max_ns: i64,
    pub(crate) total_time_min_ns: i64,
    pub(crate) build_ht_ns: i64,
    pub(crate) search_ns: i64,
    pub(crate) out_build_ns: i64,
    pub(crate) out_probe_ns: i64,
    pub(crate) dict_input_rows: i64,
    pub(crate) dict_input_columns: i64,
    pub(crate) dict_kept_rows: i64,
    pub(crate) dict_kept_columns: i64,
    pub(crate) dict_hydrated_rows: i64,
    pub(crate) dict_hydrated_columns: i64,
    pub(crate) dict_unsupported_columns: i64,
}

impl ActualMetrics {
    pub(crate) fn reported_output_rows(&self) -> i64 {
        // Local exchanges can relay the output of the same scan node.
        self.scan_source_rows.unwrap_or(self.output_rows)
    }
}

const COMMON_METRICS: &str = "CommonMetrics";
const UNIQUE_METRICS: &str = "UniqueMetrics";
const DICT_INPUT_ROWS: &str = "DictInputRows";
const DICT_INPUT_COLUMNS: &str = "DictInputColumns";
const DICT_KEPT_ROWS: &str = "DictKeptRows";
const DICT_KEPT_COLUMNS: &str = "DictKeptColumns";
const DICT_HYDRATED_ROWS: &str = "DictHydratedRows";
const DICT_HYDRATED_COLUMNS: &str = "DictHydratedColumns";
const DICT_UNSUPPORTED_COLUMNS: &str = "DictUnsupportedColumns";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct DistributedProfileSummary {
    pub(crate) task_count: usize,
    pub(crate) task_wall_max_ns: i64,
    pub(crate) task_wall_sum_ns: i64,
    pub(crate) driver_total_time_ns: i64,
    pub(crate) operator_active_time_ns: i64,
    pub(crate) driver_blocked_time_ns: i64,
    pub(crate) source_wait_time_ns: i64,
    pub(crate) sink_wait_time_ns: i64,
    pub(crate) dependency_wait_time_ns: i64,
    pub(crate) exchange_wait_time_ns: i64,
    pub(crate) exchange_process_time_ns: i64,
    pub(crate) network_time_ns: i64,
    pub(crate) scan_io_time_ns: i64,
}

#[cfg(test)]
use novarocks_execution::runtime::profile::Profiler;

#[cfg(test)]
pub(crate) fn collect_actuals_by_plan_node_id(profiler: &Profiler) -> HashMap<i32, ActualMetrics> {
    collect_actuals_by_plan_node_id_multi(std::slice::from_ref(profiler))
}

#[cfg(test)]
pub(crate) fn collect_actuals_by_plan_node_id_multi(
    profilers: &[Profiler],
) -> HashMap<i32, ActualMetrics> {
    let trees = profilers
        .iter()
        .map(novarocks_execution::runtime::profile::merge_pipeline_profiles)
        .map(|profiler| profiler.to_tree())
        .collect::<Vec<_>>();
    collect_actuals_by_plan_node_id_from_profile_trees(&trees)
}

#[cfg(test)]
pub(crate) fn collect_actuals_by_plan_node_id_from_profile_trees(
    trees: &[RuntimeProfileTree],
) -> HashMap<i32, ActualMetrics> {
    let mut actuals = HashMap::new();
    for tree in trees {
        collect_tree_rec(&tree.root, &mut actuals);
    }
    actuals
}

/// The physical edge supplies the receiver identity. One original Task
/// contributes one record, even when its final report was incomplete.
pub(crate) fn collect_merge_tasks(
    profiles: &[FragmentProfileTree],
    fragment: FragmentId,
    node: i32,
) -> Vec<novarocks_sql::compiler::SqlExplainMergeTask> {
    let label = format!("remoteSource (plan_node_id={node})");
    profiles
        .iter()
        .filter(|p| p.fragment_id() == Some(fragment))
        .map(|p| {
            let root = &p.tree.root;
            let operator = root.children.iter().find(|op| op.name == label);
            let counter = |group: &str, name: &str| {
                let group = operator?
                    .children
                    .iter()
                    .find(|child| child.name == group)?;
                observed_profile_counter(group, name)
            };
            novarocks_sql::compiler::SqlExplainMergeTask {
                scope: root.name.clone(),
                received: counter(OPERATOR_COUNTERS, "receivedRows"),
                merged: counter(OPERATOR_COUNTERS, "mergedRows"),
                skipped: counter(OPERATOR_COUNTERS, "skippedRows"),
                output: counter(COMMON_METRICS, TASK_OPERATOR_OUTPUT_ROWS),
                time_ns: counter(COMMON_METRICS, TASK_OPERATOR_TOTAL_TIME),
                peak_bytes: operator.and_then(|_| {
                    p.operator_peaks
                        .iter()
                        .find(|peak| peak.node == node && peak.remote_source)
                        .map(|peak| peak.bytes)
                }),
                counters_truncated: counter(OPERATOR_COUNTERS, OPERATOR_COUNTERS_TRUNCATED)
                    .is_some_and(|v| v != 0),
                operators_truncated: root
                    .children
                    .iter()
                    .find(|child| child.name == COMMON_METRICS)
                    .and_then(|group| observed_profile_counter(group, OPERATOR_STATS_TRUNCATED))
                    .is_some_and(|v| v != 0),
            }
        })
        .collect()
}

pub(crate) fn collect_per_fragment_actuals(
    profiles: &[FragmentProfileTree],
) -> HashMap<FragmentId, HashMap<i32, ActualMetrics>> {
    let mut actuals = HashMap::new();
    for profile in profiles {
        if let Some(fragment_id) = profile.fragment_id()
            && profile.has_runtime_statistics()
        {
            let nodes = actuals.entry(fragment_id).or_default();
            collect_tree_rec(&profile.tree.root, nodes);
            for peak in &profile.operator_peaks {
                if let Some(metrics) = nodes.get_mut(&peak.node) {
                    metrics.peak_mem_bytes = metrics.peak_mem_bytes.max(Some(peak.bytes));
                }
            }
        }
    }
    actuals
}

pub(crate) fn collect_distributed_profile_summary_from_profile_trees(
    trees: &[RuntimeProfileTree],
) -> DistributedProfileSummary {
    let mut summary = DistributedProfileSummary::default();
    for tree in trees
        .iter()
        .filter(|tree| profile_tree_has_runtime_statistics(tree))
    {
        merge_summary(&mut summary, &summarize_one_tree(tree));
    }
    summary
}

pub(crate) fn sum_profile_counters_by_name_from_profile_trees<'a>(
    trees: &[RuntimeProfileTree],
    names: &[&'a str],
) -> HashMap<&'a str, i64> {
    let mut sums = names
        .iter()
        .copied()
        .map(|name| (name, 0_i64))
        .collect::<HashMap<_, _>>();
    for tree in trees {
        sum_profile_counters_by_name_rec(&tree.root, &mut sums);
    }
    sums
}

fn sum_profile_counters_by_name_rec(node: &ProfileNode, sums: &mut HashMap<&str, i64>) {
    for counter in &node.counters {
        if let Some(total) = sums.get_mut(counter.name.as_str()) {
            *total = total.saturating_add(counter.value);
        }
    }
    for child in &node.children {
        sum_profile_counters_by_name_rec(child, sums);
    }
}

pub(crate) fn format_counter_sums_from_profile_trees(
    trees: &[RuntimeProfileTree],
    names: &[&str],
    label: &str,
) -> Option<String> {
    let sums = sum_profile_counters_by_name_from_profile_trees(trees, names);
    if !sums.values().any(|value| *value != 0) {
        return None;
    }
    let parts = names
        .iter()
        .map(|name| format!("{name}={}", sums.get(name).copied().unwrap_or(0)))
        .collect::<Vec<_>>();
    Some(format!("{label}: {}", parts.join(" ")))
}

/// Keep each original task/profile and operator separate: P is an artifact
/// property and progress contributors count F within one task, not across BEs.
/// Missing counters stay absent instead of becoming guessed zero observations.
pub(crate) fn format_join_key_work_from_profile_trees(trees: &[RuntimeProfileTree]) -> Vec<String> {
    format_operator_counters_from_profile_trees(
        trees,
        "JoinKeyWork",
        &[
            "JoinFullPartitions",
            "JoinFullDirect",
            "JoinGroupPartitions",
            "JoinGroupDirect",
            "JoinKAdvanceCalls",
            "JoinKProgressSteps",
            "JoinKProgressWorkers",
        ],
    )
}

/// Report each Task separately. Widths and high watermarks cannot be summed.
pub(crate) fn format_scan_parallelism_from_profile_trees(
    trees: &[RuntimeProfileTree],
) -> Vec<String> {
    format_operator_counters_from_profile_trees(
        trees,
        "ScanParallelism",
        &[
            "ConnectorDriverThreads",
            "ConnectorTaskLimit",
            "ConnectorScanWidth",
            "ConnectorComputeWidth",
            "ConnectorPeakActiveSplits",
            "ConnectorPeakActiveReaders",
            "ConnectorTaskPeakActiveSplits",
            "ConnectorSessionConcurrency",
            "ConnectorSessionScanLimit",
            "ConnectorWorkerConcurrency",
            "ConnectorWorkerScanLimit",
            "ConnectorPositionSenderWidth",
        ],
    )
}

pub(crate) fn format_exchange_output_from_profile_trees(
    trees: &[RuntimeProfileTree],
) -> Vec<String> {
    format_operator_counters_from_profile_trees(
        trees,
        "ExchangeOutput",
        &["UnitsPublished", "RowsPublished"],
    )
}

fn format_operator_counters_from_profile_trees(
    trees: &[RuntimeProfileTree],
    label: &str,
    names: &[&str],
) -> Vec<String> {
    fn visit(
        node: &ProfileNode,
        scope: &ProfileNode,
        task_truncated: i64,
        label: &str,
        names: &[&str],
        lines: &mut Vec<String>,
    ) {
        if let Some(counters) = node
            .children
            .iter()
            .find(|child| child.name == OPERATOR_COUNTERS)
        {
            let mut parts = names
                .iter()
                .copied()
                .filter_map(|name| {
                    counters
                        .counters
                        .iter()
                        .find(|counter| counter.name == name)
                        .map(|counter| format!("{name}={}", counter.value))
                })
                .collect::<Vec<_>>();
            if !parts.is_empty() {
                for (name, value) in [
                    (
                        OPERATOR_COUNTERS_TRUNCATED,
                        profile_counter(counters, OPERATOR_COUNTERS_TRUNCATED),
                    ),
                    (OPERATOR_STATS_TRUNCATED, task_truncated),
                ] {
                    if value != 0 {
                        parts.push(format!("{name}={value}"));
                    }
                }
                lines.push(format!(
                    "{label}: scope={:?} operator={:?} {}",
                    scope.name,
                    node.name,
                    parts.join(" ")
                ));
            }
        }
        for child in &node.children {
            visit(child, scope, task_truncated, label, names, lines);
        }
    }
    let mut lines = Vec::new();
    for tree in trees {
        let task_truncated = counter_in_node(&tree.root, OPERATOR_STATS_TRUNCATED);
        visit(
            &tree.root,
            &tree.root,
            task_truncated,
            label,
            names,
            &mut lines,
        );
    }
    lines
}

/// Merge each Task into its original sealed fragment summary.
pub(crate) fn collect_per_fragment_profile_summaries(
    profiles: &[FragmentProfileTree],
) -> HashMap<FragmentId, DistributedProfileSummary> {
    let mut by_fragment = HashMap::new();
    for profile in profiles {
        if !profile.has_runtime_statistics() {
            continue;
        }
        let Some(fragment_key) = profile.fragment_id() else {
            continue;
        };
        let one = summarize_one_tree(&profile.tree);
        merge_summary(by_fragment.entry(fragment_key).or_default(), &one);
    }
    by_fragment
}

// The marker belongs to the exact missing Task's root CommonMetrics, never
// to an operator counter. Keep its diagnostic node without treating absence
// as an observed zero-time fragment in either summary projection.
fn profile_tree_has_runtime_statistics(tree: &RuntimeProfileTree) -> bool {
    // An empty operator inventory still identifies an expected Task.
    if tree.root.children.is_empty() && tree.root.counters.is_empty() {
        return false;
    }
    !tree
        .root
        .children
        .iter()
        .filter(|child| child.name == COMMON_METRICS)
        .flat_map(|child| &child.counters)
        .any(|counter| counter.name == FINAL_TASK_INFO_UNAVAILABLE && counter.value != 0)
}

/// Summarize one fragment-instance profile tree into a single-instance summary.
fn summarize_one_tree(tree: &RuntimeProfileTree) -> DistributedProfileSummary {
    let task_wall_ns = counter_in_tree(tree, "TaskWallTime");
    DistributedProfileSummary {
        task_count: 1,
        task_wall_max_ns: task_wall_ns,
        task_wall_sum_ns: task_wall_ns,
        driver_total_time_ns: counter_in_tree(tree, "DriverTotalTime"),
        operator_active_time_ns: counter_in_tree(tree, "OperatorTotalTime"),
        driver_blocked_time_ns: counter_in_tree(tree, "DriverBlockedTime"),
        source_wait_time_ns: counter_in_tree(tree, "DriverInputEmptyTime"),
        sink_wait_time_ns: counter_in_tree(tree, "DriverOutputFullTime"),
        dependency_wait_time_ns: counter_in_tree(tree, "DriverDependencyWaitTime"),
        exchange_wait_time_ns: counter_in_tree(tree, "WaitTime"),
        exchange_process_time_ns: counter_in_tree(tree, "ReceiverProcessTotalTime"),
        network_time_ns: counter_in_tree(tree, "NetworkTime"),
        scan_io_time_ns: counter_in_tree(tree, "IOTaskExecTime"),
    }
}

fn collect_tree_rec(node: &ProfileNode, actuals: &mut HashMap<i32, ActualMetrics>) {
    if let Some(node_id) = parse_plan_node_id(&node.name) {
        let common = node
            .children
            .iter()
            .find(|child| child.name == COMMON_METRICS);
        let unique = node
            .children
            .iter()
            .find(|child| child.name == UNIQUE_METRICS);
        let scan_source_rows = node
            .children
            .iter()
            .find(|child| child.name == OPERATOR_COUNTERS)
            .and_then(|counters| observed_profile_counter(counters, SCAN_SOURCE_ROWS_READ))
            .or_else(|| {
                unique
                    .and_then(|counters| observed_profile_counter(counters, SCAN_SOURCE_ROWS_READ))
            });
        if let Some(common) = common {
            let (total_time_ns, total_time_min_ns, total_time_max_ns) =
                counter_value_min_max(common, "OperatorTotalTime");
            merge_actual_metrics(
                actuals,
                node_id,
                ActualMetrics {
                    output_rows: profile_counter(common, "PullRowNum"),
                    scan_source_rows,
                    total_time_ns,
                    peak_mem_bytes: common
                        .counters
                        .iter()
                        .filter(|counter| {
                            counter.name == OPERATOR_PEAK_MEMORY_USAGE
                                && counter.unit == ProfileUnit::Bytes
                        })
                        .filter_map(|counter| u64::try_from(counter.value).ok())
                        .max(),
                    total_time_max_ns,
                    total_time_min_ns,
                    build_ht_ns: profile_counter(common, "BuildHashTableTime"),
                    search_ns: profile_counter(common, "SearchHashTableTime"),
                    out_build_ns: profile_counter(common, "OutputBuildColumnTime"),
                    out_probe_ns: profile_counter(common, "OutputProbeColumnTime"),
                    dict_input_rows: optional_counter(unique, DICT_INPUT_ROWS),
                    dict_input_columns: optional_counter(unique, DICT_INPUT_COLUMNS),
                    dict_kept_rows: optional_counter(unique, DICT_KEPT_ROWS),
                    dict_kept_columns: optional_counter(unique, DICT_KEPT_COLUMNS),
                    dict_hydrated_rows: optional_counter(unique, DICT_HYDRATED_ROWS),
                    dict_hydrated_columns: optional_counter(unique, DICT_HYDRATED_COLUMNS),
                    dict_unsupported_columns: optional_counter(unique, DICT_UNSUPPORTED_COLUMNS),
                },
            );
        }
    }

    for child in &node.children {
        collect_tree_rec(child, actuals);
    }
}

fn profile_counter(node: &ProfileNode, name: &str) -> i64 {
    observed_profile_counter(node, name).unwrap_or(0)
}

fn observed_profile_counter(node: &ProfileNode, name: &str) -> Option<i64> {
    node.counters
        .iter()
        .filter(|counter| counter.name == name)
        .map(|counter| counter.value)
        .reduce(i64::saturating_add)
}

fn optional_counter(node: Option<&ProfileNode>, name: &str) -> i64 {
    node.map_or(0, |node| profile_counter(node, name))
}

fn counter_value_min_max(node: &ProfileNode, name: &str) -> (i64, i64, i64) {
    let mut value = 0_i64;
    let mut max_of_max = None;
    let mut min_of_min = None;
    for counter in node.counters.iter().filter(|counter| counter.name == name) {
        value = value.saturating_add(counter.value);
        if let Some(max) = counter.max_value {
            max_of_max = Some(max_of_max.map_or(max, |current: i64| current.max(max)));
        }
        if let Some(min) = counter.min_value {
            min_of_min = Some(min_of_min.map_or(min, |current: i64| current.min(min)));
        }
    }
    (
        value,
        min_of_min.unwrap_or(value),
        max_of_max.unwrap_or(value),
    )
}

fn counter_in_tree(tree: &RuntimeProfileTree, name: &str) -> i64 {
    counter_in_node(&tree.root, name)
}

fn counter_in_node(node: &ProfileNode, name: &str) -> i64 {
    let local = profile_counter(node, name);
    node.children
        .iter()
        .map(|child| counter_in_node(child, name))
        .fold(local, i64::saturating_add)
}

/// Fold `other` into `into`: counts/times sum, fragment wall takes max — identical to the
/// query-level aggregation so per-fragment and query-level numbers reconcile.
fn merge_summary(into: &mut DistributedProfileSummary, other: &DistributedProfileSummary) {
    into.task_count += other.task_count;
    into.task_wall_max_ns = into.task_wall_max_ns.max(other.task_wall_max_ns);
    into.task_wall_sum_ns = into.task_wall_sum_ns.saturating_add(other.task_wall_sum_ns);
    into.driver_total_time_ns = into
        .driver_total_time_ns
        .saturating_add(other.driver_total_time_ns);
    into.operator_active_time_ns = into
        .operator_active_time_ns
        .saturating_add(other.operator_active_time_ns);
    into.driver_blocked_time_ns = into
        .driver_blocked_time_ns
        .saturating_add(other.driver_blocked_time_ns);
    into.source_wait_time_ns = into
        .source_wait_time_ns
        .saturating_add(other.source_wait_time_ns);
    into.sink_wait_time_ns = into
        .sink_wait_time_ns
        .saturating_add(other.sink_wait_time_ns);
    into.dependency_wait_time_ns = into
        .dependency_wait_time_ns
        .saturating_add(other.dependency_wait_time_ns);
    into.exchange_wait_time_ns = into
        .exchange_wait_time_ns
        .saturating_add(other.exchange_wait_time_ns);
    into.exchange_process_time_ns = into
        .exchange_process_time_ns
        .saturating_add(other.exchange_process_time_ns);
    into.network_time_ns = into.network_time_ns.saturating_add(other.network_time_ns);
    into.scan_io_time_ns = into.scan_io_time_ns.saturating_add(other.scan_io_time_ns);
}

fn merge_actual_metrics(
    actuals: &mut HashMap<i32, ActualMetrics>,
    node_id: i32,
    metrics: ActualMetrics,
) {
    let metrics = sanitize_operator_total_time(metrics);
    let entry = actuals.entry(node_id).or_default();
    entry.output_rows = entry.output_rows.saturating_add(metrics.output_rows);
    if let Some(rows) = metrics.scan_source_rows {
        entry.scan_source_rows = Some(entry.scan_source_rows.unwrap_or(0).saturating_add(rows));
    }
    entry.peak_mem_bytes = entry.peak_mem_bytes.max(metrics.peak_mem_bytes);
    entry.dict_input_rows = entry
        .dict_input_rows
        .saturating_add(metrics.dict_input_rows);
    entry.dict_input_columns = entry
        .dict_input_columns
        .saturating_add(metrics.dict_input_columns);
    entry.dict_kept_rows = entry.dict_kept_rows.saturating_add(metrics.dict_kept_rows);
    entry.dict_kept_columns = entry
        .dict_kept_columns
        .saturating_add(metrics.dict_kept_columns);
    entry.dict_hydrated_rows = entry
        .dict_hydrated_rows
        .saturating_add(metrics.dict_hydrated_rows);
    entry.dict_hydrated_columns = entry
        .dict_hydrated_columns
        .saturating_add(metrics.dict_hydrated_columns);
    entry.dict_unsupported_columns = entry
        .dict_unsupported_columns
        .saturating_add(metrics.dict_unsupported_columns);
    match metrics.total_time_ns.cmp(&entry.total_time_ns) {
        std::cmp::Ordering::Greater => {
            entry.total_time_ns = metrics.total_time_ns;
            entry.total_time_min_ns = metrics.total_time_min_ns;
        }
        std::cmp::Ordering::Equal => {
            entry.total_time_min_ns = match (entry.total_time_min_ns, metrics.total_time_min_ns) {
                (0, incoming) => incoming,
                (current, 0) => current,
                (current, incoming) => current.min(incoming),
            };
        }
        std::cmp::Ordering::Less => {}
    }
    entry.total_time_max_ns = entry.total_time_max_ns.max(metrics.total_time_max_ns);
    entry.build_ht_ns = entry.build_ht_ns.max(metrics.build_ht_ns);
    entry.search_ns = entry.search_ns.max(metrics.search_ns);
    entry.out_build_ns = entry.out_build_ns.max(metrics.out_build_ns);
    entry.out_probe_ns = entry.out_probe_ns.max(metrics.out_probe_ns);
}

fn sanitize_operator_total_time(mut metrics: ActualMetrics) -> ActualMetrics {
    metrics.total_time_ns = metrics.total_time_ns.max(0);
    metrics.total_time_min_ns = metrics.total_time_min_ns.max(0);
    metrics.total_time_max_ns = metrics.total_time_max_ns.max(0);
    metrics
}

/// The plan-node id encoded in a profile node name, when the operator has one.
///
/// A negative value is the explicit "this operator has no plan node" sentinel,
/// not a plan-node id: the result-buffer sink is a runtime bridge that stays
/// anonymous by design, and a scan whose op template carries no node id names
/// itself `plan_node_id=-1` after warning. Reporting either as node `-1` would
/// invent a plan node that no renderer can key by, so they are filtered here
/// rather than handed to the EXPLAIN ANALYZE operator-facts contract.
fn parse_plan_node_id(name: &str) -> Option<i32> {
    let key = if name.contains("plan_node_id=") {
        "plan_node_id="
    } else {
        "(id="
    };
    let start = name.find(key)? + key.len();
    let rest = &name[start..];
    let end = rest
        .find(|c: char| !c.is_ascii_digit() && c != '-')
        .unwrap_or(rest.len());
    let node_id: i32 = rest[..end].parse().ok()?;
    (node_id >= 0).then_some(node_id)
}

#[cfg(test)]
mod tests {
    use super::{
        ActualMetrics, COMMON_METRICS, DICT_HYDRATED_COLUMNS, DICT_HYDRATED_ROWS,
        DICT_INPUT_COLUMNS, DICT_INPUT_ROWS, DICT_KEPT_COLUMNS, DICT_KEPT_ROWS,
        DICT_UNSUPPORTED_COLUMNS, ProfileTerminalBuilder, UNIQUE_METRICS,
        collect_actuals_by_plan_node_id, collect_actuals_by_plan_node_id_from_profile_trees,
        collect_actuals_by_plan_node_id_multi,
        collect_distributed_profile_summary_from_profile_trees, collect_per_fragment_actuals,
        collect_per_fragment_profile_summaries, merge_actual_metrics, profile_counter,
    };
    use novarocks_cluster_types::WorkerProcessId;
    use novarocks_connector_api::connector::read_stack::SplitSourceProfile;
    use novarocks_coordination::diagnostics::rollup::{
        RuntimeFilterParticipantTerminalDetails as Details,
        RuntimeFilterParticipantTerminalTelemetryValue as Contribution, TerminalChannel,
        TerminalConsumer,
    };
    use novarocks_execution::runtime::profile::{ProfileUnit, Profiler, SCAN_SOURCE_ROWS_READ};
    use novarocks_execution_types::QueryId;
    use novarocks_execution_types::{AttemptId, QueryExecutionId};
    use novarocks_execution_types::{
        FinalTaskInfo, FinalTaskInfoKey, OperatorStats, SafeDetail, TaskIdentity, TaskStopVersion,
    };
    use novarocks_execution_types::{StageId, TaskId};
    use novarocks_physical_plan::FragmentId;

    fn test_worker_process_id_value(participant_seed: u64) -> WorkerProcessId {
        WorkerProcessId::try_from_bytes([
            0x01,
            0x9c,
            0x98,
            0xa9,
            0x33,
            0x90,
            0x75,
            0x76,
            0x97,
            0x7b,
            0x33,
            0xd1,
            0x88,
            0xad,
            0x1f,
            participant_seed as u8,
        ])
        .expect("fixture process id is a legal UUIDv7")
    }

    fn fixture_execution_id() -> QueryExecutionId {
        QueryExecutionId::new(QueryId::new(10, 20), AttemptId::new(1).expect("attempt id"))
            .expect("execution id")
    }

    /// Apply the contribution for the original worker process.
    fn apply_contribution(
        builder: &mut ProfileTerminalBuilder,
        worker_process_seed: u64,
        telemetry: &Contribution,
    ) -> Result<(), crate::preparation::contract::DistributedQueryError> {
        builder.apply_runtime_filter_contribution(
            fixture_execution_id(),
            test_worker_process_id_value(worker_process_seed),
            telemetry,
        )
    }

    fn runtime_filter_contribution(
        participant_seed: u64,
        channel_binding_id: u32,
        input_rows: u64,
        output_rows: u64,
    ) -> Contribution {
        Contribution::Available(Details {
            channels: vec![TerminalChannel {
                channel_binding_id,
                channel_id: participant_seed as u32,
                install_state: "QUERY_TERMINAL_RUNTIME_FILTER_CHANNEL_INSTALL_STATE_V1_INSTALLED",
                terminal_state: "QUERY_TERMINAL_RUNTIME_FILTER_CHANNEL_TERMINAL_STATE_V1_COMPLETED",
                latest_published_logical_version: Some(1),
                published_count: 1,
                completed_count: 1,
                unavailable_count: 0,
                cancelled_count: 0,
            }],
            producer_streams: Vec::new(),
            transport_routes: Vec::new(),
            consumers: vec![TerminalConsumer {
                channel_binding_id,
                channel_id: participant_seed as u32,
                consumer_binding_id: channel_binding_id + 100,
                task_key: novarocks_cluster_types::UniqueId::new(
                    participant_seed as i64,
                    channel_binding_id as i64,
                ),
                latest_delivered_logical_version: Some(1),
                latest_applied_logical_version: Some(1),
                subscription_terminal: "QUERY_TERMINAL_RUNTIME_FILTER_SUBSCRIPTION_TERMINAL_V1_COMPLETED",
                row_evaluations: 1,
                input_rows,
                output_rows,
            }],
        })
    }

    #[test]
    fn profile_terminal_builder_projects_participants_in_order_and_sums_effects() {
        let mut builder = ProfileTerminalBuilder::new();
        apply_contribution(&mut builder, 1, &runtime_filter_contribution(1, 11, 40, 10))
            .expect("first participant contribution");
        apply_contribution(&mut builder, 2, &runtime_filter_contribution(2, 22, 60, 20))
            .expect("second participant contribution");

        let profiles = builder.finish().into_profiles();
        assert_eq!(profiles.len(), 2);
        // A participant's filter totals span every fragment it ran, so neither
        // tree names a fragment.
        assert_eq!(profiles[0].fragment_id(), None);
        assert_eq!(profiles[1].fragment_id(), None);
        assert!(
            profiles[0]
                .tree
                .root
                .name
                .starts_with("RuntimeFilterParticipant (process_id=")
        );
        assert!(
            profiles[1]
                .tree
                .root
                .name
                .starts_with("RuntimeFilterParticipant (process_id=")
        );
        assert!(profiles[0].tree.root.children.iter().any(|node| {
            node.name == "RuntimeFilterChannel (channel_binding_id=11, channel_id=1)"
                && node.children.iter().any(|consumer| {
                    consumer
                        .name
                        .starts_with("RuntimeFilterConsumer (consumer_binding_id=111,")
                })
        }));

        let trees = profiles
            .into_iter()
            .map(super::FragmentProfileTree::into_tree)
            .collect::<Vec<_>>();
        let apply = super::collect_worker_runtime_filter_apply_from_profile_trees(&trees)
            .expect("row effects produce RuntimeFilterApply");
        assert_eq!((apply.input_rows, apply.output_rows), (100, 30));
    }

    #[test]
    fn profile_terminal_builder_ignores_canonical_empty_contribution() {
        let telemetry = Contribution::Available(Details {
            channels: Vec::new(),
            producer_streams: Vec::new(),
            transport_routes: Vec::new(),
            consumers: Vec::new(),
        });
        let mut builder = ProfileTerminalBuilder::new();

        apply_contribution(&mut builder, 1, &telemetry).expect("empty contribution is valid");

        assert!(builder.finish().into_profiles().is_empty());
    }

    #[test]
    fn profile_terminal_builder_adds_connector_split_assignment_facts() {
        let mut builder = ProfileTerminalBuilder::new();
        builder.apply_split_assignment_profile(SplitSourceProfile {
            manifests_selected: 5,
            manifests_pruned_static: 2,
            manifests_pruned_dynamic: 1,
            files_considered: 7,
            files_pruned: 3,
            files_expanded: 4,
            splits_emitted: 11,
        });

        let profiles = builder.finish().into_profiles();
        assert_eq!(profiles.len(), 1);
        // Split assignment runs on the coordinator, before any fragment, so its
        // counters belong to the query rather than to one fragment.
        assert_eq!(profiles[0].fragment_id(), None);
        assert_eq!(profiles[0].tree.root.name, "CoordinatorSplitAssignment");
        let common = profiles[0]
            .tree
            .root
            .children
            .iter()
            .find(|node| node.name == COMMON_METRICS)
            .expect("common metrics");
        for (name, value) in [
            ("ConnectorManifestsSelected", 5),
            ("ConnectorManifestsPrunedByStaticPredicate", 2),
            ("ConnectorManifestsPrunedByDynamicFilter", 1),
        ] {
            assert_eq!(profile_counter(common, name), value, "{name}");
        }
        assert_eq!(profile_counter(common, "ConnectorFilesConsidered"), 7);
        assert_eq!(profile_counter(common, "ConnectorWholeFilesPruned"), 3);
        assert_eq!(profile_counter(common, "ConnectorFilesExpanded"), 4);
        assert_eq!(profile_counter(common, "ConnectorSplitsEmitted"), 11);
    }

    #[test]
    fn profile_terminal_builder_rejects_cross_participant_i64_overflow() {
        let mut builder = ProfileTerminalBuilder::new();
        apply_contribution(
            &mut builder,
            1,
            &runtime_filter_contribution(1, 11, i64::MAX as u64, 0),
        )
        .expect("maximum profile counter is representable");

        let error = apply_contribution(&mut builder, 2, &runtime_filter_contribution(2, 22, 1, 0))
            .expect_err("cross-participant sum must not saturate or truncate");

        assert!(
            error
                .message()
                .contains("RuntimeFilterInputRows exceeds i64")
        );
        assert_eq!(builder.finish().into_profiles().len(), 1);
    }

    #[test]
    fn worker_runtime_filter_apply_sums_common_metrics_across_fragments() {
        let fragment_one = Profiler::new("fragment-one");
        let fragment_one_common = fragment_one
            .child("WorkerRuntimeFilter (id=1)")
            .child(COMMON_METRICS);
        fragment_one_common.counter_set("RuntimeFilterInputRows", ProfileUnit::Unit, 40);
        fragment_one_common.counter_set("RuntimeFilterOutputRows", ProfileUnit::Unit, 10);
        let fragment_two = Profiler::new("fragment-two");
        let fragment_two_common = fragment_two
            .child("SCAN (plan_node_id=2)")
            .child(COMMON_METRICS);
        fragment_two_common.counter_set("RuntimeFilterInputRows", ProfileUnit::Unit, 60);
        fragment_two_common.counter_set("RuntimeFilterOutputRows", ProfileUnit::Unit, 20);
        let unrelated = fragment_two.child("UniqueMetrics");
        unrelated.counter_set("RuntimeFilterInputRows", ProfileUnit::Unit, 1_000);
        unrelated.counter_set("RuntimeFilterOutputRows", ProfileUnit::Unit, 1_000);

        let apply = super::collect_worker_runtime_filter_apply_from_profile_trees(&[
            fragment_one.to_tree(),
            fragment_two.to_tree(),
        ])
        .expect("runtime filter counters must produce a summary");
        assert_eq!(apply.input_rows, 100);
        assert_eq!(apply.output_rows, 30);
        assert_eq!(
            apply.to_string(),
            "RuntimeFilterApply: input_rows=100 output_rows=30"
        );
    }

    #[test]
    fn worker_runtime_filter_apply_uses_counter_presence_for_empty_input() {
        let configured = Profiler::new("configured");
        let common = configured
            .child("SCAN (plan_node_id=2)")
            .child(COMMON_METRICS);
        common.counter_set("RuntimeFilterInputRows", ProfileUnit::Unit, 0);
        common.counter_set("RuntimeFilterOutputRows", ProfileUnit::Unit, 0);

        let apply =
            super::collect_worker_runtime_filter_apply_from_profile_trees(&[configured.to_tree()])
                .expect("present zero-valued counters still identify a configured apply point");
        assert_eq!((apply.input_rows, apply.output_rows), (0, 0));

        let absent = Profiler::new("absent");
        assert!(
            super::collect_worker_runtime_filter_apply_from_profile_trees(&[absent.to_tree()])
                .is_none()
        );
    }

    #[test]
    fn scan_conjunct_apply_sums_common_metrics_across_fragments() {
        let fragment_one = Profiler::new("fragment-one");
        let common_one = fragment_one
            .child("SCAN (plan_node_id=1)")
            .child(COMMON_METRICS);
        common_one.counter_set("ScanConjunctInputRows", ProfileUnit::Unit, 40);
        common_one.counter_set("ScanConjunctOutputRows", ProfileUnit::Unit, 10);

        let fragment_two = Profiler::new("fragment-two");
        let common_two = fragment_two
            .child("SCAN (plan_node_id=2)")
            .child(COMMON_METRICS);
        common_two.counter_set("ScanConjunctInputRows", ProfileUnit::Unit, 60);
        common_two.counter_set("ScanConjunctOutputRows", ProfileUnit::Unit, 20);
        let unrelated = fragment_two.child(UNIQUE_METRICS);
        unrelated.counter_set("ScanConjunctInputRows", ProfileUnit::Unit, 1_000);
        unrelated.counter_set("ScanConjunctOutputRows", ProfileUnit::Unit, 1_000);

        let apply = super::collect_scan_conjunct_apply_from_profile_trees(&[
            fragment_one.to_tree(),
            fragment_two.to_tree(),
        ])
        .expect("scan-conjunct counters must produce a summary");
        assert_eq!((apply.input_rows, apply.output_rows), (100, 30));
        assert_eq!(
            apply.to_string(),
            "ScanConjunctApply: input_rows=100 output_rows=30"
        );
    }

    fn add_operator_metrics(
        parent: &Profiler,
        name: &str,
        output_rows: i64,
        total_time_ns: i64,
        peak_mem_bytes: i64,
    ) {
        let common = parent.child(name).child(COMMON_METRICS);
        common.counter_set("PullRowNum", ProfileUnit::Unit, output_rows);
        common.counter_set("OperatorTotalTime", ProfileUnit::TimeNs, total_time_ns);
        common.counter_set(
            "OperatorPeakMemoryUsage",
            ProfileUnit::Bytes,
            peak_mem_bytes,
        );
    }

    fn add_dictionary_metrics(
        parent: &Profiler,
        name: &str,
        input_rows: i64,
        input_columns: i64,
        kept_rows: i64,
        kept_columns: i64,
        hydrated_rows: i64,
        hydrated_columns: i64,
        unsupported_columns: i64,
    ) {
        let unique = parent.child(name).child(UNIQUE_METRICS);
        unique.counter_set(DICT_INPUT_ROWS, ProfileUnit::Unit, input_rows);
        unique.counter_set(DICT_INPUT_COLUMNS, ProfileUnit::Unit, input_columns);
        unique.counter_set(DICT_KEPT_ROWS, ProfileUnit::Unit, kept_rows);
        unique.counter_set(DICT_KEPT_COLUMNS, ProfileUnit::Unit, kept_columns);
        unique.counter_set(DICT_HYDRATED_ROWS, ProfileUnit::Unit, hydrated_rows);
        unique.counter_set(DICT_HYDRATED_COLUMNS, ProfileUnit::Unit, hydrated_columns);
        unique.counter_set(
            DICT_UNSUPPORTED_COLUMNS,
            ProfileUnit::Unit,
            unsupported_columns,
        );
    }

    #[test]
    fn collect_actuals_reads_dictionary_unique_metrics() {
        let profiler = Profiler::new("query");
        let driver = profiler.child("Pipeline (id=0)").child("Driver (id=0)");
        add_operator_metrics(&driver, "SCAN (plan_node_id=2)", 10, 5, 64);
        add_dictionary_metrics(&driver, "SCAN (plan_node_id=2)", 100, 3, 80, 2, 20, 1, 4);

        let actuals = collect_actuals_by_plan_node_id(&profiler);
        let metrics = actuals.get(&2).expect("node 2 metrics");

        assert_eq!(metrics.output_rows, 10);
        assert_eq!(metrics.dict_input_rows, 100);
        assert_eq!(metrics.dict_input_columns, 3);
        assert_eq!(metrics.dict_kept_rows, 80);
        assert_eq!(metrics.dict_kept_columns, 2);
        assert_eq!(metrics.dict_hydrated_rows, 20);
        assert_eq!(metrics.dict_hydrated_columns, 1);
        assert_eq!(metrics.dict_unsupported_columns, 4);
    }

    #[test]
    fn collect_actuals_reads_dictionary_unique_metrics_from_tree() {
        let profiler = Profiler::new("query");
        let driver = profiler.child("Pipeline (id=0)").child("Driver (id=0)");
        add_operator_metrics(&driver, "SCAN (plan_node_id=2)", 10, 5, 64);
        add_dictionary_metrics(&driver, "SCAN (plan_node_id=2)", 101, 4, 81, 3, 21, 2, 5);
        let tree =
            novarocks_execution::runtime::profile::merge_pipeline_profiles(&profiler).to_tree();

        let actuals = collect_actuals_by_plan_node_id_from_profile_trees(&[tree]);
        let metrics = actuals.get(&2).expect("node 2 metrics");

        assert_eq!(metrics.output_rows, 10);
        assert_eq!(metrics.dict_input_rows, 101);
        assert_eq!(metrics.dict_input_columns, 4);
        assert_eq!(metrics.dict_kept_rows, 81);
        assert_eq!(metrics.dict_kept_columns, 3);
        assert_eq!(metrics.dict_hydrated_rows, 21);
        assert_eq!(metrics.dict_hydrated_columns, 2);
        assert_eq!(metrics.dict_unsupported_columns, 5);
    }

    #[test]
    fn collect_actuals_skips_the_anonymous_plan_node_sentinel() {
        let profiler = Profiler::new("query");
        let driver = profiler.child("Pipeline (id=0)").child("Driver (id=0)");
        add_operator_metrics(&driver, "SCAN (plan_node_id=2)", 10, 5, 64);
        // The result-buffer sink is a runtime bridge with no plan node, and a
        // scan whose op template carries no node id names itself the same way.
        add_operator_metrics(&driver, "RESULT_BUFFER_SINK (plan_node_id=-1)", 10, 3, 32);
        let tree =
            novarocks_execution::runtime::profile::merge_pipeline_profiles(&profiler).to_tree();

        let actuals = collect_actuals_by_plan_node_id_from_profile_trees(&[tree]);

        assert!(
            actuals.contains_key(&2),
            "real plan nodes stay collected: {:?}",
            actuals.keys().collect::<Vec<_>>()
        );
        assert!(
            !actuals.contains_key(&-1),
            "the anonymous sentinel must not be reported as plan node -1, which \
             EXPLAIN ANALYZE operator facts reject outright"
        );
    }

    #[test]
    fn merge_actual_metrics_sums_dictionary_counters() {
        let mut actuals = std::collections::HashMap::new();
        merge_actual_metrics(
            &mut actuals,
            7,
            ActualMetrics {
                dict_input_rows: 100,
                dict_input_columns: 3,
                dict_kept_rows: 90,
                dict_kept_columns: 2,
                dict_hydrated_rows: 10,
                dict_hydrated_columns: 1,
                dict_unsupported_columns: 4,
                ..ActualMetrics::default()
            },
        );
        merge_actual_metrics(
            &mut actuals,
            7,
            ActualMetrics {
                dict_input_rows: 200,
                dict_input_columns: 5,
                dict_kept_rows: 180,
                dict_kept_columns: 4,
                dict_hydrated_rows: 20,
                dict_hydrated_columns: 2,
                dict_unsupported_columns: 6,
                ..ActualMetrics::default()
            },
        );

        let metrics = actuals.get(&7).expect("node 7 metrics");
        assert_eq!(metrics.dict_input_rows, 300);
        assert_eq!(metrics.dict_input_columns, 8);
        assert_eq!(metrics.dict_kept_rows, 270);
        assert_eq!(metrics.dict_kept_columns, 6);
        assert_eq!(metrics.dict_hydrated_rows, 30);
        assert_eq!(metrics.dict_hydrated_columns, 3);
        assert_eq!(metrics.dict_unsupported_columns, 10);
    }

    #[test]
    fn collects_single_operator_profile() {
        let profiler = Profiler::new("query");
        let driver = profiler.child("Pipeline (id=0)").child("Driver (id=0)");
        add_operator_metrics(&driver, "SCAN (plan_node_id=2)", 10, 5, 64);

        let actuals = collect_actuals_by_plan_node_id(&profiler);

        assert_eq!(
            actuals.get(&2).copied(),
            Some(ActualMetrics {
                output_rows: 10,
                total_time_ns: 5,
                peak_mem_bytes: Some(64),
                total_time_max_ns: 5,
                total_time_min_ns: 5,
                ..ActualMetrics::default()
            })
        );
    }

    #[test]
    fn merges_driver_instances_before_collecting() {
        let profiler = Profiler::new("query");
        let pipeline = profiler.child("Pipeline (id=0)");
        let driver0 = pipeline.child("Driver (id=0)");
        add_operator_metrics(&driver0, "SCAN (plan_node_id=2)", 10, 5, 64);
        let driver1 = pipeline.child("Driver (id=1)");
        add_operator_metrics(&driver1, "SCAN (plan_node_id=2)", 20, 5, 32);

        let actuals = collect_actuals_by_plan_node_id(&profiler);

        assert_eq!(
            actuals.get(&2).copied(),
            Some(ActualMetrics {
                output_rows: 30,
                total_time_ns: 5,
                peak_mem_bytes: Some(64),
                total_time_max_ns: 5,
                total_time_min_ns: 5,
                ..ActualMetrics::default()
            })
        );
    }

    #[test]
    fn preserves_operator_total_time_minmax_after_driver_merge() {
        let profiler = Profiler::new("query");
        let pipeline = profiler.child("Pipeline (id=0)");
        let driver0 = pipeline.child("Driver (id=0)");
        add_operator_metrics(&driver0, "HASH JOIN (plan_node_id=9)", 10, 10, 64);
        let common0 = driver0
            .child("HASH JOIN (plan_node_id=9)")
            .child("CommonMetrics");
        common0.add_timer("BuildHashTableTime").set(2);
        common0.add_timer("SearchHashTableTime").set(4);
        common0.add_timer("OutputBuildColumnTime").set(2);
        common0.add_timer("OutputProbeColumnTime").set(4);

        let driver1 = pipeline.child("Driver (id=1)");
        add_operator_metrics(&driver1, "HASH JOIN (plan_node_id=9)", 20, 30, 32);
        let common1 = driver1
            .child("HASH JOIN (plan_node_id=9)")
            .child("CommonMetrics");
        common1.add_timer("BuildHashTableTime").set(6);
        common1.add_timer("SearchHashTableTime").set(8);
        common1.add_timer("OutputBuildColumnTime").set(6);
        common1.add_timer("OutputProbeColumnTime").set(8);

        let actuals = collect_actuals_by_plan_node_id(&profiler);

        assert_eq!(
            actuals.get(&9).copied(),
            Some(ActualMetrics {
                output_rows: 30,
                total_time_ns: 20,
                peak_mem_bytes: Some(64),
                total_time_max_ns: 30,
                total_time_min_ns: 10,
                build_ht_ns: 4,
                search_ns: 6,
                out_build_ns: 4,
                out_probe_ns: 6,
                ..ActualMetrics::default()
            })
        );
    }

    #[test]
    fn collects_runtime_operator_id_names_before_fe_normalization() {
        let profiler = Profiler::new("query");
        let driver = profiler.child("Pipeline (id=0)").child("Driver (id=0)");
        add_operator_metrics(&driver, "AGGREGATE (id=3)", 1, 12_000, 128);

        let actuals = collect_actuals_by_plan_node_id(&profiler);

        assert_eq!(
            actuals.get(&3).copied(),
            Some(ActualMetrics {
                output_rows: 1,
                total_time_ns: 12_000,
                peak_mem_bytes: Some(128),
                total_time_max_ns: 12_000,
                total_time_min_ns: 12_000,
                ..ActualMetrics::default()
            })
        );
    }

    #[test]
    fn merges_profiles_across_fragments() {
        let scan_fragment = Profiler::new("fragment-0");
        let scan_driver = scan_fragment
            .child("Pipeline (id=0)")
            .child("Driver (id=0)");
        add_operator_metrics(&scan_driver, "SCAN (plan_node_id=2)", 100, 20, 256);

        let agg_fragment = Profiler::new("fragment-1");
        let agg_driver = agg_fragment.child("Pipeline (id=0)").child("Driver (id=0)");
        add_operator_metrics(&agg_driver, "AGGREGATE (plan_node_id=5)", 1, 30, 512);

        let actuals = collect_actuals_by_plan_node_id_multi(&[scan_fragment, agg_fragment]);

        assert_eq!(
            actuals.get(&2).copied(),
            Some(ActualMetrics {
                output_rows: 100,
                total_time_ns: 20,
                peak_mem_bytes: Some(256),
                total_time_max_ns: 20,
                total_time_min_ns: 20,
                ..ActualMetrics::default()
            })
        );
        assert_eq!(
            actuals.get(&5).copied(),
            Some(ActualMetrics {
                output_rows: 1,
                total_time_ns: 30,
                peak_mem_bytes: Some(512),
                total_time_max_ns: 30,
                total_time_min_ns: 30,
                ..ActualMetrics::default()
            })
        );
    }

    #[test]
    fn collects_actuals_from_profile_trees_after_pipeline_merge() {
        let profiler = Profiler::new("query");
        let driver = profiler.child("Pipeline (id=0)").child("Driver (id=0)");
        add_operator_metrics(&driver, "HASH JOIN (plan_node_id=4)", 8, 900_000, 4096);
        let tree =
            novarocks_execution::runtime::profile::merge_pipeline_profiles(&profiler).to_tree();

        let actuals = collect_actuals_by_plan_node_id_from_profile_trees(&[tree]);

        assert_eq!(
            actuals.get(&4).copied(),
            Some(ActualMetrics {
                output_rows: 8,
                total_time_ns: 900_000,
                peak_mem_bytes: Some(4096),
                total_time_max_ns: 900_000,
                total_time_min_ns: 900_000,
                ..ActualMetrics::default()
            })
        );
    }

    #[test]
    fn collects_actuals_from_profile_trees() {
        let profiler = Profiler::new("query");
        let driver = profiler.child("Pipeline (id=0)").child("Driver (id=0)");
        add_operator_metrics(&driver, "HASH JOIN (plan_node_id=4)", 8, 900_000, 4096);
        let tree =
            novarocks_execution::runtime::profile::merge_pipeline_profiles(&profiler).to_tree();

        let actuals = collect_actuals_by_plan_node_id_from_profile_trees(&[tree]);

        assert_eq!(
            actuals.get(&4).copied(),
            Some(ActualMetrics {
                output_rows: 8,
                total_time_ns: 900_000,
                peak_mem_bytes: Some(4096),
                total_time_max_ns: 900_000,
                total_time_min_ns: 900_000,
                ..ActualMetrics::default()
            })
        );
    }

    #[test]
    fn summarizes_distributed_profile_attribution_from_trees() {
        let profiler = Profiler::new("fragment");
        profiler.counter_set("TaskWallTime", ProfileUnit::TimeNs, 20_000);
        let driver = profiler.child("Pipeline (id=0)").child("Driver (id=0)");
        driver.counter_set("DriverTotalTime", ProfileUnit::TimeNs, 10_000);
        driver.counter_set("DriverBlockedTime", ProfileUnit::TimeNs, 4_500);
        driver.counter_set("DriverInputEmptyTime", ProfileUnit::TimeNs, 2_000);
        driver.counter_set("DriverOutputFullTime", ProfileUnit::TimeNs, 1_500);
        driver.counter_set("DriverDependencyWaitTime", ProfileUnit::TimeNs, 1_000);
        add_operator_metrics(&driver, "EXCHANGE_SOURCE (plan_node_id=2)", 8, 3_000, 512);
        let exchange_unique = driver
            .child("EXCHANGE_SOURCE (plan_node_id=2)")
            .child("UniqueMetrics");
        exchange_unique.counter_set("WaitTime", ProfileUnit::TimeNs, 700);
        exchange_unique.counter_set("ReceiverProcessTotalTime", ProfileUnit::TimeNs, 300);
        add_operator_metrics(&driver, "DATA_STREAM_SINK (plan_node_id=3)", 8, 2_000, 256);
        let sink_unique = driver
            .child("DATA_STREAM_SINK (plan_node_id=3)")
            .child("UniqueMetrics");
        sink_unique.counter_set("NetworkTime", ProfileUnit::TimeNs, 900);
        let scan_unique = driver.child("SCAN (plan_node_id=4)").child("UniqueMetrics");
        scan_unique.counter_set("IOTaskExecTime", ProfileUnit::TimeNs, 1_100);

        let summary = collect_distributed_profile_summary_from_profile_trees(&[profiler.to_tree()]);

        assert_eq!(summary.task_count, 1);
        assert_eq!(summary.task_wall_max_ns, 20_000);
        assert_eq!(summary.task_wall_sum_ns, 20_000);
        assert_eq!(summary.driver_total_time_ns, 10_000);
        assert_eq!(summary.operator_active_time_ns, 5_000);
        assert_eq!(summary.driver_blocked_time_ns, 4_500);
        assert_eq!(summary.source_wait_time_ns, 2_000);
        assert_eq!(summary.sink_wait_time_ns, 1_500);
        assert_eq!(summary.dependency_wait_time_ns, 1_000);
        assert_eq!(summary.exchange_wait_time_ns, 700);
        assert_eq!(summary.exchange_process_time_ns, 300);
        assert_eq!(summary.network_time_ns, 900);
        assert_eq!(summary.scan_io_time_ns, 1_100);
    }

    #[test]
    fn sums_named_profile_counters_from_trees() {
        let make_tree = |files_pruned: i64, unsupported: i64| {
            let profiler = Profiler::new("fragment");
            let common = profiler
                .child("Pipeline (id=0)")
                .child("Driver (id=0)")
                .child("SCAN (plan_node_id=1)")
                .child("CommonMetrics");
            common.counter_set(
                "IcebergRuntimeFilePruning/FilesPruned",
                ProfileUnit::Unit,
                files_pruned,
            );
            common.counter_set(
                "IcebergRuntimeFilePruning/Unsupported",
                ProfileUnit::Unit,
                unsupported,
            );
            profiler.to_tree()
        };
        let names = [
            "IcebergRuntimeFilePruning/FilesPruned",
            "IcebergRuntimeFilePruning/Unsupported",
        ];

        let sums = super::sum_profile_counters_by_name_from_profile_trees(
            &[make_tree(1, 0), make_tree(2, 3)],
            &names,
        );

        assert_eq!(sums["IcebergRuntimeFilePruning/FilesPruned"], 3);
        assert_eq!(sums["IcebergRuntimeFilePruning/Unsupported"], 3);
    }

    #[test]
    fn sums_connector_page_index_counters_across_trees_saturating() {
        let make_tree = |attempts: i64, fallbacks: i64, considered: i64, pruned: i64| {
            let profiler = Profiler::new("fragment");
            let common = profiler
                .child("Pipeline (id=0)")
                .child("Driver (id=0)")
                .child("SCAN (plan_node_id=1)")
                .child("CommonMetrics");
            common.counter_set(
                "ConnectorFilePageIndexAttempts",
                ProfileUnit::Unit,
                attempts,
            );
            common.counter_set(
                "ConnectorFilePageIndexFallbacks",
                ProfileUnit::Unit,
                fallbacks,
            );
            common.counter_set(
                "ConnectorFilePageIndexRowsConsidered",
                ProfileUnit::Unit,
                considered,
            );
            common.counter_set(
                "ConnectorFilePageIndexRowsPruned",
                ProfileUnit::Unit,
                pruned,
            );
            profiler.to_tree()
        };
        let names = [
            "ConnectorFilePageIndexAttempts",
            "ConnectorFilePageIndexFallbacks",
            "ConnectorFilePageIndexRowsConsidered",
            "ConnectorFilePageIndexRowsPruned",
        ];

        let sums = super::sum_profile_counters_by_name_from_profile_trees(
            &[make_tree(i64::MAX, 1, 40, 25), make_tree(1, 2, 60, 35)],
            &names,
        );

        assert_eq!(sums["ConnectorFilePageIndexAttempts"], i64::MAX);
        assert_eq!(sums["ConnectorFilePageIndexFallbacks"], 3);
        assert_eq!(sums["ConnectorFilePageIndexRowsConsidered"], 100);
        assert_eq!(sums["ConnectorFilePageIndexRowsPruned"], 60);
    }

    #[test]
    fn collects_phase_timers_and_minmax_from_tree() {
        let profiler = Profiler::new("Fragment");
        let op = profiler.child("HASH JOIN (plan_node_id=9)");
        let common = op.child("CommonMetrics");
        common.add_counter("PullRowNum", ProfileUnit::Unit).set(100);
        let total = common.add_timer("OperatorTotalTime");
        total.set(44_000);
        total.set_min(43_000);
        total.set_max(46_000);
        common
            .add_counter("OperatorPeakMemoryUsage", ProfileUnit::Bytes)
            .set(640);
        common.add_timer("BuildHashTableTime").set(0);
        common.add_timer("SearchHashTableTime").set(20_000);
        common.add_timer("OutputBuildColumnTime").set(6_000);
        common.add_timer("OutputProbeColumnTime").set(9_000);

        let tree = profiler.to_tree();
        let actuals = collect_actuals_by_plan_node_id_from_profile_trees(&[tree]);
        let m = actuals.get(&9).expect("node 9 metrics");
        assert_eq!(m.output_rows, 100);
        assert_eq!(m.total_time_ns, 44_000);
        assert_eq!(m.total_time_max_ns, 46_000);
        assert_eq!(m.total_time_min_ns, 43_000);
        assert_eq!(m.search_ns, 20_000);
        assert_eq!(m.out_build_ns, 6_000);
        assert_eq!(m.out_probe_ns, 9_000);
        assert_eq!(m.build_ht_ns, 0);
    }

    #[test]
    fn collects_per_fragment_metrics_with_reused_plan_node_ids() {
        // Both fragments have root node 9 and scan node 4. Only the two
        // instances explicitly attributed to fragment A may be merged.
        use super::FragmentProfileTree;

        let a_id = FragmentId::new(0);
        let b_id = FragmentId::new(1);
        let make_a = |active: i64, blocked: i64| {
            let p = Profiler::new("execute_fragment (plan_node_id=9)");
            let pipeline = p.child("Pipeline (id=0)");
            pipeline.counter_set("DriverTotalTime", ProfileUnit::TimeNs, 1);
            let driver = pipeline.child("Driver (id=0)");
            driver.counter_set("DriverBlockedTime", ProfileUnit::TimeNs, blocked);
            add_operator_metrics(&driver, "HASH JOIN (plan_node_id=9)", 1, active, 0);
            add_operator_metrics(&driver, "SCAN (plan_node_id=4)", 1, 0, 0);
            p.to_tree()
        };
        let make_b = || {
            let p = Profiler::new("execute_fragment (plan_node_id=9)");
            let pipeline = p.child("Pipeline (id=0)");
            pipeline.counter_set("DriverTotalTime", ProfileUnit::TimeNs, 1);
            let driver = pipeline.child("Driver (id=0)");
            driver.counter_set("DriverBlockedTime", ProfileUnit::TimeNs, 300);
            add_operator_metrics(&driver, "SCAN (plan_node_id=4)", 7, 5_000, 0);
            p.to_tree()
        };

        let trees = [
            FragmentProfileTree::for_fragment(a_id, make_a(10_000, 100)),
            FragmentProfileTree::for_fragment(a_id, make_a(20_000, 200)),
            FragmentProfileTree::for_fragment(b_id, make_b()),
        ];
        let by_fragment = collect_per_fragment_profile_summaries(&trees);
        assert_eq!(by_fragment.len(), 2);
        let a = &by_fragment[&a_id];
        assert_eq!(a.task_count, 2);
        assert_eq!(a.operator_active_time_ns, 30_000);
        assert_eq!(a.driver_blocked_time_ns, 300);
        let b = &by_fragment[&b_id];
        assert_eq!(b.task_count, 1);
        assert_eq!(b.operator_active_time_ns, 5_000);
        assert_eq!(b.driver_blocked_time_ns, 300);
        let actuals = collect_per_fragment_actuals(&trees);
        assert_eq!(actuals[&a_id][&4].output_rows, 2);
        assert_eq!(actuals[&b_id][&4].output_rows, 7);
    }

    #[test]
    fn missing_final_info_retains_exact_task_without_fabricating_operator_metrics() {
        let identity = TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(31, 41), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(2).unwrap(),
            TaskId::new(4).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let mut builder = ProfileTerminalBuilder::new();
        builder.apply_missing_task_information(identity, FragmentId::new(7));
        let profiles = builder.finish().into_profiles();
        assert_eq!(profiles.len(), 1);
        assert_eq!(profiles[0].fragment_id(), Some(FragmentId::new(7)));
        assert_eq!(profiles[0].tree.root.name, "Task (stage=2 task=4)");
        let common = &profiles[0].tree.root.children[0];
        assert_eq!(common.name, COMMON_METRICS);
        assert_eq!(common.counters.len(), 1);
        assert_eq!(common.counters[0].name, "FinalTaskInfoUnavailable");
        assert_eq!(common.counters[0].value, 1);
        assert!(common.children.is_empty());
        assert!(!profiles[0].has_runtime_statistics());
        assert!(collect_per_fragment_profile_summaries(&profiles).is_empty());
        assert_eq!(
            collect_distributed_profile_summary_from_profile_trees(&[profiles[0].tree.clone()])
                .task_count,
            0
        );
        assert!(
            collect_actuals_by_plan_node_id_from_profile_trees(&[profiles[0].tree.clone()])
                .is_empty()
        );
    }

    fn finished_task_info(stage: u32, task: u32, operators: Vec<OperatorStats>) -> FinalTaskInfo {
        let identity = TaskIdentity::new(
            QueryExecutionId::new(
                QueryId::new(31, 41),
                AttemptId::new(1).expect("nonzero attempt"),
            )
            .expect("execution id"),
            StageId::new(stage).expect("nonzero stage"),
            TaskId::new(task).expect("nonzero task"),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let key = FinalTaskInfoKey::new(identity, TaskStopVersion::FIRST);
        FinalTaskInfo::try_new(key, operators, false).expect("a matching final info")
    }

    fn lane_operator(name: &str, rows: &[u64]) -> OperatorStats {
        let inputs = rows
            .iter()
            .copied()
            .map(super::LaneInputStats::single)
            .reduce(super::LaneInputStats::merge)
            .unwrap();
        OperatorStats::new(3, SafeDetail::truncating(name)).with_lane_inputs(inputs)
    }

    #[test]
    fn lane_inputs_merge_instances_across_distinct_tasks_and_ignore_final_rereads() {
        use super::SqlExplainLaneInput;
        let fragment = FragmentId::new(7);
        let mut builder = ProfileTerminalBuilder::new();
        for (task, rows, width) in [(4, [6, 0, 0, 0], 1), (5, [2, 0, 3, 1], 3)] {
            let info = finished_task_info(
                2,
                task,
                vec![
                    lane_operator("sort", &rows),
                    lane_operator("sink", &rows[..width]),
                    lane_operator("empty", &[0, 0]),
                    OperatorStats::new(3, SafeDetail::truncating("source"))
                        .with_lane_inputs(super::LaneInputStats::NotApplicable),
                    OperatorStats::new(3, SafeDetail::truncating("disabled")),
                ],
            );
            for _ in 0..2 {
                builder.apply_task_operator_stats(&info, fragment).unwrap();
            }
            let mut one = ProfileTerminalBuilder::new();
            one.apply_task_operator_stats(&info, fragment).unwrap();
            let single = one.finish_analysis().1[&(fragment, 3)]["sort"];
            assert_eq!(single.mean(), Some(1.5));
            let percent = single.relative_stddev_percent().unwrap();
            assert_eq!(
                format!("{percent:.2}"),
                if task == 4 { "173.21" } else { "74.54" }
            );
        }
        let (profiles, groups) = builder.finish_analysis();
        assert_eq!(profiles.into_profiles().len(), 2);
        let inputs = &groups[&(fragment, 3)];
        assert_eq!(
            inputs["sort"],
            SqlExplainLaneInput::Complete {
                nonempty: 4,
                instances: 8,
                sum: 12,
                sum_squares: 50,
            }
        );
        assert_eq!(inputs["sort"].mean(), Some(1.5));
        assert_eq!(
            format!("{:.2}", inputs["sort"].relative_stddev_percent().unwrap()),
            "133.33"
        );
        assert_eq!(
            inputs["sink"],
            SqlExplainLaneInput::Complete {
                nonempty: 3,
                instances: 4,
                sum: 11,
                sum_squares: 49,
            }
        );
        assert_eq!(inputs["source"], SqlExplainLaneInput::NotApplicable);
        assert_eq!(inputs["disabled"], SqlExplainLaneInput::Unavailable);
        assert_eq!(inputs["empty"].mean(), Some(0.0));
        assert_eq!(inputs["empty"].relative_stddev_percent(), None);
    }

    #[test]
    fn absent_task_operator_or_summary_and_truncation_leave_lane_inputs_incomplete() {
        use super::SqlExplainLaneInput;
        let fragment = FragmentId::new(7);
        let complete = finished_task_info(2, 4, vec![lane_operator("sort", &[1])]);
        let other = finished_task_info(2, 5, vec![]);
        let unobserved = OperatorStats::new(3, SafeDetail::truncating("sort"));
        for next in [
            None,
            Some(other.clone()),
            Some(finished_task_info(2, 5, vec![unobserved])),
            Some(
                FinalTaskInfo::try_new(other.key(), vec![lane_operator("sort", &[1])], true)
                    .unwrap(),
            ),
        ] {
            let mut builder = ProfileTerminalBuilder::new();
            builder
                .apply_task_operator_stats(&complete, fragment)
                .unwrap();
            if let Some(info) = next {
                builder.apply_task_operator_stats(&info, fragment).unwrap();
            } else {
                builder.apply_missing_task_information(other.key().identity(), fragment);
            }
            let inputs = builder.finish_analysis().1[&(fragment, 3)]["sort"];
            assert_eq!(inputs, SqlExplainLaneInput::Incomplete);
            assert!(inputs.mean().is_none());
            assert!(inputs.relative_stddev_percent().is_none());
        }
    }

    /// Exercise the coordinator's reader as missing telemetry would silently
    /// omit the RuntimeFilterApply line.
    #[test]
    fn a_final_node_execution_contribution_produces_the_runtime_filter_apply_line() {
        let execution_id =
            QueryExecutionId::new(QueryId::new(10, 20), AttemptId::new(1).expect("attempt id"))
                .expect("execution id");
        let telemetry = runtime_filter_contribution(1, 11, 6_000, 20);

        let mut builder = ProfileTerminalBuilder::new();
        builder
            .apply_runtime_filter_contribution(
                execution_id,
                test_worker_process_id_value(1),
                &telemetry,
            )
            .expect("a final node execution contribution applies");

        let trees = builder
            .finish()
            .into_profiles()
            .into_iter()
            .map(super::FragmentProfileTree::into_tree)
            .collect::<Vec<_>>();
        let apply = super::collect_worker_runtime_filter_apply_from_profile_trees(&trees)
            .expect("the carried contribution renders an apply line");
        assert_eq!(
            apply.to_string(),
            "RuntimeFilterApply: input_rows=6000 output_rows=20"
        );
    }

    /// An operator's carried counters land where this coordinator's own readers
    /// look for them.
    ///
    /// The defect this catches: a rebuilt task tree that keeps the rows and
    /// the time and drops everything else. The producer stays correct, the
    /// projection stays correct, the wire stays correct -- and every
    /// name-keyed counter reader in `completion.rs` still reports zero,
    /// because the names never made it into a tree. This drives the real
    /// projection this coordinator consumes and then asks this coordinator's own
    /// formatter, rather than asserting on the tree shape.
    #[test]
    fn an_operators_carried_counters_reach_this_coordinators_counter_readers() {
        use novarocks_execution_types::status::OperatorCounter;

        let mut builder = ProfileTerminalBuilder::new();
        builder
            .apply_task_operator_stats(
                &finished_task_info(
                    2,
                    4,
                    vec![
                        OperatorStats::new(3, SafeDetail::new("ConnectorScan").expect("detail"))
                            .with_rows(0, 6)
                            .with_counters(vec![
                                OperatorCounter::new(
                                    SafeDetail::new("ConnectorPageSourcesOpened").unwrap(),
                                    2,
                                ),
                                OperatorCounter::new(
                                    SafeDetail::new("ConnectorSplitsRead").unwrap(),
                                    5,
                                ),
                            ]),
                    ],
                ),
                FragmentId::new(7),
            )
            .expect("task operator statistics");

        let trees = builder
            .finish()
            .into_profiles()
            .into_iter()
            .map(super::FragmentProfileTree::into_tree)
            .collect::<Vec<_>>();
        assert_eq!(
            super::format_counter_sums_from_profile_trees(
                &trees,
                &["ConnectorPageSourcesOpened", "ConnectorSplitsRead"],
                "ConnectorMetrics",
            ),
            Some("ConnectorMetrics: ConnectorPageSourcesOpened=2 ConnectorSplitsRead=5".to_owned()),
        );
    }

    #[test]
    fn merge_rows_keep_each_task_zero_truncation_and_absence_in_the_original_fragment() {
        use novarocks_execution_types::status::OperatorCounter;
        let fragment = FragmentId::new(7);
        let mut builder = ProfileTerminalBuilder::new();
        let metric = |name: &str, value| OperatorCounter::new(SafeDetail::truncating(name), value);
        let source = OperatorStats::new(3, SafeDetail::truncating("remoteSource"))
            .with_counters(vec![
                metric("receivedRows", 5),
                metric("mergedRows", 4),
                metric("skippedRows", 2),
            ])
            .with_output_rows(2)
            .with_peak_memory_bytes(31);
        let relay = OperatorStats::new(3, SafeDetail::truncating("LocalExchangeSource"))
            .with_output_rows(9)
            .with_peak_memory_bytes(70);
        let partial = OperatorStats::new(3, SafeDetail::truncating("remoteSource"))
            .with_output_rows(0)
            .with_counters(vec![metric("mergedRows", 0)])
            .with_counters_truncated();
        let info = finished_task_info(2, 4, vec![relay, source.clone()]);
        for report in [
            &info,
            &info,
            &finished_task_info(2, 5, vec![partial]),
            &finished_task_info(2, 6, vec![]),
        ] {
            builder.apply_task_operator_stats(report, fragment).unwrap();
        }
        builder
            .apply_task_operator_stats(&finished_task_info(3, 1, vec![source]), FragmentId::new(8))
            .unwrap();
        builder.apply_missing_task_information(
            finished_task_info(2, 7, vec![]).key().identity(),
            fragment,
        );
        let profiles = builder.finish().into_profiles();
        let tasks = super::collect_merge_tasks(&profiles, fragment, 3);
        assert_eq!(tasks.len(), 4);
        let first = &tasks[0];
        assert_eq!(
            (first.received, first.merged, first.skipped, first.output),
            (Some(5), Some(4), Some(2), Some(2))
        );
        assert_eq!(first.peak_bytes, Some(31));
        assert_eq!(first.time_ns, None);
        assert!(!first.counters_truncated);
        assert_eq!(tasks[1].merged, Some(0));
        assert_eq!(tasks[1].output, Some(0));
        assert_eq!(tasks[1].skipped, None);
        assert!(tasks[1].counters_truncated);
        assert!(
            tasks[2..]
                .iter()
                .all(|t| t.merged.is_none() && t.output.is_none())
        );
        assert_ne!(tasks[2].scope, tasks[3].scope);
    }

    #[test]
    fn exchange_output_preserves_each_task_and_missing_counter() {
        let make_task = |name, rows: Option<i64>| {
            let task = super::RuntimeProfile::new(name);
            let counters = task
                .child("EXCHANGE_SINK (plan_node_id=13)")
                .child(super::OPERATOR_COUNTERS);
            counters.counter_set_unit("UnitsPublished", 3);
            if let Some(rows) = rows {
                counters.counter_set_unit("RowsPublished", rows);
            }
            task.to_tree()
        };
        let trees = [
            make_task("Task (stage=2 task=4)", Some(60)),
            make_task("Task (stage=2 task=5)", None),
        ];
        assert_eq!(
            super::format_exchange_output_from_profile_trees(&trees),
            [
                "ExchangeOutput: scope=\"Task (stage=2 task=4)\" operator=\"EXCHANGE_SINK (plan_node_id=13)\" UnitsPublished=3 RowsPublished=60",
                "ExchangeOutput: scope=\"Task (stage=2 task=5)\" operator=\"EXCHANGE_SINK (plan_node_id=13)\" UnitsPublished=3",
            ],
        );
    }

    #[test]
    fn scan_rows_count_only_rows_reported_by_the_scan_source() {
        use novarocks_execution_types::status::OperatorCounter;

        let fragment_id = FragmentId::new(7);
        let mut builder = ProfileTerminalBuilder::new();
        for (task, rows) in [(4, 1), (5, 2), (6, 0)] {
            let scan = OperatorStats::new(3, SafeDetail::new("ConnectorScan").unwrap())
                .with_output_rows(rows)
                .with_counters(vec![OperatorCounter::new(
                    SafeDetail::new(SCAN_SOURCE_ROWS_READ).unwrap(),
                    rows as i64,
                )]);
            let relay = OperatorStats::new(3, SafeDetail::new("LocalExchangeSource").unwrap())
                .with_output_rows(rows);
            builder
                .apply_task_operator_stats(
                    &finished_task_info(2, task, vec![scan, relay]),
                    fragment_id,
                )
                .unwrap();
        }
        let actuals = collect_per_fragment_actuals(&builder.finish().into_profiles());
        assert_eq!(actuals[&fragment_id][&3].reported_output_rows(), 3);
    }

    #[test]
    fn join_key_work_keeps_original_task_counters_separate_and_absence_visible() {
        use novarocks_execution_types::status::OperatorCounter;

        let mut builder = ProfileTerminalBuilder::new();
        for (task, partitions, workers) in [(4, 4, 3), (5, 1, 2)] {
            let counters = [
                ("JoinFullPartitions", partitions),
                ("JoinFullDirect", i64::from(partitions == 1)),
                ("JoinKProgressWorkers", workers),
            ]
            .into_iter()
            .map(|(name, value)| OperatorCounter::new(SafeDetail::new(name).unwrap(), value))
            .collect();
            builder
                .apply_task_operator_stats(
                    &finished_task_info(
                        2,
                        task,
                        vec![
                            OperatorStats::new(
                                3,
                                SafeDetail::new("COMPILED_JOIN_FINALIZE").unwrap(),
                            )
                            .with_counters(counters),
                            OperatorStats::new(4, SafeDetail::new("OtherOperator").unwrap()),
                        ],
                    ),
                    FragmentId::new(7),
                )
                .unwrap();
        }
        let trees = builder
            .finish()
            .into_profiles()
            .into_iter()
            .map(super::FragmentProfileTree::into_tree)
            .collect::<Vec<_>>();
        let lines = super::format_join_key_work_from_profile_trees(&trees);
        assert_eq!(lines.len(), 2);
        assert!(lines[0].contains("Task (stage=2 task=4)"));
        assert!(lines[0].contains("JoinFullPartitions=4"));
        assert!(lines[0].contains("JoinFullDirect=0"));
        assert!(lines[0].contains("JoinKProgressWorkers=3"));
        assert!(lines[1].contains("Task (stage=2 task=5)"));
        assert!(lines[1].contains("JoinFullPartitions=1"));
        assert!(lines[1].contains("JoinFullDirect=1"));
        assert!(lines[1].contains("JoinKProgressWorkers=2"));
        assert!(
            lines
                .iter()
                .all(|line| !line.contains("JoinGroupPartitions"))
        );
    }

    #[test]
    fn peak_memory_keeps_only_reported_instance_maxima_in_the_original_fragment() {
        let mut builder = ProfileTerminalBuilder::new();
        let scan = || OperatorStats::new(3, SafeDetail::truncating("scan"));
        let left = FragmentId::new(7);
        let right = FragmentId::new(8);
        for (fragment, info) in [
            (
                left,
                finished_task_info(
                    2,
                    4,
                    vec![
                        scan().with_output_rows(8).with_peak_memory_bytes(64),
                        OperatorStats::new(3, SafeDetail::truncating("filter"))
                            .with_peak_memory_bytes(32),
                        OperatorStats::new(4, SafeDetail::truncating("project"))
                            .with_peak_memory_bytes(0),
                        OperatorStats::new(5, SafeDetail::truncating("sink")).with_output_rows(5),
                    ],
                ),
            ),
            (
                left,
                finished_task_info(
                    2,
                    5,
                    vec![scan().with_output_rows(1).with_peak_memory_bytes(48)],
                ),
            ),
            (
                left,
                finished_task_info(2, 6, vec![scan().with_output_rows(2)]),
            ),
            (
                right,
                finished_task_info(3, 1, vec![scan().with_peak_memory_bytes(u64::MAX)]),
            ),
        ] {
            builder.apply_task_operator_stats(&info, fragment).unwrap();
        }
        let actuals = collect_per_fragment_actuals(&builder.finish().into_profiles());
        assert_eq!(actuals[&left][&3].output_rows, 11);
        assert_eq!(actuals[&left][&3].peak_mem_bytes, Some(64));
        assert_eq!(actuals[&left][&4].peak_mem_bytes, Some(0));
        assert_eq!(actuals[&left][&5].peak_mem_bytes, None);
        assert_eq!(actuals[&right][&3].peak_mem_bytes, Some(u64::MAX));
    }

    #[test]
    fn a_task_profile_keeps_the_fragment_supplied_by_the_caller() {
        let mut builder = ProfileTerminalBuilder::new();
        builder
            .apply_task_operator_stats(
                &finished_task_info(
                    2,
                    4,
                    vec![
                        OperatorStats::new(5, SafeDetail::new("HASH_JOIN").expect("detail"))
                            .with_rows(6, 3)
                            .with_wall_time(std::time::Duration::from_nanos(10_000)),
                        OperatorStats::new(3, SafeDetail::new("SCAN").expect("detail"))
                            .with_rows(0, 6)
                            .with_wall_time(std::time::Duration::from_nanos(4_000)),
                    ],
                ),
                FragmentId::new(7),
            )
            .expect("task operator statistics");
        // A second task of the same stage: two instances of one fragment merge
        // under the one key rather than becoming two fragments.
        builder
            .apply_task_operator_stats(
                &finished_task_info(
                    2,
                    5,
                    vec![
                        OperatorStats::new(3, SafeDetail::new("SCAN").expect("detail"))
                            .with_rows(0, 2)
                            .with_wall_time(std::time::Duration::from_nanos(1_000)),
                    ],
                ),
                FragmentId::new(7),
            )
            .expect("task operator statistics");

        let profiles = builder.finish().into_profiles();
        assert_eq!(profiles.len(), 2);
        assert!(
            profiles[0]
                .tree
                .root
                .name
                .starts_with("Task (stage=2 task=4"),
            "{}",
            profiles[0].tree.root.name
        );

        let by_fragment = collect_per_fragment_profile_summaries(&profiles);
        assert_eq!(
            by_fragment.keys().copied().collect::<Vec<_>>(),
            vec![FragmentId::new(7)],
            "the only fragment key is the sealed fragment the caller named"
        );
        let fragment = &by_fragment[&FragmentId::new(7)];
        assert_eq!(fragment.task_count, 2);
        assert_eq!(fragment.operator_active_time_ns, 15_000);
    }

    #[test]
    fn collects_actuals_clamps_negative_operator_total_time() {
        let profiler = Profiler::new("Fragment");
        let op = profiler.child("SCAN (plan_node_id=2)");
        let common = op.child("CommonMetrics");
        let total = common.add_timer("OperatorTotalTime");
        total.set(-10_000);
        total.set_min(-5_000);
        total.set_max(-1_000);

        let tree = profiler.to_tree();
        let actuals = collect_actuals_by_plan_node_id_from_profile_trees(&[tree]);
        let m = actuals.get(&2).expect("node 2 metrics");
        assert_eq!(m.total_time_ns, 0);
        assert_eq!(m.total_time_min_ns, 0);
        assert_eq!(m.total_time_max_ns, 0);
    }

    #[test]
    fn merge_actual_metrics_keeps_min_from_winning_total_time_source() {
        let mut actuals = std::collections::HashMap::new();
        merge_actual_metrics(
            &mut actuals,
            9,
            ActualMetrics {
                output_rows: 100,
                total_time_ns: 100,
                peak_mem_bytes: Some(64),
                total_time_max_ns: 100,
                total_time_min_ns: 80,
                build_ht_ns: 20,
                search_ns: 30,
                out_build_ns: 35,
                out_probe_ns: 40,
                ..ActualMetrics::default()
            },
        );
        merge_actual_metrics(
            &mut actuals,
            9,
            ActualMetrics {
                output_rows: 3,
                total_time_ns: 10,
                peak_mem_bytes: Some(8),
                total_time_max_ns: 120,
                total_time_min_ns: 1,
                build_ht_ns: 25,
                search_ns: 10,
                out_build_ns: 45,
                out_probe_ns: 15,
                ..ActualMetrics::default()
            },
        );

        assert_eq!(
            actuals.get(&9).copied(),
            Some(ActualMetrics {
                output_rows: 103,
                total_time_ns: 100,
                peak_mem_bytes: Some(64),
                total_time_max_ns: 120,
                total_time_min_ns: 80,
                build_ht_ns: 25,
                search_ns: 30,
                out_build_ns: 45,
                out_probe_ns: 40,
                ..ActualMetrics::default()
            })
        );
    }
}
