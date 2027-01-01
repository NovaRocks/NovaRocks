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
    FinalTaskInfo, FinalTaskInfoKey, LaneInputStats, OperatorStats, QueryExecutionId,
};
use novarocks_physical_plan::FragmentId;
use novarocks_sql::compiler::SqlExplainLaneInput;

/// The counters a task's operator statistics are rendered as.
///
/// The same names the backend's own projection reads, so a profile built here
/// and a profile projected there describe one operator in one vocabulary.
const TASK_OPERATOR_INPUT_ROWS: &str = "PushRowNum";
const TASK_OPERATOR_OUTPUT_ROWS: &str = "PullRowNum";
/// Execution alone. Blocked time is kept apart from it.
const TASK_OPERATOR_EXECUTION_TIME: &str = "OperatorExecutionTime";
const TASK_OPERATOR_CPU_TIME: &str = "OperatorCpuTime";
const TASK_OPERATOR_BLOCKED_TIME: &str = "OperatorBlockedTime";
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

/// A Task under the name that the web UI and EXPLAIN share.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct PublicTask {
    /// The public number of its fragment.
    pub(crate) stage: u32,
    pub(crate) instance: usize,
}

impl std::fmt::Display for PublicTask {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // A Task is started once, so its attempt is always the first.
        write!(f, "Task {}.{}.0", self.stage, self.instance)
    }
}

/// The rows each plan node produced in one Task. Absent when an operator is
/// missing from the report. A pipeline then no longer shows its real end.
type NodeRows = Option<BTreeMap<i32, Option<u64>>>;

/// The last operator of a node in a pipeline holds what the node produced
/// there. A pipeline that ends by handing its rows to another one has not
/// finished its last node yet, so that node counts only where it continues.
fn output_rows_by_node(info: &FinalTaskInfo) -> NodeRows {
    if info.operator_stats_truncated() {
        return None;
    }
    let mut pipelines = BTreeMap::<_, BTreeMap<_, _>>::new();
    let mut alone = Vec::new();
    for row in info.operator_stats() {
        match row.position() {
            Some(at) => {
                pipelines
                    .entry(at.pipeline_id)
                    .or_default()
                    .insert(at.operator_id, row);
            }
            // A row that names no place stands for itself. It reports rows
            // only if it saw some.
            None if row.output_rows().is_some() => alone.push(BTreeMap::from([(0, row)])),
            None => {}
        }
    }
    let mut rows = BTreeMap::new();
    for operators in pipelines.into_values().chain(alone) {
        let mut counted = HashSet::new();
        if let Some((_, last)) = operators.last_key_value()
            && last.local_handoff()
        {
            counted.insert(last.plan_node_id());
        }
        for row in operators.values().rev() {
            if counted.insert(row.plan_node_id()) {
                add_rows(&mut rows, row.plan_node_id(), row.output_rows());
            }
        }
    }
    Some(rows)
}

/// One unknown part leaves the whole sum unknown.
fn add_rows(rows: &mut BTreeMap<i32, Option<u64>>, node: i32, part: Option<u64>) {
    let sum = rows.entry(node).or_insert(Some(0));
    *sum = sum.zip(part).and_then(|(sum, part)| sum.checked_add(part));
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
    output_rows: NodeRows,
}

impl FragmentProfileTree {
    /// A tree whose facts belong to one sealed plan fragment.
    pub(crate) const fn for_fragment(fragment_id: FragmentId, tree: RuntimeProfileTree) -> Self {
        Self {
            fragment_id: Some(fragment_id),
            tree,
            operator_peaks: Vec::new(),
            output_rows: Some(BTreeMap::new()),
        }
    }

    /// A tree that belongs to no single fragment.
    pub(crate) const fn unattributed(tree: RuntimeProfileTree) -> Self {
        Self {
            fragment_id: None,
            tree,
            operator_peaks: Vec::new(),
            output_rows: Some(BTreeMap::new()),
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
struct FragmentInputs {
    tasks: usize,
    truncated: bool,
    operators: BTreeMap<(i32, String), OperatorInputs>,
}

#[derive(Default)]
struct OperatorInputs {
    /// Rows recorded. One Task can run an operator at several positions.
    reports: usize,
    /// Distinct Tasks among them. Each Task records all its rows in one go.
    tasks: usize,
    last_task: usize,
    summary: Option<LaneInputStats>,
    from_cache: Option<i64>,
    external: Option<i64>,
}

impl OperatorInputs {
    /// `task` numbers the Tasks of the fragment from one.
    fn record(&mut self, task: usize, statistics: &OperatorStats) {
        if std::mem::replace(&mut self.last_task, task) != task {
            self.tasks += 1;
        }
        if statistics.operator().as_str() == "scan" {
            // A truncated row may still carry one of the two complete counters.
            // Once a Task omits a value, later Tasks cannot restore that sum.
            let add = |previous: Option<i64>, name: &str| {
                let value = statistics
                    .counters()
                    .iter()
                    .find(|counter| counter.name().as_str() == name)?
                    .value();
                let sum = if self.reports == 0 { 0 } else { previous? };
                sum.checked_add(value)
            };
            self.from_cache = add(self.from_cache, "bytesReadFromCache");
            self.external = add(self.external, "bytesReadExternally");
        }
        self.summary = match (self.reports, self.summary, statistics.lane_inputs()) {
            (0, _, current) => current,
            (_, None, None) => None,
            (_, Some(previous), Some(current)) => Some(previous.merge(current)),
            _ => Some(LaneInputStats::Incomplete),
        };
        self.reports += 1;
    }

    fn project(self, tasks: usize, truncated: bool) -> SqlExplainLaneInput {
        if truncated || self.tasks != tasks {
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

#[derive(Clone, Default)]
pub(crate) struct NodeInputs {
    pub(crate) lanes: BTreeMap<String, SqlExplainLaneInput>,
    pub(crate) from_cache: Option<u64>,
    pub(crate) external: Option<u64>,
}

pub(crate) type InputsByNode = HashMap<(FragmentId, i32), NodeInputs>;

/// Whether every Task of the fragment reported every operator it ran. One
/// clipped or missing report marks all rows of the fragment as incomplete.
pub(crate) fn operators_are_complete(inputs: &InputsByNode, fragment: FragmentId) -> bool {
    let mut lanes = inputs
        .iter()
        .filter(|((owner, _), _)| *owner == fragment)
        .flat_map(|(_, node)| node.lanes.values())
        .peekable();
    lanes.peek().is_some()
        && !lanes.any(|lane| {
            matches!(
                lane,
                SqlExplainLaneInput::Incomplete | SqlExplainLaneInput::Unavailable
            )
        })
}

/// Pure consuming builder from neutral reports to the intent-safe
/// profile completion payload.
///
/// An execution can legitimately produce no fragment profile, so completion
/// deliberately does not impose a non-empty production invariant.
pub struct ProfileTerminalBuilder {
    final_keys: HashSet<FinalTaskInfoKey>,
    inputs: HashMap<FragmentId, FragmentInputs>,
    profiles: Vec<FragmentProfileTree>,
    runtime_filter_totals: RuntimeFilterProfileTotals,
    pub(super) scans: super::scan_supply::ScanSupplies,
}

impl ProfileTerminalBuilder {
    pub fn new() -> Self {
        Self {
            final_keys: HashSet::new(),
            inputs: HashMap::new(),
            profiles: Vec::new(),
            runtime_filter_totals: RuntimeFilterProfileTotals::default(),
            scans: Vec::new(),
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
        name: PublicTask,
    ) -> Result<(), DistributedQueryError> {
        // The collector already checked the requested actual-stop version.
        // Re-reading this exact final info cannot add another population.
        if !self.final_keys.insert(info.key()) {
            return Ok(());
        }
        let inputs = self.inputs.entry(fragment_id).or_default();
        inputs.tasks += 1;
        inputs.truncated |= info.operator_stats_truncated();
        let task = RuntimeProfile::new(name.to_string());
        if info.operator_stats_truncated() {
            // Recorded on the task rather than dropped: a missing operator and
            // an operator that did no work must not read the same way.
            task.child(COMMON_METRICS)
                .counter_set(OPERATOR_STATS_TRUNCATED, ProfileUnit::Unit, 1);
        }
        let mut operator_peaks = Vec::new();
        for statistics in info.operator_stats() {
            inputs
                .operators
                .entry((
                    statistics.plan_node_id(),
                    statistics.operator().as_str().to_owned(),
                ))
                .or_default()
                .record(inputs.tasks, statistics);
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
            let mut name = format!(
                "{} (plan_node_id={})",
                statistics.operator().as_str(),
                statistics.plan_node_id()
            );
            // Children share a name only if they are one operator. A node can
            // run the same operator in several pipelines of this Task.
            if let Some(position) = statistics.position() {
                name += &format!(
                    " (pipeline={} operator={})",
                    position.pipeline_id, position.operator_id
                );
            }
            let operator = task.child(name);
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
            if let Some(times) = statistics.times() {
                let execution = times.execution();
                for (name, time) in [
                    (TASK_OPERATOR_EXECUTION_TIME, execution.wall),
                    (TASK_OPERATOR_CPU_TIME, execution.cpu),
                    (TASK_OPERATOR_BLOCKED_TIME, times.blocked),
                ] {
                    let nanos = i64::try_from(time.as_nanos()).unwrap_or(i64::MAX);
                    common.counter_set(name, ProfileUnit::TimeNs, nanos);
                }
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
        profile.output_rows = output_rows_by_node(info);
        self.profiles.push(profile);
        Ok(())
    }

    /// Preserve an exact Task whose final info was unavailable. No operator,
    /// row count or wall time is fabricated for this missing observation.
    pub(crate) fn apply_missing_task_information(
        &mut self,
        fragment_id: FragmentId,
        name: PublicTask,
    ) {
        self.inputs.entry(fragment_id).or_default().tasks += 1;
        let task = RuntimeProfile::new(name.to_string());
        task.child(COMMON_METRICS)
            .counter_set(FINAL_TASK_INFO_UNAVAILABLE, ProfileUnit::Unit, 1);
        self.profiles.push(FragmentProfileTree::for_fragment(
            fragment_id,
            task.to_tree(),
        ));
    }

    pub(crate) fn finish_analysis(mut self) -> (FragmentProfileSet, InputsByNode) {
        let mut inputs = InputsByNode::new();
        for (fragment, reports) in self.inputs.drain() {
            for ((node, operator), observations) in reports.operators {
                let input = inputs.entry((fragment, node)).or_default();
                if operator == "scan" && observations.tasks == reports.tasks {
                    input.from_cache = observations.from_cache.and_then(|n| n.try_into().ok());
                    input.external = observations.external.and_then(|n| n.try_into().ok());
                }
                input.lanes.insert(
                    operator,
                    observations.project(reports.tasks, reports.truncated),
                );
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
    /// Absent when a report cannot tell what the node produced.
    pub(crate) output_rows: Option<i64>,
    scan_source_rows: Option<i64>,
    pub(crate) total_time_ns: i64,
    pub(crate) cpu_time_ns: i64,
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
    pub(crate) fn reported_output_rows(&self) -> Option<i64> {
        // A scan reports what its source read.
        self.scan_source_rows.or(self.output_rows)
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
    pub(crate) operator_cpu_time_ns: i64,
    pub(crate) operator_blocked_time_ns: i64,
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
            let operator = root.children.iter().find(|op| op.name.starts_with(&label));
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
                time_ns: counter(COMMON_METRICS, TASK_OPERATOR_EXECUTION_TIME),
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
    let mut actuals: HashMap<_, HashMap<i32, ActualMetrics>> = HashMap::new();
    let mut output = HashMap::new();
    for profile in profiles {
        if let Some(fragment_id) = profile.fragment_id()
            && profile.has_runtime_statistics()
        {
            let rows = output
                .entry(fragment_id)
                .or_insert(NodeRows::Some(BTreeMap::new()));
            match (rows.as_mut(), &profile.output_rows) {
                (Some(rows), Some(task)) => {
                    for (&node, &part) in task {
                        add_rows(rows, node, part);
                    }
                }
                _ => *rows = None,
            }
            let nodes = actuals.entry(fragment_id).or_default();
            collect_tree_rec(&profile.tree.root, nodes);
            for peak in &profile.operator_peaks {
                if let Some(metrics) = nodes.get_mut(&peak.node) {
                    metrics.peak_mem_bytes = metrics.peak_mem_bytes.max(Some(peak.bytes));
                }
            }
        }
    }
    for (fragment_id, rows) in output {
        let nodes = actuals.get_mut(&fragment_id).expect("a collected fragment");
        for (node, rows) in rows.into_iter().flatten() {
            if let Some(metrics) = nodes.get_mut(&node) {
                metrics.output_rows = rows.map(clamp_counter);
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
        operator_active_time_ns: counter_in_tree(tree, TASK_OPERATOR_EXECUTION_TIME),
        operator_cpu_time_ns: counter_in_tree(tree, TASK_OPERATOR_CPU_TIME),
        operator_blocked_time_ns: counter_in_tree(tree, TASK_OPERATOR_BLOCKED_TIME),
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
                counter_value_min_max(common, TASK_OPERATOR_EXECUTION_TIME);
            merge_actual_metrics(
                actuals,
                node_id,
                ActualMetrics {
                    output_rows: None,
                    scan_source_rows,
                    total_time_ns,
                    cpu_time_ns: profile_counter(common, TASK_OPERATOR_CPU_TIME),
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
    into.operator_cpu_time_ns = into
        .operator_cpu_time_ns
        .saturating_add(other.operator_cpu_time_ns);
    into.operator_blocked_time_ns = into
        .operator_blocked_time_ns
        .saturating_add(other.operator_blocked_time_ns);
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
    // Every operator of a node did work of its own, even when they overlapped.
    entry.total_time_ns = entry.total_time_ns.saturating_add(metrics.total_time_ns);
    entry.cpu_time_ns = entry.cpu_time_ns.saturating_add(metrics.cpu_time_ns);
    entry.total_time_min_ns = match (entry.total_time_min_ns, metrics.total_time_min_ns) {
        (0, incoming) => incoming,
        (current, 0) => current,
        (current, incoming) => current.min(incoming),
    };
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
mod tests;
