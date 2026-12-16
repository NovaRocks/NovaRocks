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
//! Projection from a runtime profile tree to task-protocol operator statistics.
//!
//! This lives beside the profile model rather than in either role, because the
//! backend produces the projection and the coordinator renders it: a copy on each
//! side would be two authorities over the same counter conventions.
//!
//! The counter names read here are the ones the pipeline driver writes and the
//! coordinator's own profile reader already keys by, so the task protocol reports
//! the same facts the pre-task profile path reported rather than inventing a
//! parallel vocabulary.

use std::collections::BTreeMap;
use std::time::Duration;

use crate::runtime::profile::{
    MEM_TRACKER_PROFILE_NODE, OPERATOR_PEAK_MEMORY_USAGE, ProfileCounter, ProfileNode, ProfileUnit,
    RuntimeProfileTree,
};
use crate::task_execution::status::{OperatorCounter, OperatorStatistics, SafeDetail};

/// The child profile that carries every operator's shared counters.
///
/// Its presence is also what identifies an operator node: `Pipeline (id=N)`
/// and `PipelineDriver (id=N)` carry a driver id in the same `(id=…)` shape a
/// plan node uses, and only the absence of this child separates them from a
/// real operator.
const COMMON_METRICS: &str = "CommonMetrics";

/// Rows pushed into an operator.
const INPUT_ROWS_COUNTER: &str = "PushRowNum";

/// Rows pulled out of an operator.
const OUTPUT_ROWS_COUNTER: &str = "PullRowNum";

/// Time an operator spent working, excluding IO, network and receiver waits.
///
/// This is the only per-operator time the pipeline records, and it is the one
/// the coordinator's profile reader already treats as the operator's time.
const WALL_TIME_COUNTER: &str = "OperatorTotalTime";

/// The counters that already have their own projected field.
///
/// Named once so the open counter set cannot report them a second time under
/// a different merge rule.
const PROJECTED_COUNTERS: &[&str] = &[
    INPUT_ROWS_COUNTER,
    OUTPUT_ROWS_COUNTER,
    WALL_TIME_COUNTER,
    OPERATOR_PEAK_MEMORY_USAGE,
];

/// Operator statistics projected from one profile tree, with what the tree
/// could not attribute.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct OperatorStatisticsProjection {
    statistics: Vec<OperatorStatistics>,
    unattributed_operators: usize,
}

impl OperatorStatisticsProjection {
    pub fn statistics(&self) -> &[OperatorStatistics] {
        &self.statistics
    }

    pub fn into_statistics(self) -> Vec<OperatorStatistics> {
        self.statistics
    }

    /// How many operator profile nodes carried no plan-node id.
    ///
    /// Such a node is dropped rather than attributed to a neighbour or to node
    /// zero, so this count is the only trace it leaves. The result-buffer sink
    /// is the ordinary case: it is a runtime bridge that names itself
    /// `plan_node_id=-1` because it belongs to no plan node at all.
    pub const fn unattributed_operators(&self) -> usize {
        self.unattributed_operators
    }

    pub const fn is_empty(&self) -> bool {
        self.statistics.is_empty()
    }
}

/// Projects one fragment-instance profile tree onto per-operator statistics.
///
/// Entries are keyed by plan-node id *and* operator name: one plan node can
/// own several operators (a hash join's build and probe halves are two), and
/// merging them would report a sum no single operator ever observed. Copies of
/// the same operator across parallel drivers do merge, because they are the
/// same operator running at a degree the plan chose.
///
/// The caller bounds the result: `TaskStatusReporter::record_operator_statistics`
/// owns the `FINAL_TASK_INFO_MAX_OPERATORS` truncation and its explicit marker,
/// so this returns every attributable operator in a stable order and lets that
/// one owner decide what fits.
pub fn project_operator_statistics(tree: &RuntimeProfileTree) -> OperatorStatisticsProjection {
    let mut merged: BTreeMap<OperatorKey, MergedOperator> = BTreeMap::new();
    let mut unattributed_operators = 0_usize;
    visit(&tree.root, &mut merged, &mut unattributed_operators);

    let statistics = merged
        .into_iter()
        .map(|(key, merged)| merged.finish(key))
        .collect();
    OperatorStatisticsProjection {
        statistics,
        unattributed_operators,
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct OperatorKey {
    plan_node_id: i32,
    operator: String,
}

#[derive(Clone, Debug, Default)]
struct MergedOperator {
    input_rows: Option<u64>,
    output_rows: Option<u64>,
    wall_time_nanos: Option<u64>,
    peak_memory_bytes: Option<u64>,
    /// Every other counter this operator's own subtree carried, summed by
    /// name across parallel drivers.
    ///
    /// A `BTreeMap` so the projection is ordered: two backends running the
    /// same plan publish the same counters in the same order, which is what
    /// makes a rendered profile comparable between runs.
    counters: BTreeMap<String, i64>,
}

impl MergedOperator {
    /// Sums the counting counters an operator's own subtree carries, including
    /// the ones in `CommonMetrics` that the projected fields do not
    /// take.
    ///
    /// Only counters the producer declared as counts are carried. Parallel
    /// drivers each run their own copy of the operator over a disjoint slice
    /// of the input, so their counts add up -- but their *times* and *sizes*
    /// do not: those drivers run concurrently, and the honest merge is a
    /// maximum, an average, or a distribution depending on the counter. Every
    /// such counter that matters gets its own projected field with its own
    /// stated merge, the way `OperatorTotalTime` does; folding them in here
    /// under one rule would invent a number no driver observed.
    ///
    /// Bounded by the traversal itself: it stops at the next operator node, so
    /// a parent operator never absorbs a child operator's counters.
    fn absorb_subtree_counters(&mut self, node: &ProfileNode) {
        for child in &node.children {
            if child.name == COMMON_METRICS {
                // `absorb` already took this child, including its extras.
                // Taking it again here would double every count in it.
                continue;
            }
            if child
                .children
                .iter()
                .any(|grandchild| grandchild.name == COMMON_METRICS)
            {
                // A nested operator. Its counters are its own entry's.
                continue;
            }
            for counter in &child.counters {
                self.absorb_counting_counter(counter);
            }
            self.absorb_subtree_counters(child);
        }
    }

    /// Absorbs one counter if it is a count this projection can merge.
    fn absorb_counting_counter(&mut self, counter: &ProfileCounter) {
        if PROJECTED_COUNTERS.contains(&counter.name.as_str()) {
            return;
        }
        if !matches!(counter.unit, ProfileUnit::Unit | ProfileUnit::None) {
            return;
        }
        let total = self.counters.entry(counter.name.clone()).or_default();
        *total = total.saturating_add(counter.value);
    }

    fn absorb(&mut self, common: &ProfileNode) {
        // Parallel drivers each run their own copy of the operator over a
        // disjoint slice of the input, so their row counts add up.
        merge_sum(
            &mut self.input_rows,
            counter_sum(common, INPUT_ROWS_COUNTER),
        );
        merge_sum(
            &mut self.output_rows,
            counter_sum(common, OUTPUT_ROWS_COUNTER),
        );
        // Those same drivers run concurrently, so the elapsed time the
        // operator cost is the longest one, not their total or their average.
        merge_max(
            &mut self.wall_time_nanos,
            counter_max(common, WALL_TIME_COUNTER),
        );
        // This projection is diagnostic. The final Task row independently
        // reads the instances registered with its measurement owner.
        merge_max(
            &mut self.peak_memory_bytes,
            counter_max(common, OPERATOR_PEAK_MEMORY_USAGE),
        );
        // Everything else `CommonMetrics` carries. A scan's conjunct rows live
        // here beside the projected counters, and dropping them made
        // every reader of those names report zero.
        for counter in &common.counters {
            self.absorb_counting_counter(counter);
        }
    }

    fn finish(self, key: OperatorKey) -> OperatorStatistics {
        let mut statistics = OperatorStatistics::new(
            key.plan_node_id,
            // Operator names are short kind labels; the bound only bites on a
            // name no operator in this engine produces, and losing its tail is
            // better than losing the whole entry.
            SafeDetail::truncating(&key.operator),
        );
        if let Some(input_rows) = self.input_rows {
            statistics = statistics.with_input_rows(input_rows);
        }
        if let Some(output_rows) = self.output_rows {
            statistics = statistics.with_output_rows(output_rows);
        }
        if let Some(nanos) = self.wall_time_nanos {
            statistics = statistics.with_wall_time(Duration::from_nanos(nanos));
        }
        if let Some(bytes) = self.peak_memory_bytes {
            statistics = statistics.with_peak_memory_bytes(bytes);
        }
        if !self.counters.is_empty() {
            statistics = statistics.with_counters(
                self.counters
                    .into_iter()
                    .map(|(name, value)| OperatorCounter::new(SafeDetail::truncating(&name), value))
                    .collect(),
            );
        }
        statistics
    }
}

fn visit(
    node: &ProfileNode,
    merged: &mut BTreeMap<OperatorKey, MergedOperator>,
    unattributed_operators: &mut usize,
) {
    // The memory hierarchy is a different tier of the same fragment, and it
    // names its accounts after the operators that charge them -- an operator's
    // tracker is literally called `operator 0: ValuesSource (id=10)`. Every
    // tracker node also carries a `CommonMetrics` child, so without this stop
    // the projection would read each of them as a second, empty copy of an
    // operator it already has. Memory facts are reported as memory, never
    // merged into operator rows.
    if node.name == MEM_TRACKER_PROFILE_NODE {
        return;
    }
    if let Some(common) = node
        .children
        .iter()
        .find(|child| child.name == COMMON_METRICS)
    {
        let (plan_node_id, label) = match &node.compiled_operator {
            Some(identity) => (identity.single_plan_node_id(), identity.label.clone()),
            None => (parse_plan_node_id(&node.name), operator_label(&node.name)),
        };
        match plan_node_id {
            Some(plan_node_id) => {
                let key = OperatorKey {
                    plan_node_id,
                    operator: label,
                };
                let entry = merged.entry(key).or_default();
                entry.absorb(common);
                // The operator node's own counters, then the private structure
                // beneath it.
                for counter in &node.counters {
                    entry.absorb_counting_counter(counter);
                }
                entry.absorb_subtree_counters(node);
            }
            // Refused rather than folded: no neighbouring plan node owns this
            // operator's rows, and reporting it under node zero would invent a
            // plan node the renderer would then key real facts by.
            None => *unattributed_operators += 1,
        }
    }

    for child in &node.children {
        visit(child, merged, unattributed_operators);
    }
}

/// The plan-node id a profile node's name encodes, when it has one.
///
/// Both spellings are live: scans and sinks name themselves
/// `NAME (plan_node_id=N)`, set operators name themselves `NAME (id=N)`. A
/// negative value is the explicit "this operator has no plan node" sentinel
/// rather than an id, so it yields `None` like an unnamed node does.
fn parse_plan_node_id(name: &str) -> Option<i32> {
    let (_, digits) = split_plan_node_id(name)?;
    let node_id: i32 = digits.parse().ok()?;
    (node_id >= 0).then_some(node_id)
}

/// The operator's kind, with the id suffix removed.
///
/// The id travels in its own typed field, so repeating it inside the label
/// would state the same fact twice with no way to tell which copy a consumer
/// should trust. A name that is nothing but its suffix keeps the whole name,
/// because an empty label identifies nothing.
fn operator_label(name: &str) -> String {
    let Some((prefix, _)) = split_plan_node_id(name) else {
        return name.to_owned();
    };
    let trimmed = prefix.trim_end();
    if trimmed.is_empty() {
        name.to_owned()
    } else {
        trimmed.to_owned()
    }
}

/// Splits a profile node name around its id suffix, returning the text before
/// the suffix and the suffix's digits.
fn split_plan_node_id(name: &str) -> Option<(&str, &str)> {
    let key = if name.contains("plan_node_id=") {
        "plan_node_id="
    } else {
        "(id="
    };
    let key_start = name.find(key)?;
    let digits_start = key_start + key.len();
    let rest = &name[digits_start..];
    let end = rest
        .find(|c: char| !c.is_ascii_digit() && c != '-')
        .unwrap_or(rest.len());
    // The suffix always opens with `(`. `(id=` matches it directly; the
    // `plan_node_id=` spelling matches one byte after it. Only that one byte
    // is reclaimed, so an earlier parenthesis in the name is left alone.
    let prefix_end = if name[..key_start].ends_with('(') {
        key_start - 1
    } else {
        key_start
    };
    Some((&name[..prefix_end], &rest[..end]))
}

/// The total of one counter across its occurrences on a node.
///
/// `None` means the counter is not there. An operator that reported no rows
/// and an operator that processed zero rows are different statements, and a
/// negative count is neither: it contributes nothing rather than being clamped
/// to a zero the profile never observed.
fn counter_sum(node: &ProfileNode, name: &str) -> Option<u64> {
    let mut total: Option<u64> = None;
    for counter in node.counters.iter().filter(|counter| counter.name == name) {
        if let Ok(value) = u64::try_from(counter.value) {
            total = Some(total.unwrap_or(0).saturating_add(value));
        }
    }
    total
}

fn counter_max(node: &ProfileNode, name: &str) -> Option<u64> {
    let mut largest: Option<u64> = None;
    for counter in node.counters.iter().filter(|counter| counter.name == name) {
        if let Ok(value) = u64::try_from(counter.value) {
            largest = Some(largest.map_or(value, |current: u64| current.max(value)));
        }
    }
    largest
}

fn merge_sum(into: &mut Option<u64>, value: Option<u64>) {
    if let Some(value) = value {
        *into = Some(into.unwrap_or(0).saturating_add(value));
    }
}

fn merge_max(into: &mut Option<u64>, value: Option<u64>) {
    if let Some(value) = value {
        *into = Some(into.map_or(value, |current| current.max(value)));
    }
}

#[cfg(test)]
mod tests {
    use super::{
        INPUT_ROWS_COUNTER, OUTPUT_ROWS_COUNTER, WALL_TIME_COUNTER, project_operator_statistics,
    };
    use crate::runtime::profile::{ProfileUnit, RuntimeProfile};
    use std::time::Duration;

    /// Builds the operator profile shape the pipeline driver produces.
    fn add_operator(parent: &RuntimeProfile, name: &str, pushed: i64, pulled: i64, active_ns: i64) {
        let common = parent.child(name.to_string()).child("CommonMetrics");
        common.counter_set(INPUT_ROWS_COUNTER, ProfileUnit::Unit, pushed);
        common.counter_set(OUTPUT_ROWS_COUNTER, ProfileUnit::Unit, pulled);
        common.counter_set(WALL_TIME_COUNTER, ProfileUnit::TimeNs, active_ns);
    }

    /// Catches a producer that reads the wrong counter names, reports the id
    /// suffix as part of the operator label, or loses the plan-node id.
    #[test]
    fn projects_driver_counters_onto_the_plan_node_they_name() {
        let fragment = RuntimeProfile::new("execute_fragment (plan_node_id=3)");
        let driver = fragment
            .child("Pipeline (id=0)")
            .child("PipelineDriver (id=0)");
        add_operator(&driver, "SCAN (plan_node_id=2)", 0, 500, 7_000);

        let projection = project_operator_statistics(&fragment.to_tree());

        assert_eq!(projection.unattributed_operators(), 0);
        let entries = projection.statistics();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].plan_node_id(), 2);
        assert_eq!(entries[0].operator().as_str(), "SCAN");
        assert_eq!(entries[0].input_rows(), Some(0));
        assert_eq!(entries[0].output_rows(), Some(500));
        assert_eq!(entries[0].wall_time(), Some(Duration::from_nanos(7_000)));
    }

    #[test]
    fn compiled_identity_survives_merge_without_reading_display_names() {
        use crate::runtime::profile::CompiledOperatorProfile;
        use novarocks_local_program::DiagnosticSourceNodeId;
        use std::sync::Arc;
        let profile = RuntimeProfile::new("fragment");
        add_operator(&profile, "misleading (plan_node_id=999)", 3, 5, 7);
        let operator = profile.get_child("misleading (plan_node_id=999)").unwrap();
        operator.set_compiled_operator(Arc::new(CompiledOperatorProfile {
            sources: Box::from([DiagnosticSourceNodeId::new(42)]),
            label: "ValuesSource".into(),
        }));
        let merged = RuntimeProfile::merge_isomorphic_profiles(&[profile.clone(), profile]);
        let result = project_operator_statistics(&merged.to_tree());
        assert_eq!(result.statistics().len(), 1);
        assert_eq!(result.statistics()[0].plan_node_id(), 42);
        assert_eq!(result.statistics()[0].operator().as_str(), "ValuesSource");
        assert_eq!(result.statistics()[0].output_rows(), Some(10));
        let mut fused = (*operator.compiled_operator().unwrap()).clone();
        fused.sources = Box::from([
            DiagnosticSourceNodeId::new(42),
            DiagnosticSourceNodeId::new(43),
        ]);
        operator.set_compiled_operator(Arc::new(fused));
        let result = project_operator_statistics(&operator.to_tree());
        assert!(result.is_empty());
        assert_eq!(result.unattributed_operators(), 1);
    }

    /// The memory hierarchy is not read as a second set of operators.
    ///
    /// An operator's memory tracker is named after the operator it belongs to,
    /// and every tracker node carries a `CommonMetrics` child of its own. Both
    /// facts are deliberate on the memory side, and together they make the
    /// tracker subtree indistinguishable from operator profiles to anything
    /// that only pattern-matches on shape. Without an explicit stop, attaching
    /// the memory tree to a fragment profile silently doubles every operator
    /// row and fills the copies with nothing.
    #[test]
    fn the_memory_hierarchy_is_never_read_as_operator_statistics() {
        let fragment = RuntimeProfile::new("execute_fragment (plan_node_id=3)");
        let driver = fragment
            .child("Pipeline (id=0)")
            .child("PipelineDriver (id=0)");
        add_operator(&driver, "SCAN (plan_node_id=2)", 0, 500, 7_000);

        let process = crate::runtime::mem_tracker::process_mem_tracker();
        let fragment_tracker =
            crate::runtime::mem_tracker::MemTracker::new_child("fragment_1_2", &process);
        // Exactly how execution names an operator's account today.
        let operator_tracker = crate::runtime::mem_tracker::MemTracker::new_child(
            "operator 0: SCAN (plan_node_id=2)",
            &fragment_tracker,
        );
        operator_tracker.consume(4096);
        crate::runtime::profile::attach_mem_tracker_tree(&fragment, &fragment_tracker);

        let projection = project_operator_statistics(&fragment.to_tree());

        assert_eq!(
            projection.unattributed_operators(),
            0,
            "tracker nodes are not operators, attributed or otherwise"
        );
        let entries = projection.statistics();
        assert_eq!(
            entries.len(),
            1,
            "the memory tree must add no operator rows, got {entries:?}"
        );
        assert_eq!(entries[0].output_rows(), Some(500));

        operator_tracker.release(4096);
    }

    /// An operator's own counters reach the projection, from both halves of
    /// the shape `OperatorProfiles` builds.
    ///
    /// The defect this catches: a projection that keeps only the three row and
    /// time counters. Every producer of a diagnostic counter stays correct and
    /// its own tests keep passing; the counter simply stops existing after the
    /// projection, and every coordinator reader of its name then reports zero --
    /// which reads as "it did not happen" rather than "it was not carried".
    /// `TypedConnectorPageSourcesOpened` lives under `UniqueMetrics` and the
    /// scan's conjunct rows live in `CommonMetrics` beside the projected
    /// three, so both halves are asserted here.
    #[test]
    fn an_operators_own_counters_survive_the_projection() {
        let fragment = RuntimeProfile::new("execute_fragment (plan_node_id=3)");
        let driver = fragment
            .child("Pipeline (id=0)")
            .child("PipelineDriver (id=0)");
        let operator = driver.child("TypedConnectorScan (plan_node_id=2)");
        let common = operator.child(super::COMMON_METRICS);
        common.counter_set(OUTPUT_ROWS_COUNTER, ProfileUnit::Unit, 500);
        common.counter_set("ScanConjunctInputRows", ProfileUnit::Unit, 6_000);
        common.counter_set("ScanConjunctOutputRows", ProfileUnit::Unit, 500);
        let unique = operator.child("UniqueMetrics");
        unique.counter_set("TypedConnectorPageSourcesOpened", ProfileUnit::Unit, 2);

        let projection = project_operator_statistics(&fragment.to_tree());
        let entries = projection.statistics();
        assert_eq!(entries.len(), 1);
        let carried = entries[0]
            .counters()
            .iter()
            .map(|counter| (counter.name().as_str().to_owned(), counter.value()))
            .collect::<std::collections::BTreeMap<_, _>>();
        assert_eq!(
            carried.get("TypedConnectorPageSourcesOpened").copied(),
            Some(2)
        );
        assert_eq!(carried.get("ScanConjunctInputRows").copied(), Some(6_000));
        assert_eq!(carried.get("ScanConjunctOutputRows").copied(), Some(500));
        // The three projected counters have their own fields and must not be
        // reported a second time under a different merge rule.
        assert!(
            !carried.contains_key(OUTPUT_ROWS_COUNTER),
            "a projected counter must not also appear in the open set: {carried:?}"
        );
        assert!(!entries[0].counters_truncated());
    }

    /// A time or size counter has no cross-driver sum, so it is not carried by
    /// the open counter set.
    ///
    /// Parallel drivers run concurrently; adding their elapsed times or peak
    /// reservations would report a number no driver observed. Each such
    /// counter needs its own projected field with its own stated merge, the way
    /// `OperatorTotalTime` has.
    #[test]
    fn time_and_size_counters_are_not_folded_into_the_open_counter_set() {
        let fragment = RuntimeProfile::new("execute_fragment (plan_node_id=3)");
        let driver = fragment
            .child("Pipeline (id=0)")
            .child("PipelineDriver (id=0)");
        let operator = driver.child("HASH_JOIN (id=2)");
        let common = operator.child(super::COMMON_METRICS);
        common.counter_set(OUTPUT_ROWS_COUNTER, ProfileUnit::Unit, 1);
        common.counter_set("BuildHashTableTime", ProfileUnit::TimeNs, 4_000);
        common.counter_set("OperatorPeakMemoryUsage", ProfileUnit::Bytes, 8_192);
        fragment
            .child("Pipeline (id=0)")
            .child("PipelineDriver (id=1)")
            .child("HASH_JOIN (id=2)")
            .child(super::COMMON_METRICS)
            .counter_set("OperatorPeakMemoryUsage", ProfileUnit::Bytes, 4_096);

        let projection = project_operator_statistics(&fragment.to_tree());
        let entries = projection.statistics();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].peak_memory_bytes(), Some(8_192));
        assert!(
            entries[0].counters().is_empty(),
            "only counts are carried: {:?}",
            entries[0].counters()
        );
    }

    /// Catches a producer that treats a missing counter as zero. An operator
    /// that reported no rows and one that processed zero rows are different
    /// statements, and only the second may be rendered as a count.
    #[test]
    fn absent_counters_stay_absent_and_zero_counters_stay_zero() {
        let fragment = RuntimeProfile::new("execute_fragment (plan_node_id=3)");
        let driver = fragment
            .child("Pipeline (id=0)")
            .child("PipelineDriver (id=0)");
        let silent = driver.child("SCAN (plan_node_id=2)").child("CommonMetrics");
        silent.counter_set(OUTPUT_ROWS_COUNTER, ProfileUnit::Unit, 0);

        let projection = project_operator_statistics(&fragment.to_tree());

        let entries = projection.statistics();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].input_rows(), None);
        assert_eq!(entries[0].output_rows(), Some(0));
        assert_eq!(entries[0].wall_time(), None);
    }

    /// Catches a producer that sums parallel drivers' elapsed time, or that
    /// keeps one driver's rows and drops the rest. Drivers run concurrently
    /// over disjoint input: rows add, elapsed time does not.
    #[test]
    fn parallel_driver_copies_merge_rows_by_sum_and_time_by_max() {
        let fragment = RuntimeProfile::new("execute_fragment (plan_node_id=3)");
        let pipeline = fragment.child("Pipeline (id=0)");
        add_operator(
            &pipeline.child("PipelineDriver (id=0)"),
            "SCAN (plan_node_id=2)",
            0,
            300,
            9_000,
        );
        add_operator(
            &pipeline.child("PipelineDriver (id=1)"),
            "SCAN (plan_node_id=2)",
            0,
            200,
            4_000,
        );

        let projection = project_operator_statistics(&fragment.to_tree());

        let entries = projection.statistics();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].output_rows(), Some(500));
        assert_eq!(entries[0].wall_time(), Some(Duration::from_nanos(9_000)));
    }

    /// Catches a producer that keys only by plan-node id. One plan node owns
    /// several operators — a hash join's build and probe halves are two — and
    /// merging them reports a row count no operator ever observed.
    #[test]
    fn operators_sharing_one_plan_node_stay_separate() {
        let fragment = RuntimeProfile::new("execute_fragment (plan_node_id=3)");
        let driver = fragment
            .child("Pipeline (id=0)")
            .child("PipelineDriver (id=0)");
        add_operator(&driver, "HASH_JOIN_BUILD (plan_node_id=9)", 100, 0, 5_000);
        add_operator(&driver, "HASH_JOIN_PROBE (plan_node_id=9)", 40, 30, 2_000);

        let projection = project_operator_statistics(&fragment.to_tree());

        let entries = projection.statistics();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].plan_node_id(), 9);
        assert_eq!(entries[0].operator().as_str(), "HASH_JOIN_BUILD");
        assert_eq!(entries[0].input_rows(), Some(100));
        assert_eq!(entries[1].operator().as_str(), "HASH_JOIN_PROBE");
        assert_eq!(entries[1].input_rows(), Some(40));
    }

    /// Catches a producer that reads `Pipeline (id=N)` or
    /// `PipelineDriver (id=N)` as a plan node. Those ids are scheduling ids in
    /// the same textual shape, and attributing them would report a driver's
    /// counters under an unrelated plan node.
    #[test]
    fn pipeline_and_driver_ids_are_not_plan_node_ids() {
        let fragment = RuntimeProfile::new("execute_fragment (plan_node_id=3)");
        let pipeline = fragment.child("Pipeline (id=7)");
        let driver = pipeline.child("PipelineDriver (id=11)");
        let _ = driver.add_timer("DriverTotalTime");
        add_operator(&driver, "SCAN (plan_node_id=2)", 0, 5, 1_000);

        let projection = project_operator_statistics(&fragment.to_tree());

        let ids: Vec<i32> = projection
            .statistics()
            .iter()
            .map(|entry| entry.plan_node_id())
            .collect();
        assert_eq!(ids, vec![2]);
    }

    /// Catches a producer that folds a plan-node-less operator onto a
    /// neighbour or onto node zero. The result-buffer sink is a runtime bridge
    /// that belongs to no plan node, and inventing one for it would let a
    /// renderer key real facts by a node the plan never had.
    #[test]
    fn operators_without_a_plan_node_are_refused_and_counted() {
        let fragment = RuntimeProfile::new("execute_fragment (plan_node_id=3)");
        let driver = fragment
            .child("Pipeline (id=0)")
            .child("PipelineDriver (id=0)");
        add_operator(&driver, "SCAN (plan_node_id=2)", 0, 5, 1_000);
        add_operator(&driver, "RESULT_BUFFER_SINK (plan_node_id=-1)", 5, 0, 500);

        let projection = project_operator_statistics(&fragment.to_tree());

        assert_eq!(projection.unattributed_operators(), 1);
        let entries = projection.statistics();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].plan_node_id(), 2);
    }

    /// Catches a producer that walks only the fragment root's own counters, or
    /// that mistakes the fragment profile itself for an operator: the root
    /// names a plan node but has no `CommonMetrics` of its own.
    #[test]
    fn fragment_root_is_not_reported_as_an_operator() {
        let fragment = RuntimeProfile::new("execute_fragment (plan_node_id=3)");
        let _ = fragment.add_timer("TaskWallTime");
        add_operator(
            &fragment
                .child("Pipeline (id=0)")
                .child("PipelineDriver (id=0)"),
            "AGGREGATE (id=3)",
            10,
            1,
            2_000,
        );

        let projection = project_operator_statistics(&fragment.to_tree());

        let entries = projection.statistics();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].operator().as_str(), "AGGREGATE");
        assert_eq!(entries[0].plan_node_id(), 3);
    }

    /// Catches a producer whose entry order depends on hash iteration. The
    /// bound that truncates this list keeps a prefix, so an unstable order
    /// would silently change which operators survive.
    #[test]
    fn entries_are_ordered_by_plan_node_then_operator() {
        let fragment = RuntimeProfile::new("execute_fragment (plan_node_id=3)");
        let driver = fragment
            .child("Pipeline (id=0)")
            .child("PipelineDriver (id=0)");
        add_operator(&driver, "PROJECT (id=8)", 1, 1, 10);
        add_operator(&driver, "SCAN (plan_node_id=2)", 0, 1, 10);
        add_operator(&driver, "AGGREGATE (id=8)", 1, 1, 10);

        let projection = project_operator_statistics(&fragment.to_tree());

        let order: Vec<(i32, &str)> = projection
            .statistics()
            .iter()
            .map(|entry| (entry.plan_node_id(), entry.operator().as_str()))
            .collect();
        assert_eq!(order, vec![(2, "SCAN"), (8, "AGGREGATE"), (8, "PROJECT")]);
    }

    /// Catches a producer that clamps a negative counter to zero, which would
    /// turn a corrupt reading into a confident claim that nothing flowed.
    #[test]
    fn negative_counter_values_are_not_reported_as_zero() {
        let fragment = RuntimeProfile::new("execute_fragment (plan_node_id=3)");
        let driver = fragment
            .child("Pipeline (id=0)")
            .child("PipelineDriver (id=0)");
        add_operator(&driver, "SCAN (plan_node_id=2)", -1, 4, 1_000);

        let projection = project_operator_statistics(&fragment.to_tree());

        let entries = projection.statistics();
        assert_eq!(entries[0].input_rows(), None);
        assert_eq!(entries[0].output_rows(), Some(4));
    }
}
