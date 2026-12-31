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

//! EXPLAIN rendering over the immutable final physical-plan contract.

use std::fmt::Display as _;
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::{self, Write},
};

use novarocks_connector_api::connector::read_stack::negotiation::ReadPushdownDisposition;
use novarocks_connector_types::{Bound, ConnectorValue, ValueSet};
use novarocks_expression_types::{ExprId, RootOrdinal};
use novarocks_physical_plan::{
    AnnotationSubject, Edge, Fragment, FragmentCutDerivation, FragmentId, FragmentSink, NodeId,
    NodeKind, PhysicalNode, PhysicalPlan, PlanAnnotation, PlanVersionId, SortExpr, ValueId,
    WriteTargetOrdinal, WriterStatisticsTarget,
};
use sha2::{Digest, Sha256};

use crate::common::negation::{NegatedOperand, is_negation, write_negation};
use crate::compiler::{
    ConnectorFilterDisplays, FragmentNumbers, SqlCompileError, SqlCompletedPlan,
    SqlDisplayAnnotation, SqlDisplayIntent,
};
use crate::explain::ExplainLevel;

struct Joined<'a, T, F> {
    items: &'a [T],
    separator: &'static str,
    render: F,
}

fn joined<'a, T, F>(items: &'a [T], separator: &'static str, render: F) -> Joined<'a, T, F> {
    Joined {
        items,
        separator,
        render,
    }
}

impl<T, F> fmt::Display for Joined<'_, T, F>
where
    F: Fn(&T, &mut fmt::Formatter<'_>) -> fmt::Result,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, item) in self.items.iter().enumerate() {
            if index != 0 {
                formatter.write_str(self.separator)?;
            }
            (self.render)(item, formatter)?;
        }
        Ok(())
    }
}

struct Quoted<'a>(&'a str);

impl fmt::Display for Quoted<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_char('"')?;
        for character in self.0.chars() {
            for escaped in character.escape_default() {
                formatter.write_char(escaped)?;
            }
        }
        formatter.write_char('"')
    }
}

#[derive(Clone, Copy)]
struct Hex<'a>(&'a [u8]);

impl fmt::Display for Hex<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.0 {
            write!(formatter, "{byte:02x}")?;
        }
        Ok(())
    }
}

struct OptionalQuoted<'a>(Option<&'a str>);

pub(super) struct StagePlacementDisplay<'a>(
    pub(super) &'a novarocks_physical_plan::StagePlacementPolicy,
    pub(super) &'a FragmentNumbers,
);

impl fmt::Display for StagePlacementDisplay<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        use novarocks_physical_plan::StagePlacementPolicy;
        match self.0 {
            StagePlacementPolicy::Singleton => formatter.write_str("singleton"),
            StagePlacementPolicy::ScanWork => formatter.write_str("scan-work"),
            StagePlacementPolicy::Spread {
                max_instances: None,
            } => formatter.write_str("spread(max-instances=eligible-backends)"),
            StagePlacementPolicy::Spread {
                max_instances: Some(cap),
            } => {
                write!(formatter, "spread(max-instances={cap})")
            }
            StagePlacementPolicy::FollowSources { sources } => write!(
                formatter,
                "follow-sources([{}])",
                joined(
                    sources,
                    ",",
                    |source: &FragmentId, output: &mut fmt::Formatter<'_>| self.1[*source]
                        .fmt(output)
                )
            ),
        }
    }
}

pub(super) fn finish_count_mode_name(
    mode: novarocks_physical_plan::FinishCountMode,
) -> &'static str {
    match mode {
        novarocks_physical_plan::FinishCountMode::LogicalChanges => "logical-changes",
        novarocks_physical_plan::FinishCountMode::WriterReported => "writer-reported",
    }
}

impl fmt::Display for OptionalQuoted<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(value) => Quoted(value).fmt(formatter),
            None => formatter.write_str("none"),
        }
    }
}

struct DigestBytes([u8; 32]);

impl fmt::Display for DigestBytes {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        Hex(&self.0).fmt(formatter)
    }
}

impl SqlCompletedPlan {
    /// Render ordinary EXPLAIN only after the final physical plan is complete.
    pub fn render_explain_lines(&self) -> Result<Vec<String>, SqlCompileError> {
        self.render_explain_lines_with_budget(ExplainRenderBudget::default())
    }

    /// Render ordinary EXPLAIN within one explicit output budget.
    pub fn render_explain_lines_with_budget(
        &self,
        budget: ExplainRenderBudget,
    ) -> Result<Vec<String>, SqlCompileError> {
        explain_completed_plan(self, budget)
    }

    /// Render EXPLAIN ANALYZE with observations bound to this exact plan.
    pub fn render_explain_analyze_lines(
        &self,
        profile: &SqlCompletedExplainProfile,
    ) -> Result<Vec<String>, SqlCompileError> {
        self.render_explain_analyze_lines_with_budget(profile, ExplainRenderBudget::default())
    }

    /// Render EXPLAIN ANALYZE within one explicit output budget.
    pub fn render_explain_analyze_lines_with_budget(
        &self,
        profile: &SqlCompletedExplainProfile,
        budget: ExplainRenderBudget,
    ) -> Result<Vec<String>, SqlCompileError> {
        explain_completed_plan_analyze(self, profile, budget)
    }
}

/// Hard output bounds applied while EXPLAIN text is formatted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExplainRenderBudget {
    max_lines: usize,
    max_bytes: usize,
}

impl ExplainRenderBudget {
    pub fn try_new(max_lines: usize, max_bytes: usize) -> Result<Self, SqlCompileError> {
        if max_lines == 0 || max_bytes == 0 {
            return Err(invalid_request(
                "EXPLAIN render budget requires non-zero line and byte limits",
            ));
        }
        let frozen = Self::default();
        if max_lines > frozen.max_lines || max_bytes > frozen.max_bytes {
            return Err(invalid_request(
                "EXPLAIN render budget cannot exceed the frozen output bounds",
            ));
        }
        Ok(Self {
            max_lines,
            max_bytes,
        })
    }

    pub const fn max_lines(self) -> usize {
        self.max_lines
    }

    pub const fn max_bytes(self) -> usize {
        self.max_bytes
    }
}

impl Default for ExplainRenderBudget {
    fn default() -> Self {
        Self {
            max_lines: 65_536,
            max_bytes: 8 * 1024 * 1024,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct SqlExplainNodeKey {
    fragment: FragmentId,
    node: NodeId,
}

impl SqlExplainNodeKey {
    pub const fn new(fragment: FragmentId, node: NodeId) -> Self {
        Self { fragment, node }
    }

    pub const fn fragment(self) -> FragmentId {
        self.fragment
    }

    pub const fn node(self) -> NodeId {
        self.node
    }
}

/// One actual operator's distribution over all of the fragment's Tasks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SqlExplainLaneInput {
    NotApplicable,
    Unavailable,
    Incomplete,
    Complete {
        instances: u64,
        nonempty: u64,
        sum: u128,
        sum_squares: u128,
    },
}

impl SqlExplainLaneInput {
    pub fn mean(&self) -> Option<f64> {
        match *self {
            Self::Complete { sum, instances, .. } if instances > 0 => {
                Some(sum as f64 / instances as f64)
            }
            _ => None,
        }
    }

    pub fn relative_stddev_percent(&self) -> Option<f64> {
        let Self::Complete {
            instances,
            sum,
            sum_squares,
            ..
        } = *self
        else {
            return None;
        };
        if sum == 0 || instances == 0 {
            return None;
        }
        // CV = sqrt(N * sum(x^2) - sum(x)^2) / sum(x). Subtract
        // exactly when both products fit. The moments themselves may
        // occupy all 128 bits, so larger products use floating point.
        let numerator = match (
            sum_squares.checked_mul(u128::from(instances)),
            sum.checked_mul(sum),
        ) {
            (Some(a), Some(b)) => a.checked_sub(b)? as f64,
            _ => (sum_squares as f64 * instances as f64 - (sum as f64).powi(2)).max(0.0),
        };
        Some(100.0 * numerator.sqrt() / sum as f64)
    }
}

/// One receiver instance in an accepted Task. A clipped or absent value
/// remains distinguishable from a measured zero, including for empty input.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SqlExplainMergeTask {
    pub scope: String,
    pub received: Option<i64>,
    pub merged: Option<i64>,
    pub skipped: Option<i64>,
    pub output: Option<i64>,
    pub time_ns: Option<i64>,
    pub peak_bytes: Option<u64>,
    pub counters_truncated: bool,
    pub operators_truncated: bool,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SqlExplainOperatorMetrics {
    merge_tasks: Vec<SqlExplainMergeTask>,
    lane_inputs: BTreeMap<String, SqlExplainLaneInput>,
    bytes_read_from_cache: Option<u64>,
    bytes_read_externally: Option<u64>,
    output_rows: Option<i64>,
    total_time_ns: i64,
    cpu_time_ns: i64,
    peak_mem_bytes: Option<u64>,
    total_time_max_ns: i64,
    total_time_min_ns: i64,
    build_ht_ns: i64,
    search_ns: i64,
    out_build_ns: i64,
    out_probe_ns: i64,
    dict_input_rows: i64,
    dict_input_columns: i64,
    dict_kept_rows: i64,
    dict_kept_columns: i64,
    dict_hydrated_rows: i64,
    dict_hydrated_columns: i64,
    dict_unsupported_columns: i64,
}

impl SqlExplainOperatorMetrics {
    pub fn for_merge(tasks: Vec<SqlExplainMergeTask>) -> Self {
        Self {
            merge_tasks: tasks,
            ..Self::default()
        }
    }

    pub fn lane_inputs(&self) -> &BTreeMap<String, SqlExplainLaneInput> {
        &self.lane_inputs
    }

    pub fn with_lane_inputs(mut self, inputs: BTreeMap<String, SqlExplainLaneInput>) -> Self {
        self.lane_inputs = inputs;
        self
    }

    pub const fn with_scan_bytes(mut self, from_cache: Option<u64>, external: Option<u64>) -> Self {
        self.bytes_read_from_cache = from_cache;
        self.bytes_read_externally = external;
        self
    }

    pub const fn new(
        output_rows: Option<i64>,
        total_time_ns: i64,
        peak_mem_bytes: Option<u64>,
    ) -> Self {
        Self {
            merge_tasks: Vec::new(),
            lane_inputs: BTreeMap::new(),
            bytes_read_from_cache: None,
            bytes_read_externally: None,
            output_rows,
            total_time_ns,
            cpu_time_ns: 0,
            peak_mem_bytes,
            total_time_max_ns: 0,
            total_time_min_ns: 0,
            build_ht_ns: 0,
            search_ns: 0,
            out_build_ns: 0,
            out_probe_ns: 0,
            dict_input_rows: 0,
            dict_input_columns: 0,
            dict_kept_rows: 0,
            dict_kept_columns: 0,
            dict_hydrated_rows: 0,
            dict_hydrated_columns: 0,
            dict_unsupported_columns: 0,
        }
    }

    pub const fn with_cpu_time(mut self, value: i64) -> Self {
        self.cpu_time_ns = value;
        self
    }

    pub const fn with_time_range(mut self, min_ns: i64, max_ns: i64) -> Self {
        self.total_time_min_ns = min_ns;
        self.total_time_max_ns = max_ns;
        self
    }

    pub const fn with_hash_join_times(
        mut self,
        build_ht_ns: i64,
        search_ns: i64,
        out_build_ns: i64,
        out_probe_ns: i64,
    ) -> Self {
        self.build_ht_ns = build_ht_ns;
        self.search_ns = search_ns;
        self.out_build_ns = out_build_ns;
        self.out_probe_ns = out_probe_ns;
        self
    }

    pub const fn with_dictionary_counts(
        mut self,
        input_rows: i64,
        input_columns: i64,
        kept_rows: i64,
        kept_columns: i64,
        hydrated_rows: i64,
        hydrated_columns: i64,
        unsupported_columns: i64,
    ) -> Self {
        self.dict_input_rows = input_rows;
        self.dict_input_columns = input_columns;
        self.dict_kept_rows = kept_rows;
        self.dict_kept_columns = kept_columns;
        self.dict_hydrated_rows = hydrated_rows;
        self.dict_hydrated_columns = hydrated_columns;
        self.dict_unsupported_columns = unsupported_columns;
        self
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SqlExplainFragmentMetrics {
    operator_active_time_ns: i64,
    operator_cpu_time_ns: i64,
    operator_blocked_time_ns: i64,
    dependency_wait_time_ns: i64,
    exchange_wait_time_ns: i64,
    network_time_ns: i64,
    scan_io_time_ns: i64,
}

impl SqlExplainFragmentMetrics {
    pub const fn new(operator_active_time_ns: i64, operator_blocked_time_ns: i64) -> Self {
        Self {
            operator_active_time_ns,
            operator_cpu_time_ns: 0,
            operator_blocked_time_ns,
            dependency_wait_time_ns: 0,
            exchange_wait_time_ns: 0,
            network_time_ns: 0,
            scan_io_time_ns: 0,
        }
    }

    pub const fn with_cpu_time(mut self, value: i64) -> Self {
        self.operator_cpu_time_ns = value;
        self
    }

    pub const fn with_wait_times(
        mut self,
        dependency_wait_time_ns: i64,
        exchange_wait_time_ns: i64,
        network_time_ns: i64,
        scan_io_time_ns: i64,
    ) -> Self {
        self.dependency_wait_time_ns = dependency_wait_time_ns;
        self.exchange_wait_time_ns = exchange_wait_time_ns;
        self.network_time_ns = network_time_ns;
        self.scan_io_time_ns = scan_io_time_ns;
        self
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SqlExplainUnavailableReason {
    NotScheduled,
    Cancelled,
    Failed,
    RuntimeDidNotReport,
    /// The node bound no operator, because one lane needs no local exchange.
    PassedThrough,
}

impl SqlExplainUnavailableReason {
    const fn stable_name(self) -> &'static str {
        match self {
            Self::NotScheduled => "not-scheduled",
            Self::Cancelled => "cancelled",
            Self::Failed => "failed",
            Self::RuntimeDidNotReport => "runtime-did-not-report",
            Self::PassedThrough => "passed-through",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SqlExplainObservation<T> {
    Available(T),
    Unavailable(SqlExplainUnavailableReason),
}

impl<T> From<T> for SqlExplainObservation<T> {
    fn from(value: T) -> Self {
        Self::Available(value)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlCompletedExplainProfile {
    // UEA-5/T23 must add the authoritative query-attempt identity here once the
    // execution owner publishes it. PlanVersionId alone deliberately does not
    // claim that two executions of one immutable plan are the same attempt.
    plan_version: PlanVersionId,
    operators: BTreeMap<SqlExplainNodeKey, SqlExplainObservation<SqlExplainOperatorMetrics>>,
    fragments: BTreeMap<FragmentId, SqlExplainObservation<SqlExplainFragmentMetrics>>,
    scans: BTreeMap<SqlExplainNodeKey, SqlExplainScanSupply>,
}

/// How long the coordinator held the first splits of one scan back, whatever
/// the Workers reported.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlExplainScanSupply {
    pub build_wait: SqlExplainScanWait,
    pub filter_wait: SqlExplainScanWait,
    pub filters: Vec<SqlExplainScanFilter>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SqlExplainScanWait {
    pub state: &'static str,
    pub duration: Option<std::time::Duration>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SqlExplainScanFilter {
    pub id: u32,
    pub usage: &'static str,
    pub wait: SqlExplainScanWait,
    pub at_first_wait: &'static str,
    pub latest: &'static str,
    /// What the Tasks of the scan did with it. Missing unless every Worker
    /// that ran them reported.
    pub applied: Option<SqlExplainFilterApplication>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SqlExplainFilterApplication {
    pub tasks: u64,
    pub applied_tasks: u64,
    pub input_rows: u64,
    pub output_rows: u64,
}

impl fmt::Display for SqlExplainScanWait {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.duration {
            Some(duration) => {
                let millis = duration.as_secs_f64() * 1000.0;
                write!(output, "{millis:.3}ms ({})", self.state)
            }
            None => output.write_str(self.state),
        }
    }
}

impl SqlCompletedExplainProfile {
    /// Every scan appears once, however many Tasks read it.
    pub fn with_scan_supply(
        mut self,
        scans: impl IntoIterator<Item = (SqlExplainNodeKey, SqlExplainScanSupply)>,
    ) -> Self {
        self.scans = scans.into_iter().collect();
        self
    }

    pub fn try_new(
        plan_version: PlanVersionId,
        operator_facts: Vec<(
            SqlExplainNodeKey,
            SqlExplainObservation<SqlExplainOperatorMetrics>,
        )>,
        fragment_facts: Vec<(FragmentId, SqlExplainObservation<SqlExplainFragmentMetrics>)>,
    ) -> Result<Self, SqlCompileError> {
        let mut operators = BTreeMap::new();
        for (key, metrics) in operator_facts {
            if operators.insert(key, metrics).is_some() {
                return Err(invalid_request(
                    "EXPLAIN ANALYZE profile repeats a fragment/node key",
                ));
            }
        }
        let mut fragments = BTreeMap::new();
        for (fragment, metrics) in fragment_facts {
            if fragments.insert(fragment, metrics).is_some() {
                return Err(invalid_request(
                    "EXPLAIN ANALYZE profile repeats a fragment key",
                ));
            }
        }
        Ok(Self {
            plan_version,
            operators,
            fragments,
            scans: BTreeMap::new(),
        })
    }
}

pub(crate) fn explain_completed_plan(
    completed: &SqlCompletedPlan,
    budget: ExplainRenderBudget,
) -> Result<Vec<String>, SqlCompileError> {
    let SqlDisplayIntent::Explain { level, analyze } = completed.display_intent() else {
        return Err(invalid_request(
            "completed plan does not carry EXPLAIN display intent",
        ));
    };
    if analyze {
        return Err(invalid_request(
            "EXPLAIN ANALYZE requires a profile bound to the completed plan version",
        ));
    }
    render_plan(completed, completed.plan(), level, None, budget)
}

pub(crate) fn explain_completed_plan_analyze(
    completed: &SqlCompletedPlan,
    profile: &SqlCompletedExplainProfile,
    budget: ExplainRenderBudget,
) -> Result<Vec<String>, SqlCompileError> {
    let SqlDisplayIntent::Explain { level, analyze } = completed.display_intent() else {
        return Err(invalid_request(
            "completed plan does not carry EXPLAIN display intent",
        ));
    };
    if !analyze {
        return Err(invalid_request(
            "runtime profile supplied for a non-ANALYZE EXPLAIN plan",
        ));
    }
    if profile.plan_version != completed.plan().version() {
        return Err(invalid_request(
            "EXPLAIN ANALYZE profile plan version does not match the completed plan",
        ));
    }
    validate_profile(completed.plan(), profile).map_err(SqlCompileError::InvalidRequest)?;
    render_plan(completed, completed.plan(), level, Some(profile), budget)
}

fn invalid_request(message: &str) -> SqlCompileError {
    SqlCompileError::InvalidRequest(message.to_string())
}

fn validate_profile(
    plan: &PhysicalPlan,
    profile: &SqlCompletedExplainProfile,
) -> Result<(), String> {
    if plan.fragments().keys().ne(profile.fragments.keys()) {
        let missing = plan
            .fragments()
            .keys()
            .filter(|fragment| !profile.fragments.contains_key(*fragment))
            .count();
        let extra = profile
            .fragments
            .keys()
            .filter(|fragment| !plan.fragments().contains_key(*fragment))
            .count();
        return Err(format!(
            "EXPLAIN ANALYZE fragment coverage mismatch: missing=[count={missing}], extra=[count={extra}]"
        ));
    }
    let expected_operators = || {
        plan.fragments().iter().flat_map(|(fragment, plan)| {
            plan.nodes()
                .keys()
                .map(|node| SqlExplainNodeKey::new(*fragment, *node))
        })
    };
    if expected_operators().ne(profile.operators.keys().copied()) {
        let missing = expected_operators()
            .filter(|operator| !profile.operators.contains_key(operator))
            .count();
        let extra = profile
            .operators
            .keys()
            .filter(|operator| {
                !plan
                    .fragments()
                    .get(&operator.fragment)
                    .is_some_and(|fragment| fragment.nodes().contains_key(&operator.node))
            })
            .count();
        return Err(format!(
            "EXPLAIN ANALYZE operator coverage mismatch: missing=[count={missing}], extra=[count={extra}]"
        ));
    }
    Ok(())
}

pub(super) struct RenderDiagnostic<'a> {
    pub(super) control: &'a dyn novarocks_scalar_types::PureCompileControl,
    error: std::cell::RefCell<Option<SqlCompileError>>,
}
impl<'a> RenderDiagnostic<'a> {
    pub(super) fn new(control: &'a dyn novarocks_scalar_types::PureCompileControl) -> Self {
        Self {
            control,
            error: std::cell::RefCell::new(None),
        }
    }
    pub(super) fn take_error(&self) -> Option<SqlCompileError> {
        self.error.borrow_mut().take()
    }
    fn fail(&self, error: SqlCompileError) -> fmt::Result {
        let mut journal = self.error.borrow_mut();
        if journal.is_none() {
            *journal = Some(error);
        }
        Err(fmt::Error)
    }
    pub(super) fn constant(
        &self,
        value: &novarocks_constant_types::ConstantValue,
        output: &mut dyn fmt::Write,
    ) -> fmt::Result {
        match crate::constant::write_constant_observed(value, self.control, output) {
            Ok(result) => result,
            Err(error) => self.fail(error),
        }
    }
    pub(super) fn plan_constant(
        &self,
        plan: &PhysicalPlan,
        reference: novarocks_physical_plan::ConstantReference,
        expected: &novarocks_scalar_types::FunctionValueType,
        output: &mut dyn fmt::Write,
    ) -> fmt::Result {
        let result = (|| -> Result<_, SqlCompileError> {
            let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
                self.control,
                novarocks_scalar_types::CompilePhase::LowerProgram,
            )?;
            let value = plan
                .constants()
                .resolve_observed(reference, expected, &mut work)
                .map_err(|error| match error {
                    novarocks_constant_types::ConstantTableError::Control(error) => error.into(),
                    novarocks_constant_types::ConstantTableError::Constant(error) => error.into(),
                    other => SqlCompileError::InvalidRequest(other.to_string()),
                })?;
            work.finish()?;
            Ok(value)
        })();
        match result {
            Ok(value) => self.constant(&value, output),
            Err(error) => self.fail(error),
        }
    }
}

pub(super) struct ExplainRenderOutput<'control> {
    budget: ExplainRenderBudget,
    bytes: usize,
    lines: Vec<String>,
    work: Option<novarocks_scalar_types::CompileCheckpoints<'control>>,
}

impl<'control> ExplainRenderOutput<'control> {
    pub(super) fn new(budget: ExplainRenderBudget) -> Self {
        Self {
            budget,
            bytes: 0,
            lines: Vec::new(),
            work: None,
        }
    }

    pub(super) fn new_observed(
        budget: ExplainRenderBudget,
        control: &'control dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Self, SqlCompileError> {
        let mut output = Self::new(budget);
        output.work = Some(novarocks_scalar_types::CompileCheckpoints::try_new(
            control,
            novarocks_scalar_types::CompilePhase::LowerProgram,
        )?);
        Ok(output)
    }

    pub(super) fn observe(&mut self) -> Result<(), SqlCompileError> {
        if let Some(work) = &mut self.work {
            work.step()?;
        }
        Ok(())
    }

    pub(super) fn finish_observed(mut self) -> Result<Vec<String>, SqlCompileError> {
        if let Some(work) = self.work.take() {
            work.finish()?;
        }
        Ok(self.lines)
    }

    #[cfg(test)]
    pub(super) fn finish(self) -> Vec<String> {
        self.lines
    }

    pub(super) fn push(&mut self, arguments: fmt::Arguments<'_>) -> Result<(), SqlCompileError> {
        if self.lines.len() >= self.budget.max_lines {
            return Err(explain_budget_exceeded(self.budget));
        }
        let separator = usize::from(!self.lines.is_empty());
        let used = self
            .bytes
            .checked_add(separator)
            .ok_or_else(|| explain_budget_exceeded(self.budget))?;
        let remaining = self
            .budget
            .max_bytes
            .checked_sub(used)
            .ok_or_else(|| explain_budget_exceeded(self.budget))?;
        // Completed lines have exact capacities. One growing line stays
        // within the remaining logical bound, including during replacement:
        // all live payloads plus a copied allocation use at most 2 * 8 MiB.
        // Header growth, per-line allocation allowance and bounded auxiliary
        // indexes fit separately within the Local conversion workspace.
        let mut line = String::new();
        let mut control_error = None;
        let result = {
            let mut writer = BoundedStringWriter {
                output: &mut line,
                remaining,
                work: self.work.as_mut(),
                control_error: &mut control_error,
            };
            fmt::write(&mut writer, arguments)
        };
        if let Some(error) = control_error {
            return Err(error);
        }
        result.map_err(|_| explain_budget_exceeded(self.budget))?;
        self.observe()?;
        let line = line.into_boxed_str().into_string();
        if self.lines.len() == self.lines.capacity() {
            let capacity = self
                .lines
                .capacity()
                .saturating_mul(2)
                .max(1)
                .min(self.budget.max_lines);
            self.lines
                .try_reserve_exact(capacity - self.lines.len())
                .map_err(|_| explain_budget_exceeded(self.budget))?;
            if self.lines.capacity() != capacity {
                return Err(explain_budget_exceeded(self.budget));
            }
        }
        self.bytes = used
            .checked_add(line.len())
            .ok_or_else(|| explain_budget_exceeded(self.budget))?;
        self.lines.push(line);
        Ok(())
    }

    pub(super) fn ensure_prefix_fits(&self, bytes: usize) -> Result<(), SqlCompileError> {
        let separator = usize::from(!self.lines.is_empty());
        let used = self
            .bytes
            .checked_add(separator)
            .and_then(|used| used.checked_add(bytes))
            .ok_or_else(|| explain_budget_exceeded(self.budget))?;
        if used > self.budget.max_bytes {
            return Err(explain_budget_exceeded(self.budget));
        }
        Ok(())
    }
}

struct BoundedStringWriter<'a, 'control> {
    output: &'a mut String,
    remaining: usize,
    work: Option<&'a mut novarocks_scalar_types::CompileCheckpoints<'control>>,
    control_error: &'a mut Option<SqlCompileError>,
}

impl Write for BoundedStringWriter<'_, '_> {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        if value.len() > self.remaining {
            return Err(fmt::Error);
        }
        let needed = self
            .output
            .len()
            .checked_add(value.len())
            .ok_or(fmt::Error)?;
        if needed > self.output.capacity() {
            let maximum = self
                .output
                .len()
                .checked_add(self.remaining)
                .ok_or(fmt::Error)?;
            let capacity = needed
                .max(self.output.capacity().saturating_mul(2))
                .min(maximum);
            self.output
                .try_reserve_exact(capacity - self.output.len())
                .map_err(|_| fmt::Error)?;
            if self.output.capacity() != capacity {
                return Err(fmt::Error);
            }
        }
        let mut start = 0;
        while start < value.len() {
            let mut end = start.saturating_add(1024).min(value.len());
            while !value.is_char_boundary(end) {
                end -= 1;
            }
            self.output.push_str(&value[start..end]);
            if let Some(work) = &mut self.work
                && let Err(error) = work.step()
            {
                *self.control_error = Some(error.into());
                return Err(fmt::Error);
            }
            start = end;
        }
        self.remaining -= value.len();
        Ok(())
    }
}

fn explain_budget_exceeded(budget: ExplainRenderBudget) -> SqlCompileError {
    invalid_request(&format!(
        "EXPLAIN render exceeds budget of {} lines or {} bytes",
        budget.max_lines, budget.max_bytes
    ))
}

fn render_plan(
    completed: &SqlCompletedPlan,
    plan: &PhysicalPlan,
    level: ExplainLevel,
    profile: Option<&SqlCompletedExplainProfile>,
    budget: ExplainRenderBudget,
) -> Result<Vec<String>, SqlCompileError> {
    render_completed_plan(
        plan,
        completed.display_annotations(),
        level,
        profile,
        budget,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
}

/// Render a completed plan that is no longer held as one `SqlCompletedPlan`.
///
/// An owner that kept the plan and its display annotations separately - a
/// published candidate, say - renders through here. The plan and the
/// annotations are the whole input either way; nothing else about how they
/// were carried reaches the text.
pub fn render_completed_plan(
    plan: &PhysicalPlan,
    display_annotations: &[SqlDisplayAnnotation],
    level: ExplainLevel,
    profile: Option<&SqlCompletedExplainProfile>,
    budget: ExplainRenderBudget,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Vec<String>, SqlCompileError> {
    let mut lines = ExplainRenderOutput::new_observed(budget, control)?;
    lines.ensure_prefix_fits("PHYSICAL PLAN version=".len())?;
    let mut context = RenderContext::new(plan, level, profile, &mut lines)?;
    for annotation in display_annotations {
        lines.observe()?;
        if let Some(filters) = annotation.connector_filters() {
            context.connector_filters = Some(filters);
            break;
        }
    }
    lines.push(format_args!(
        "PHYSICAL PLAN version={}",
        format_hex(plan.version().as_bytes())
    ))?;
    render_result_schema(&context, &mut lines)?;
    render_display_annotations(display_annotations, &mut lines)?;
    if shows_annotations(level) {
        render_annotations(&context, AnnotationSubject::Plan, "", &mut lines)?;
    }
    if is_detailed(level) {
        render_edges(&context, &mut lines)?;
        render_runtime_filters(&context, &mut lines)?;
    }
    for (number, fragment_id) in context.numbers.fragments().iter().enumerate() {
        let fragment = &plan.fragments()[fragment_id];
        lines.push(format_args!("PLAN FRAGMENT {number}"))?;
        let dop = fragment.dop_domain();
        lines.push(format_args!(
            "  DOP DOMAIN min={}, max={}, power-of-two={}",
            dop.min, dop.max, dop.requires_power_of_two
        ))?;
        lines.push(format_args!(
            "  STAGE PLACEMENT {}",
            StagePlacementDisplay(fragment.stage_placement(), &context.numbers)
        ))?;
        lines.push(format_args!(
            "  RUNTIME FILTER ATTACHMENTS [{}]",
            joined(
                fragment.runtime_filters(),
                ", ",
                |filter: &novarocks_physical_plan::RuntimeFilterId,
                 output: &mut fmt::Formatter<'_>| {
                    write!(output, "rf{}", filter.get())
                }
            )
        ))?;
        render_cut_attachments(&context, *fragment_id, &mut lines)?;
        render_sink(&context, *fragment_id, fragment, &mut lines)?;
        if shows_annotations(level) {
            render_annotations(
                &context,
                AnnotationSubject::Fragment(*fragment_id),
                "  ",
                &mut lines,
            )?;
            for (value, annotations) in context.annotations.values_for_fragment(*fragment_id) {
                for annotation in annotations
                    .iter()
                    .filter(|annotation| !annotation_is_internal_display(&annotation.key))
                {
                    lines.push(format_args!(
                        "  value {}: {}={}",
                        value.get(),
                        annotation.key,
                        annotation.value
                    ))?;
                }
            }
        }
        if let Some(observation) = profile.and_then(|profile| profile.fragments.get(fragment_id)) {
            render_fragment_profile(observation, &mut lines)?;
        }
        render_value_definitions(&context, *fragment_id, fragment, &mut lines)?;
        render_nodes_iterative(&context, *fragment_id, fragment, &mut lines)?;
    }
    lines.finish_observed()
}

struct AnnotationIndex<'a> {
    plan: Vec<&'a PlanAnnotation>,
    fragments: BTreeMap<FragmentId, Vec<&'a PlanAnnotation>>,
    nodes: BTreeMap<(FragmentId, NodeId), Vec<&'a PlanAnnotation>>,
    values: BTreeMap<(FragmentId, ValueId), Vec<&'a PlanAnnotation>>,
    plan_values: BTreeMap<&'a str, &'a str>,
    fragment_values: BTreeMap<FragmentId, BTreeMap<&'a str, &'a str>>,
    node_values: BTreeMap<(FragmentId, NodeId), BTreeMap<&'a str, &'a str>>,
    value_values: BTreeMap<(FragmentId, ValueId), BTreeMap<&'a str, &'a str>>,
}

impl<'a> AnnotationIndex<'a> {
    fn new(
        plan: &'a PhysicalPlan,
        lines: &mut ExplainRenderOutput<'_>,
    ) -> Result<Self, SqlCompileError> {
        let mut index = Self {
            plan: Vec::new(),
            fragments: BTreeMap::new(),
            nodes: BTreeMap::new(),
            values: BTreeMap::new(),
            plan_values: BTreeMap::new(),
            fragment_values: BTreeMap::new(),
            node_values: BTreeMap::new(),
            value_values: BTreeMap::new(),
        };
        for annotation in plan.annotations() {
            lines.observe()?;
            match annotation.subject {
                AnnotationSubject::Plan => {
                    index.plan.push(annotation);
                    index
                        .plan_values
                        .entry(&annotation.key)
                        .or_insert(&annotation.value);
                }
                AnnotationSubject::Fragment(fragment) => {
                    index
                        .fragments
                        .entry(fragment)
                        .or_default()
                        .push(annotation);
                    index
                        .fragment_values
                        .entry(fragment)
                        .or_default()
                        .entry(&annotation.key)
                        .or_insert(&annotation.value);
                }
                AnnotationSubject::Node(fragment, node) => {
                    index
                        .nodes
                        .entry((fragment, node))
                        .or_default()
                        .push(annotation);
                    index
                        .node_values
                        .entry((fragment, node))
                        .or_default()
                        .entry(&annotation.key)
                        .or_insert(&annotation.value);
                }
                AnnotationSubject::Value(fragment, value) => {
                    index
                        .values
                        .entry((fragment, value))
                        .or_default()
                        .push(annotation);
                    index
                        .value_values
                        .entry((fragment, value))
                        .or_default()
                        .entry(&annotation.key)
                        .or_insert(&annotation.value);
                }
            }
        }
        Ok(index)
    }

    fn get(&self, subject: AnnotationSubject) -> &[&'a PlanAnnotation] {
        match subject {
            AnnotationSubject::Plan => &self.plan,
            AnnotationSubject::Fragment(fragment) => self
                .fragments
                .get(&fragment)
                .map(Vec::as_slice)
                .unwrap_or_default(),
            AnnotationSubject::Node(fragment, node) => self
                .nodes
                .get(&(fragment, node))
                .map(Vec::as_slice)
                .unwrap_or_default(),
            AnnotationSubject::Value(fragment, value) => self
                .values
                .get(&(fragment, value))
                .map(Vec::as_slice)
                .unwrap_or_default(),
        }
    }

    fn value(&self, subject: AnnotationSubject, key: &str) -> Option<&'a str> {
        match subject {
            AnnotationSubject::Plan => self.plan_values.get(key).copied(),
            AnnotationSubject::Fragment(fragment) => self
                .fragment_values
                .get(&fragment)
                .and_then(|values| values.get(key))
                .copied(),
            AnnotationSubject::Node(fragment, node) => self
                .node_values
                .get(&(fragment, node))
                .and_then(|values| values.get(key))
                .copied(),
            AnnotationSubject::Value(fragment, value) => self
                .value_values
                .get(&(fragment, value))
                .and_then(|values| values.get(key))
                .copied(),
        }
    }

    fn values_for_fragment(
        &self,
        fragment: FragmentId,
    ) -> impl Iterator<Item = (ValueId, &[&'a PlanAnnotation])> {
        self.values
            .range((fragment, ValueId::new(0))..=(fragment, ValueId::new(u32::MAX)))
            .map(|((_, value), annotations)| (*value, annotations.as_slice()))
    }
}

struct RenderContext<'a> {
    plan: &'a PhysicalPlan,
    level: ExplainLevel,
    profile: Option<&'a SqlCompletedExplainProfile>,
    annotations: AnnotationIndex<'a>,
    connector_filters: Option<&'a ConnectorFilterDisplays>,
    numbers: FragmentNumbers,
    cuts: FragmentCutDerivation<'a>,
}

impl<'a> RenderContext<'a> {
    fn new(
        plan: &'a PhysicalPlan,
        level: ExplainLevel,
        profile: Option<&'a SqlCompletedExplainProfile>,
        lines: &mut ExplainRenderOutput<'_>,
    ) -> Result<Self, SqlCompileError> {
        let work = lines
            .work
            .as_mut()
            .expect("completed plan rendering owns its control");
        work.flush()?;
        let numbers = FragmentNumbers::new(plan, work.control())?;
        let cuts =
            FragmentCutDerivation::try_new_observed(plan, work).map_err(|error| match error {
                novarocks_physical_plan::FragmentCutDerivationError::Control(cause) => {
                    SqlCompileError::from(cause)
                }
                novarocks_physical_plan::FragmentCutDerivationError::Binding(cause) => {
                    invalid_request(&cause.to_string())
                }
            })?;
        Ok(Self {
            plan,
            level,
            profile,
            annotations: AnnotationIndex::new(plan, lines)?,
            connector_filters: None,
            numbers,
            cuts,
        })
    }

    fn value_name(&self, fragment: FragmentId, value: ValueId) -> ValueNameDisplay<'_> {
        ValueNameDisplay {
            context: self,
            fragment,
            value,
        }
    }
}

struct ValueNameDisplay<'a> {
    context: &'a RenderContext<'a>,
    fragment: FragmentId,
    value: ValueId,
}

impl fmt::Display for ValueNameDisplay<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "v{}", self.value.get())?;
        if let Some(name) = self.context.annotations.value(
            AnnotationSubject::Value(self.fragment, self.value),
            "sql.display_name",
        ) {
            write!(formatter, "{{{name}}}")?;
        }
        Ok(())
    }
}

fn render_result_schema(
    context: &RenderContext<'_>,
    lines: &mut ExplainRenderOutput,
) -> Result<(), SqlCompileError> {
    let Some(result) = context.plan.result_port() else {
        lines.push(format_args!("RESULT PORT: none"))?;
        return Ok(());
    };
    lines.push(format_args!(
        "RESULT PORT fragment={}, node={}",
        context.numbers[result.fragment],
        result.output.node.get()
    ))?;
    for (ordinal, field) in result.fields.iter().enumerate() {
        lines.push(format_args!(
            "  field{} name={}, alias={}, value=v{}, type={}, {}",
            ordinal,
            quote_text(&field.name),
            OptionalQuoted(field.alias.as_deref()),
            field.value.get(),
            field.ty.data_type(),
            if field.ty.nullable() {
                "NULL"
            } else {
                "NOT NULL"
            }
        ))?;
    }
    Ok(())
}

fn render_edges(
    context: &RenderContext<'_>,
    lines: &mut ExplainRenderOutput,
) -> Result<(), SqlCompileError> {
    if context.plan.edges().is_empty() {
        return Ok(());
    }
    lines.push(format_args!("EDGE GRAPH"))?;
    for edge in context.plan.edges().values() {
        render_edge(context, edge, lines)?;
    }
    Ok(())
}

fn render_cut_attachments(
    context: &RenderContext<'_>,
    fragment_id: FragmentId,
    lines: &mut ExplainRenderOutput,
) -> Result<(), SqlCompileError> {
    let inbound = context.cuts.inbound(fragment_id);
    let outbound = context.cuts.outbound(fragment_id);
    lines.push(format_args!(
        "  CUT ATTACHMENTS inbound=[{}], outbound=[{}]",
        joined(
            inbound,
            ", ",
            |edge: &&Edge, output: &mut fmt::Formatter<'_>| {
                write!(output, "edge{}:{}", edge.id.get(), edge_kind(edge.kind))
            }
        ),
        joined(
            outbound,
            ", ",
            |edge: &&Edge, output: &mut fmt::Formatter<'_>| {
                write!(output, "edge{}:{}", edge.id.get(), edge_kind(edge.kind))
            }
        )
    ))?;
    for cut in inbound {
        let source = context
            .plan
            .fragments()
            .get(&cut.source.fragment)
            .ok_or_else(|| invalid_request("missing inbound source fragment"))?;
        lines.push(format_args!(
            "    inbound edge{} kind={} source=f{} destination=n{} imports=[{}] source-distribution={} source-multiplicity={} destination-distribution={} destination-multiplicity={} change-stream-writer={} writer-result={}",
            cut.id.get(),
            edge_kind(cut.kind),
            context.numbers[cut.source.fragment],
            cut.destination.node.get(),
            render_imports(source,cut),
            format_distribution_complete(context, cut.source.fragment, &cut.partitioning.source),
            row_multiplicity(cut.partitioning.source_multiplicity),
            format_distribution_complete(context, fragment_id, &cut.partitioning.destination),
            row_multiplicity(cut.partitioning.destination_multiplicity),
            ChangeStreamWriterCutDisplay(context.cuts.change_stream_writer(cut.id)),
            WriterResultCutDisplay(context.cuts.writer_result(cut.id))
        ))?;
    }
    for cut in outbound {
        lines.push(format_args!(
            "    outbound edge{} kind={} destination=f{} projection=[{}] destination-imports=[{}] source-distribution={} source-multiplicity={} destination-distribution={} destination-multiplicity={} change-stream-writer={} writer-result={}",
            cut.id.get(),
            edge_kind(cut.kind),
            context.numbers[cut.destination.fragment],
            joined(&cut.source.projection,",", |value: &ValueId, output: &mut fmt::Formatter<'_>| write!(output,"v{}:{}",value.get(),format_value_type(&context.plan.fragments()[&fragment_id].values()[value].ty))),
            render_imports(&context.plan.fragments()[&fragment_id],cut),
            format_distribution_complete(context, fragment_id, &cut.partitioning.source),
            row_multiplicity(cut.partitioning.source_multiplicity),
            format_distribution_complete(context, cut.destination.fragment, &cut.partitioning.destination),
            row_multiplicity(cut.partitioning.destination_multiplicity),
            ChangeStreamWriterCutDisplay(context.cuts.change_stream_writer(cut.id)),
            WriterResultCutDisplay(context.cuts.writer_result(cut.id))
        ))?;
    }
    Ok(())
}

fn render_imports<'a>(source: &'a Fragment, edge: &'a Edge) -> impl fmt::Display + 'a {
    joined(
        &edge.destination.receive_mapping,
        ",",
        move |&(value, destination): &(ValueId, ValueId), output: &mut fmt::Formatter<'_>| {
            write!(
                output,
                "v{}:{}->v{}",
                value.get(),
                format_value_type(&source.values()[&value].ty),
                destination.get()
            )
        },
    )
}

struct ChangeStreamWriterCutDisplay<'a>(
    Option<novarocks_physical_plan::ChangeStreamWriterCutRef<'a>>,
);

impl fmt::Display for ChangeStreamWriterCutDisplay<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Some(proof) = self.0 else {
            return formatter.write_str("none");
        };
        write!(
            formatter,
            "{{route={}, target={}, fields=[",
            format_hex(&proof.route_id.to_bytes()),
            proof.write_target_ordinal.get()
        )?;
        for (i, field) in proof.fields().enumerate() {
            if i != 0 {
                formatter.write_str(",")?;
            }
            write!(
                formatter,
                "{}:v{}->v{}",
                format_hex(&field.token.to_bytes()),
                field.source.get(),
                field.destination.get()
            )?;
        }
        formatter.write_str("]}")
    }
}

struct WriterResultCutDisplay<'a>(Option<novarocks_physical_plan::WriterResultCutRef<'a>>);

impl fmt::Display for WriterResultCutDisplay<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Some(proof) = self.0 else {
            return formatter.write_str("none");
        };
        write!(
            formatter,
            "{{target={}, schema-revision={}, fields=[",
            proof.write_target_ordinal.get(),
            proof.schema_revision
        )?;
        for (i, field) in proof.fields().enumerate() {
            if i != 0 {
                formatter.write_str(";")?;
            }
            write!(
                formatter,
                "v{}->v{}:{}:{}:{}",
                field.source.get(),
                field.destination.get(),
                quote_text(field.name),
                format_value_type(field.ty),
                writer_relation_field_role(field.role)
            )?;
        }
        formatter.write_str("]}")
    }
}

fn render_sink(
    context: &RenderContext<'_>,
    fragment_id: FragmentId,
    fragment: &Fragment,
    lines: &mut ExplainRenderOutput,
) -> Result<(), SqlCompileError> {
    for summary in fragment.summaries() {
        lines.push(format_args!(
            "  SUMMARY {} author={:?} edge=edge{} fields=[{}]",
            summary.kind(),
            summary.author,
            summary.edge.get(),
            joined(
                summary.kind().fields(),
                ", ",
                |field: &novarocks_physical_plan::SummaryField, f: &mut fmt::Formatter<'_>| {
                    write!(
                        f,
                        "{}={}",
                        field.name(),
                        context.value_name(fragment_id, summary.columns.values()[field.ordinal()])
                    )
                }
            )
        ))?;
    }
    match fragment.sink() {
        FragmentSink::RootResult(contract) => lines.push(format_args!(
            "  SINK root-result {:?} profile={}",
            contract.kind(),
            contract.profile().get()
        ))?,
        FragmentSink::Result => lines.push(format_args!("  SINK result"))?,
        FragmentSink::Stream { edge } => {
            lines.push(format_args!("  SINK stream edge=edge{}", edge.get()))?
        }
        FragmentSink::Multicast { edges } => lines.push(format_args!(
            "  SINK multicast edges=[{}]",
            format_edge_ids(edges)
        ))?,
        FragmentSink::Router { effect, routes } => {
            lines.push(format_args!(
                "  SINK router effect={} routes={}",
                context.value_name(fragment_id, *effect),
                routes.len()
            ))?;
            for route in routes {
                lines.push(format_args!(
                    "    route id={} target={} effects=[{}] input=[{}] colocation={} keys=[{}] layout={} layout-keys=[{}] edge=edge{}",
                    format_hex(&route.route_id.to_bytes()),
                    route.write_target_ordinal.get(),
                    joined(&route.accepted_effects, ",", |effect: &novarocks_connector_types::ConnectorRowMutationEffect, output: &mut fmt::Formatter<'_>| output.write_str(connector_row_mutation_effect(*effect))),
                    joined(&route.input_mapping, ",", |(token, value): &(novarocks_connector_types::ConnectorWriteFieldToken, ValueId), output: &mut fmt::Formatter<'_>| write!(output, "{}->{}", format_hex(&token.to_bytes()), context.value_name(fragment_id, *value))),
                    match &route.requirements.colocation {
                        novarocks_physical_plan::WriteColocation::None => "none",
                        novarocks_physical_plan::WriteColocation::Singleton => "singleton",
                        novarocks_physical_plan::WriteColocation::ByKey(_) => "by-key",
                    },
                    joined(route.requirements.colocation_keys(), ",", |value: &ValueId, output: &mut fmt::Formatter<'_>| context.value_name(fragment_id, *value).fmt(output)),
                    match &route.requirements.layout {
                        novarocks_physical_plan::WriteLayoutPreference::None => "none",
                        novarocks_physical_plan::WriteLayoutPreference::ClusterBy(_) => "cluster-by",
                        novarocks_physical_plan::WriteLayoutPreference::PartitionAffinity(_) => "partition-affinity",
                    },
                    joined(route.requirements.layout_keys(), ",", |value: &ValueId, output: &mut fmt::Formatter<'_>| context.value_name(fragment_id, *value).fmt(output)),
                    route.edge.get()
                ))?;
            }
        }
        FragmentSink::Noop => lines.push(format_args!("  SINK noop"))?,
    }
    Ok(())
}

fn render_expression_unit(
    context: &RenderContext<'_>,
    fragment_id: FragmentId,
    node: &PhysicalNode,
    pad: &str,
    lines: &mut ExplainRenderOutput,
) -> Result<(), SqlCompileError> {
    let Some(unit) = &node.expressions else {
        return Ok(());
    };
    lines.push(format_args!(
        "{pad}  EXPRESSION UNIT node=n{}",
        node.id.get()
    ))?;
    for (ordinal, port) in unit.ports().iter().enumerate() {
        lines.push(format_args!(
            "{pad}    PORT {ordinal} [{}]",
            joined(
                &port.values,
                ", ",
                |(value, ty): &(ValueId, novarocks_physical_plan::ValueType),
                 out: &mut fmt::Formatter<'_>| write!(
                    out,
                    "{}: {}",
                    context.value_name(fragment_id, *value),
                    format_value_type(ty)
                )
            )
        ))?;
    }
    lines.push(format_args!("{pad}    EXPRESSION DEFINITIONS"))?;
    for expression in unit.definitions() {
        lines.push(format_args!(
            "{pad}      {} = {} : {}",
            DefinitionRef(node.id, expression.id),
            format_expr_definition(context, fragment_id, node.id, expression),
            format_value_type(&expression.ty)
        ))?;
    }
    lines.push(format_args!("{pad}    ROOTS"))?;
    for (ordinal, root) in unit.roots().iter().enumerate() {
        lines.push(format_args!(
            "{pad}      {} = {} demand={:?} scope={:?}",
            RootRef(node.id, RootOrdinal::new(ordinal as u32)),
            DefinitionRef(node.id, root.definition),
            root.demand,
            root.scope
        ))?;
    }
    Ok(())
}

fn render_value_definitions(
    context: &RenderContext<'_>,
    fragment_id: FragmentId,
    fragment: &Fragment,
    lines: &mut ExplainRenderOutput,
) -> Result<(), SqlCompileError> {
    if fragment.values().is_empty() {
        return Ok(());
    }
    lines.push(format_args!("  VALUE DEFINITIONS"))?;
    for (id, value) in fragment.values() {
        lines.push(format_args!(
            "    {} : {} origin={}",
            context.value_name(fragment_id, *id),
            format_value_type(&value.ty),
            ValueOriginDisplay(&value.origin, &context.numbers)
        ))?;
    }
    Ok(())
}

struct ValueOriginDisplay<'a>(
    &'a novarocks_physical_plan::ValueOrigin,
    &'a FragmentNumbers,
);

impl fmt::Display for ValueOriginDisplay<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        use novarocks_physical_plan::ValueOrigin;
        match self.0 {
            ValueOrigin::JoinMark { node } => write!(formatter, "join-mark(n{})", node.get()),
            ValueOrigin::RowPatternRead { node, ordinal } => {
                write!(
                    formatter,
                    "pattern-read(node=n{}, ordinal={ordinal})",
                    node.get()
                )
            }
            ValueOrigin::Summary { field } => {
                write!(formatter, "summary({}: {})", field.kind(), field.name())
            }
            ValueOrigin::ConnectorField { scan_node, field } => {
                write!(
                    formatter,
                    "connector-field(scan=n{}, column={})",
                    scan_node.get(),
                    ConnectorPayloadDisplay(&field.column_payload)
                )
            }
            ValueOrigin::Expr { node, root } => {
                write!(
                    formatter,
                    "expr(node=n{}, root=r{})",
                    node.get(),
                    root.get()
                )
            }
            ValueOrigin::NullExtended { node, of } => write!(
                formatter,
                "null-extended(node=n{}, of=v{})",
                node.get(),
                of.get()
            ),
            ValueOrigin::AggregateState { call, phase } => write!(
                formatter,
                "aggregate-state(call=a{}, phase={})",
                call.get(),
                aggregate_phase(*phase)
            ),
            ValueOrigin::AggregateResult { call } => {
                write!(formatter, "aggregate-result(call=a{})", call.get())
            }
            ValueOrigin::NodeOutput {
                node,
                output_ordinal,
            } => write!(
                formatter,
                "node-output(node=n{}, ordinal={output_ordinal})",
                node.get()
            ),
            ValueOrigin::ExchangeImport { edge, source_value } => write!(
                formatter,
                "exchange-import(edge=edge{}, source=v{})",
                edge.get(),
                source_value.get()
            ),
            ValueOrigin::CteImport {
                edge,
                producer_fragment,
                producer_value,
            } => write!(
                formatter,
                "cte-import(edge=edge{}, producer=f{}:v{})",
                edge.get(),
                self.1[*producer_fragment],
                producer_value.get()
            ),
            ValueOrigin::WriterDerived { writer_node, kind } => write!(
                formatter,
                "writer-derived(node=n{}, kind={})",
                writer_node.get(),
                writer_derived_kind(*kind)
            ),
        }
    }
}

fn writer_derived_kind(kind: novarocks_physical_plan::WriterDerivedKind) -> &'static str {
    use novarocks_physical_plan::WriterDerivedKind;
    match kind {
        WriterDerivedKind::RelationKind => "relation-kind",
        WriterDerivedKind::AffectedRows => "affected-rows",
        WriterDerivedKind::CommitFragment => "commit-fragment",
        WriterDerivedKind::ChangeEvent => "change-event",
        WriterDerivedKind::RelationAuxiliary => "relation-auxiliary",
        WriterDerivedKind::WriteTargetOrdinal => "write-target-ordinal",
        WriterDerivedKind::ProjectedInput => "projected-input",
    }
}

fn render_edge(
    context: &RenderContext<'_>,
    edge: &Edge,
    lines: &mut ExplainRenderOutput,
) -> Result<(), SqlCompileError> {
    use novarocks_physical_plan::CteDeliveryMode;
    let mode = match (context.level, edge.kind.cte_delivery_mode()) {
        (ExplainLevel::Contract, Some(CteDeliveryMode::Coupled)) => " delivery=coupled",
        (ExplainLevel::Contract, Some(CteDeliveryMode::Retained)) => " delivery=retained",
        _ => "",
    };
    lines.push(format_args!(
        "  edge{} kind={}{mode} source={{fragment=f{}, projection=[{}], distribution={}, multiplicity={}}} destination={{fragment=f{}, node=n{}, mapping=[{}], distribution={}, multiplicity={}}}",
        edge.id.get(),
        edge_kind(edge.kind),
        context.numbers[edge.source.fragment],
        joined(&edge.source.projection, ",", |value: &ValueId, output: &mut fmt::Formatter<'_>| context.value_name(edge.source.fragment, *value).fmt(output)),
        format_distribution_complete(
            context,
            edge.source.fragment,
            &edge.partitioning.source
        ),
        row_multiplicity(edge.partitioning.source_multiplicity),
        context.numbers[edge.destination.fragment],
        edge.destination.node.get(),
        joined(&edge.destination.receive_mapping, ",", |(source, destination): &(ValueId, ValueId), output: &mut fmt::Formatter<'_>| write!(
            output,
            "f{}.{}->f{}.{}",
            context.numbers[edge.source.fragment],
            context.value_name(edge.source.fragment, *source),
            context.numbers[edge.destination.fragment],
            context.value_name(edge.destination.fragment, *destination)
        )),
        format_distribution_complete(
            context,
            edge.destination.fragment,
            &edge.partitioning.destination
        ),
        row_multiplicity(edge.partitioning.destination_multiplicity)
    ))
}

fn edge_kind(kind: novarocks_physical_plan::EdgeKind) -> &'static str {
    match kind {
        novarocks_physical_plan::EdgeKind::Stream => "stream",
        novarocks_physical_plan::EdgeKind::CteMulticast(_) => "cte-multicast",
        novarocks_physical_plan::EdgeKind::ChangeStreamRouter => "change-stream-router",
    }
}

fn row_multiplicity(multiplicity: novarocks_physical_plan::RowMultiplicity) -> &'static str {
    match multiplicity {
        novarocks_physical_plan::RowMultiplicity::SingleCopy => "single-copy",
        novarocks_physical_plan::RowMultiplicity::Replicated => "replicated",
    }
}

struct DistributionDisplay<'a> {
    context: &'a RenderContext<'a>,
    fragment: FragmentId,
    distribution: &'a novarocks_physical_plan::Distribution,
}

impl fmt::Display for DistributionDisplay<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        use novarocks_physical_plan::Distribution;
        match self.distribution {
            Distribution::Unconstrained => formatter.write_str("unconstrained"),
            Distribution::Singleton => formatter.write_str("singleton"),
            Distribution::RoundRobin => formatter.write_str("round-robin"),
            Distribution::Broadcast => formatter.write_str("broadcast"),
            Distribution::ConditionalKey {
                applies,
                keys,
                scheme,
            } => write!(
                formatter,
                "conditional-key(applies={}, keys=[{}], bypass=round-robin, space={}, algorithm={})",
                self.context.value_name(self.fragment, *applies),
                joined(
                    keys,
                    ",",
                    |value: &ValueId, output: &mut fmt::Formatter<'_>| self
                        .context
                        .value_name(self.fragment, *value)
                        .fmt(output)
                ),
                format_hex(&scheme.space.as_bytes()),
                scheme.definition.algorithm.stable_name(),
            ),
            Distribution::Hash { keys, scheme } => write!(
                formatter,
                "hash(keys=[{}], space={}, count={{id={}, min={}, max={}, power-of-two={}}}, algorithm={})",
                joined(
                    keys,
                    ",",
                    |value: &ValueId, output: &mut fmt::Formatter<'_>| self
                        .context
                        .value_name(self.fragment, *value)
                        .fmt(output)
                ),
                format_hex(&scheme.space.as_bytes()),
                format_hex(&scheme.count.id.as_bytes()),
                scheme.count.admissible.min,
                scheme.count.admissible.max,
                scheme.count.admissible.requires_power_of_two,
                scheme.definition.algorithm.stable_name()
            ),
            Distribution::BucketShuffle { keys, scheme } => write!(
                formatter,
                "bucket-shuffle(keys=[{}], space={}, buckets={}, hash={}, layout={}, ordinal-domain={{first={}, count={}, digest={}}})",
                joined(
                    keys,
                    ",",
                    |value: &ValueId, output: &mut fmt::Formatter<'_>| self
                        .context
                        .value_name(self.fragment, *value)
                        .fmt(output)
                ),
                format_hex(&scheme.space.as_bytes()),
                scheme.bucket_count,
                scheme.hash.stable_name(),
                scheme.layout.stable_name(),
                scheme.ordinal_domain.first_ordinal,
                scheme.ordinal_domain.ordinal_count,
                format_hex(&scheme.ordinal_domain.evidence_digest)
            ),
        }
    }
}

fn format_distribution_complete<'a>(
    context: &'a RenderContext<'a>,
    fragment: FragmentId,
    distribution: &'a novarocks_physical_plan::Distribution,
) -> DistributionDisplay<'a> {
    DistributionDisplay {
        context,
        fragment,
        distribution,
    }
}

macro_rules! format_connector_payload {
    ($payload:expr) => {{ ConnectorPayloadDisplay($payload) }};
}

struct ConnectorPayloadDisplay<'a>(&'a novarocks_connector_types::ConnectorEncodedPayload);

impl fmt::Display for ConnectorPayloadDisplay<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let header = self.0.header();
        write!(
            formatter,
            "{{connector={}, catalog={}, catalog-version={}, category={}, bytes={}, digest={}}}",
            header.connector_name().as_str(),
            header.catalog().catalog_name().as_str(),
            header.catalog().version().short_hex(),
            connector_codec_category(header.category()),
            self.0.payload().len(),
            digest_bytes(self.0.payload())
        )
    }
}

struct ConnectorReadDisplay<'a>(&'a novarocks_physical_plan::ConnectorReadReference);

impl fmt::Display for ConnectorReadDisplay<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let read = self.0;
        let catalog = read.binding.catalog_handle();
        write!(
            formatter,
            "{{connector={}, catalog={}, catalog-version={}, input-version={{bytes={}, digest={}}}, relation-kind={}, table={}, view={}}}",
            read.binding.connector_name().as_str(),
            catalog.catalog_name().as_str(),
            catalog.version().short_hex(),
            read.input_version.as_bytes().len(),
            digest_bytes(read.input_version.as_bytes()),
            connector_relation_kind(read.relation.kind()),
            format_connector_payload!(read.relation.table()),
            format_connector_payload!(read.relation.view())
        )
    }
}

fn format_connector_read(
    read: &novarocks_physical_plan::ConnectorReadReference,
) -> ConnectorReadDisplay<'_> {
    ConnectorReadDisplay(read)
}

fn connector_codec_category(
    category: novarocks_connector_types::ConnectorCodecCategory,
) -> &'static str {
    match category {
        novarocks_connector_types::ConnectorCodecCategory::ReadTable => "read-table",
        novarocks_connector_types::ConnectorCodecCategory::ReadView => "read-view",
        novarocks_connector_types::ConnectorCodecCategory::ReadColumn => "read-column",
        novarocks_connector_types::ConnectorCodecCategory::ReadSplit => "read-split",
        novarocks_connector_types::ConnectorCodecCategory::WriteHandle => "write-handle",
        novarocks_connector_types::ConnectorCodecCategory::CommitFragment => "commit-fragment",
        novarocks_connector_types::ConnectorCodecCategory::WriteLayout => "write-layout",
    }
}

fn connector_relation_kind(
    kind: novarocks_connector_types::ConnectorReadRelationKind,
) -> &'static str {
    match kind {
        novarocks_connector_types::ConnectorReadRelationKind::Table => "table",
        novarocks_connector_types::ConnectorReadRelationKind::TableFunction => "table-function",
        novarocks_connector_types::ConnectorReadRelationKind::ChangeWindow => "change-window",
        novarocks_connector_types::ConnectorReadRelationKind::SystemTable => "system-table",
        novarocks_connector_types::ConnectorReadRelationKind::MergeTable => "merge-table",
    }
}

fn connector_row_mutation_effect(
    effect: novarocks_connector_types::ConnectorRowMutationEffect,
) -> &'static str {
    match effect {
        novarocks_connector_types::ConnectorRowMutationEffect::Delete => "delete",
        novarocks_connector_types::ConnectorRowMutationEffect::Replace => "replace",
        novarocks_connector_types::ConnectorRowMutationEffect::Insert => "insert",
    }
}

fn quote_text(value: &str) -> Quoted<'_> {
    Quoted(value)
}

struct ValueTypeDisplay<'a>(&'a novarocks_physical_plan::ValueType);

impl fmt::Display for ValueTypeDisplay<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{}/{}",
            self.0.data_type(),
            if self.0.nullable() {
                "nullable"
            } else {
                "required"
            }
        )
    }
}

fn format_value_type(value: &novarocks_physical_plan::ValueType) -> ValueTypeDisplay<'_> {
    ValueTypeDisplay(value)
}

fn digest_bytes(bytes: &[u8]) -> DigestBytes {
    DigestBytes(Sha256::digest(bytes).into())
}

struct ExprDefinitionDisplay<'a> {
    context: &'a RenderContext<'a>,
    fragment: FragmentId,
    node: NodeId,
    expression: &'a novarocks_expression_types::ExprNode,
}

impl fmt::Display for ExprDefinitionDisplay<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        use novarocks_expression_types::{ExprKind, ValueAddress};
        let expr = |id: ExprId| DefinitionRef(self.node, id);
        match &self.expression.kind {
            ExprKind::Value(ValueAddress::Input(value)) => self
                .context
                .value_name(self.fragment, *value)
                .fmt(formatter),
            ExprKind::Value(ValueAddress::Local(binder)) => {
                write!(formatter, "local-value(binding={})", expr(*binder))
            }
            ExprKind::Let { value, body } => write!(
                formatter,
                "let(value={}, body={})",
                expr(*value),
                expr(*body)
            ),
            ExprKind::LambdaParameter { lambda, ordinal } => {
                write!(
                    formatter,
                    "lambda-parameter(lambda={}, ordinal={ordinal})",
                    expr(*lambda)
                )
            }
            ExprKind::Constant(reference) => write!(
                formatter,
                "constant-reference(pool={}, ordinal={})",
                reference.pool.get(),
                reference.ordinal,
            ),
            ExprKind::Conjunction { args } => write!(
                formatter,
                "({})",
                joined(
                    args,
                    " AND ",
                    |arg: &ExprId, out: &mut fmt::Formatter<'_>| expr(*arg).fmt(out)
                )
            ),
            ExprKind::Disjunction { args } => write!(
                formatter,
                "({})",
                joined(
                    args,
                    " OR ",
                    |arg: &ExprId, out: &mut fmt::Formatter<'_>| expr(*arg).fmt(out)
                )
            ),

            ExprKind::FunctionCall { function, args } if is_negation(&function.function_id) => {
                let [operand] = args.as_ref() else {
                    return Err(fmt::Error);
                };
                formatter.write_str("(")?;
                write_negation(formatter, NegatedOperand::Leaf, |out| {
                    write!(out, "{}", expr(*operand))
                })?;
                formatter.write_str(")")
            }
            ExprKind::FunctionCall { function, args }
                if novarocks_scalar_types::OperatorFunction::from_function_id(
                    &function.function_id,
                )
                .is_some_and(|operator| operator.is_infix()) =>
            {
                let [left, right] = args.as_ref() else {
                    return Err(fmt::Error);
                };
                let operator = novarocks_scalar_types::OperatorFunction::from_function_id(
                    &function.function_id,
                )
                .ok_or(fmt::Error)?;
                write!(
                    formatter,
                    "({} {} {})",
                    expr(*left),
                    operator.sql(),
                    expr(*right)
                )
            }
            ExprKind::FunctionCall { function, args } => write!(
                formatter,
                "{}@{}({})",
                function.function_id.as_str(),
                function.overload.as_str(),
                joined(
                    args,
                    ", ",
                    |argument: &ExprId, output: &mut fmt::Formatter<'_>| write!(
                        output,
                        "{}",
                        expr(*argument)
                    )
                )
            ),
            ExprKind::Lambda {
                parameter_types,
                body,
            } => write!(
                formatter,
                "lambda<{}> -> {}",
                joined(
                    parameter_types,
                    ",",
                    |ty: &novarocks_physical_plan::ValueType, output: &mut fmt::Formatter<'_>| {
                        format_value_type(ty).fmt(output)
                    }
                ),
                expr(*body)
            ),
            ExprKind::Cast {
                expr: inner,
                target,
                ..
            } => {
                write!(formatter, "CAST({} AS {target})", expr(*inner))
            }
            ExprKind::IsNull {
                expr: inner,
                negated,
            } => write!(
                formatter,
                "({} IS {}NULL)",
                expr(*inner),
                if *negated { "NOT " } else { "" }
            ),
            ExprKind::Case {
                operand,
                when_then,
                else_expr,
                ..
            } => {
                formatter.write_str("CASE")?;
                if let Some(operand) = operand {
                    write!(formatter, " {}", expr(*operand))?;
                }
                for (when, then) in when_then {
                    write!(formatter, " WHEN {} THEN {}", expr(*when), expr(*then))?;
                }
                if let Some(otherwise) = else_expr {
                    write!(formatter, " ELSE {}", expr(*otherwise))?;
                }
                formatter.write_str(" END")
            }
        }
    }
}

fn format_expr_definition<'a>(
    context: &'a RenderContext<'a>,
    fragment_id: FragmentId,
    node: NodeId,
    expression: &'a novarocks_expression_types::ExprNode,
) -> ExprDefinitionDisplay<'a> {
    ExprDefinitionDisplay {
        context,
        fragment: fragment_id,
        node,
        expression,
    }
}

struct WindowCallDisplay<'a> {
    node: NodeId,
    call: &'a novarocks_physical_plan::WindowCallSpec,
}
impl fmt::Display for WindowCallDisplay<'_> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let call = self.call;
        write!(
            out,
            "{}@{}({}{}) order-by=[{}] frame=",
            call.binding.function_id.as_str(),
            call.binding.overload.as_str(),
            if call.distinct { "DISTINCT " } else { "" },
            format_root_refs(self.node, &call.arguments),
            SortExprsDisplay(self.node, &call.order_by)
        )?;
        match &call.frame {
            Some(frame) => format_window_frame(frame).fmt(out)?,
            None => out.write_str("none")?,
        }
        write!(
            out,
            " ignore-nulls={} aggregate-binding=",
            call.ignore_nulls
        )?;
        match &call.aggregate_binding {
            Some(binding) => write!(
                out,
                "{}@{}:{}",
                binding.function.function_id.as_str(),
                binding.function.overload.as_str(),
                aggregate_phase(binding.phase)
            )?,
            None => out.write_str("none")?,
        }
        write!(out, " ->v{}", call.output.get())
    }
}

fn format_window_frame(frame: &novarocks_physical_plan::WindowFrame) -> String {
    format!(
        "{} BETWEEN {} AND {} EXCLUDE {}",
        match frame.units {
            novarocks_physical_plan::WindowFrameUnits::Rows => "ROWS",
            novarocks_physical_plan::WindowFrameUnits::Range => "RANGE",
            novarocks_physical_plan::WindowFrameUnits::Groups => "GROUPS",
        },
        format_window_bound(&frame.start),
        format_window_bound(&frame.end),
        match frame.exclusion {
            novarocks_physical_plan::WindowFrameExclusion::NoOthers => "NO OTHERS",
            novarocks_physical_plan::WindowFrameExclusion::CurrentRow => "CURRENT ROW",
            novarocks_physical_plan::WindowFrameExclusion::Group => "GROUP",
            novarocks_physical_plan::WindowFrameExclusion::Ties => "TIES",
        }
    )
}

fn format_window_bound(bound: &novarocks_physical_plan::WindowBound) -> String {
    match bound {
        novarocks_physical_plan::WindowBound::UnboundedPreceding => {
            "UNBOUNDED PRECEDING".to_string()
        }
        novarocks_physical_plan::WindowBound::Preceding(expression) => {
            format!("{expression:?} PRECEDING")
        }
        novarocks_physical_plan::WindowBound::CurrentRow => "CURRENT ROW".to_string(),
        novarocks_physical_plan::WindowBound::Following(expression) => {
            format!("{expression:?} FOLLOWING")
        }
        novarocks_physical_plan::WindowBound::UnboundedFollowing => {
            "UNBOUNDED FOLLOWING".to_string()
        }
    }
}

fn aggregate_phase(phase: novarocks_physical_plan::AggregatePhase) -> String {
    match phase {
        novarocks_physical_plan::AggregatePhase::Single => "single".to_string(),
        novarocks_physical_plan::AggregatePhase::Partial => "partial".to_string(),
        novarocks_physical_plan::AggregatePhase::Intermediate => "intermediate".to_string(),
        novarocks_physical_plan::AggregatePhase::Final => "final".to_string(),
    }
}

fn render_fragment_profile(
    observation: &SqlExplainObservation<SqlExplainFragmentMetrics>,
    lines: &mut ExplainRenderOutput,
) -> Result<(), SqlCompileError> {
    match observation {
        SqlExplainObservation::Available(metrics) => lines.push(format_args!(
            "  Profile: active={}ns, cpu={}ns, blocked={}ns, dependency-wait={}ns, exchange-wait={}ns, network={}ns, scan-io={}ns",
            metrics.operator_active_time_ns,
            metrics.operator_cpu_time_ns,
            metrics.operator_blocked_time_ns,
            metrics.dependency_wait_time_ns,
            metrics.exchange_wait_time_ns,
            metrics.network_time_ns,
            metrics.scan_io_time_ns
        )),
        SqlExplainObservation::Unavailable(reason) => lines.push(format_args!(
            "  Profile: unavailable={}",
            reason.stable_name()
        )),
    }
}

fn render_runtime_filters(
    context: &RenderContext<'_>,
    lines: &mut ExplainRenderOutput,
) -> Result<(), SqlCompileError> {
    if context.plan.runtime_filters().is_empty() {
        return Ok(());
    }
    lines.push(format_args!("RUNTIME FILTER GRAPH"))?;
    for filter in context.plan.runtime_filters().values() {
        render_runtime_filter(context, filter, lines)?;
    }
    Ok(())
}

fn render_runtime_filter(
    context: &RenderContext<'_>,
    filter: &novarocks_physical_plan::RuntimeFilter,
    lines: &mut ExplainRenderOutput,
) -> Result<(), SqlCompileError> {
    if matches!(context.level, ExplainLevel::Analyze { .. }) {
        lines.push(format_args!(
            "  {} channel {}",
            super::runtime_filter_purpose(filter),
            filter.id.get(),
        ))?;
    }
    lines.push(format_args!("  RF{}", filter.id.get()))?;
    lines.push(format_args!(
        "    domain = {}",
        runtime_filter_domain(&filter.domain)
    ))?;
    let unit = if matches!(
        filter.producer.target,
        novarocks_physical_plan::RuntimeFilterProducerTarget::JoinBuildKey { .. }
    ) {
        "task-result"
    } else {
        "contribution"
    };
    lines.push(format_args!(
        "    policy={{{unit}-bytes={}, artifact-bytes={}}}",
        filter.policy.max_contribution_bytes, filter.policy.max_artifact_bytes
    ))?;
    let producer = &filter.producer;
    lines.push(format_args!(
        "    producer binding fragment={} node={} apply={} values=[{}]",
        context.numbers[producer.endpoint.fragment],
        producer.endpoint.node.get(),
        runtime_filter_apply_point(producer.apply_point),
        joined(
            &producer.endpoint.values,
            ", ",
            |value: &ValueId, output: &mut fmt::Formatter<'_>| context
                .value_name(producer.endpoint.fragment, *value)
                .fmt(output)
        )
    ))?;
    lines.push(format_args!(
        "      target = {}",
        runtime_filter_producer_target(producer.target)
    ))?;
    for consumer in &filter.consumers {
        lines.push(format_args!(
            "    consumer binding fragment={} node={} apply={} values=[{}]",
            context.numbers[consumer.endpoint.fragment],
            consumer.endpoint.node.get(),
            runtime_filter_apply_point(consumer.apply_point),
            joined(
                &consumer.endpoint.values,
                ", ",
                |value: &ValueId, output: &mut fmt::Formatter<'_>| context
                    .value_name(consumer.endpoint.fragment, *value)
                    .fmt(output)
            )
        ))?;
        lines.push(format_args!(
            "      target = {}, capabilities=[{}]",
            runtime_filter_consumer_target(&consumer.target),
            joined(
                &consumer.capabilities,
                ",",
                |capability: &novarocks_physical_plan::RuntimeFilterArtifactCapability,
                 output: &mut fmt::Formatter<'_>| output
                    .write_str(runtime_filter_capability(*capability))
            )
        ))?;
    }
    Ok(())
}

struct RuntimeFilterDomainDisplay<'a>(&'a novarocks_physical_plan::RuntimeFilterDomain);

impl fmt::Display for RuntimeFilterDomainDisplay<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            novarocks_physical_plan::RuntimeFilterDomain::Membership { ty, null_semantics } => {
                write!(
                    formatter,
                    "Membership(key={}{}, nulls={})",
                    ty.data_type(),
                    if ty.nullable() { " NULLABLE" } else { "" },
                    runtime_filter_null_semantics(*null_semantics)
                )
            }
            novarocks_physical_plan::RuntimeFilterDomain::Ordered {
                key,
                inclusive,
                comparator,
            } => write!(
                formatter,
                "OrderedBound(key={} {} NULLS {}, inclusive={inclusive}, comparator={})",
                key.ty.data_type(),
                sort_direction(key.direction),
                null_ordering(key.null_ordering),
                comparator.stable_name()
            ),
        }
    }
}

fn runtime_filter_domain(
    domain: &novarocks_physical_plan::RuntimeFilterDomain,
) -> RuntimeFilterDomainDisplay<'_> {
    RuntimeFilterDomainDisplay(domain)
}

fn runtime_filter_null_semantics(
    semantics: novarocks_physical_plan::RuntimeFilterNullSemantics,
) -> &'static str {
    match semantics {
        novarocks_physical_plan::RuntimeFilterNullSemantics::NeverMatches => "never-matches",
        novarocks_physical_plan::RuntimeFilterNullSemantics::NullSafeEqual => "null-safe-equal",
    }
}

fn runtime_filter_producer_target(
    target: novarocks_physical_plan::RuntimeFilterProducerTarget,
) -> String {
    match target {
        novarocks_physical_plan::RuntimeFilterProducerTarget::JoinBuildKey { key_ordinal } => {
            format!("JoinBuildKey(key-ordinal={key_ordinal})")
        }
        novarocks_physical_plan::RuntimeFilterProducerTarget::JoinBuildPresence => {
            "JoinBuildPresence".to_string()
        }
        novarocks_physical_plan::RuntimeFilterProducerTarget::ContentDemand { content_ordinal } => {
            format!("ContentDemand(content_ordinal={content_ordinal})")
        }
        novarocks_physical_plan::RuntimeFilterProducerTarget::AggregateTopNKey {
            group_key_ordinal,
            topn,
            phase,
            order_key_ordinal,
            limit,
            offset,
            direction,
            null_ordering: nulls,
        } => format!(
            "AggregateTopNKey(group_key_ordinal={group_key_ordinal}, topn=n{}, phase={}, order_key_ordinal={order_key_ordinal}, limit={limit}, offset={offset}, direction={}, null_ordering={})",
            topn.get(),
            topn_phase(phase),
            sort_direction(direction),
            null_ordering(nulls)
        ),
    }
}

struct RuntimeFilterConsumerTargetDisplay<'a>(
    &'a novarocks_physical_plan::RuntimeFilterConsumerTarget,
);

impl fmt::Display for RuntimeFilterConsumerTargetDisplay<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            novarocks_physical_plan::RuntimeFilterConsumerTarget::RequiredScopeScan => {
                formatter.write_str("RequiredScopeScan")
            }
            novarocks_physical_plan::RuntimeFilterConsumerTarget::ScanField => {
                formatter.write_str("ScanField")
            }
            novarocks_physical_plan::RuntimeFilterConsumerTarget::AggregateTopNScan => {
                formatter.write_str("AggregateTopNScan")
            }
            novarocks_physical_plan::RuntimeFilterConsumerTarget::ContentDemandScan => {
                formatter.write_str("ContentDemandScan")
            }
        }
    }
}

fn runtime_filter_consumer_target(
    target: &novarocks_physical_plan::RuntimeFilterConsumerTarget,
) -> RuntimeFilterConsumerTargetDisplay<'_> {
    RuntimeFilterConsumerTargetDisplay(target)
}

fn runtime_filter_apply_point(point: novarocks_physical_plan::RuntimeFilterApplyPoint) -> String {
    match point {
        novarocks_physical_plan::RuntimeFilterApplyPoint::NodeInput { input_ordinal } => {
            format!("node-input({input_ordinal})")
        }
        novarocks_physical_plan::RuntimeFilterApplyPoint::NodeOutput => "node-output".to_string(),
        novarocks_physical_plan::RuntimeFilterApplyPoint::ScanSource => "scan-source".to_string(),
    }
}

fn runtime_filter_capability(
    capability: novarocks_physical_plan::RuntimeFilterArtifactCapability,
) -> &'static str {
    match capability {
        novarocks_physical_plan::RuntimeFilterArtifactCapability::Membership => "membership",
        novarocks_physical_plan::RuntimeFilterArtifactCapability::OrderedRange => "ordered-range",
        novarocks_physical_plan::RuntimeFilterArtifactCapability::EmptyDomain => "empty-domain",
    }
}

pub(super) fn sort_direction(direction: novarocks_physical_plan::SortDirection) -> &'static str {
    match direction {
        novarocks_physical_plan::SortDirection::Ascending => "ASC",
        novarocks_physical_plan::SortDirection::Descending => "DESC",
    }
}

pub(super) fn null_ordering(ordering: novarocks_physical_plan::NullOrdering) -> &'static str {
    match ordering {
        novarocks_physical_plan::NullOrdering::First => "FIRST",
        novarocks_physical_plan::NullOrdering::Last => "LAST",
    }
}

fn topn_phase(phase: novarocks_physical_plan::TopNPhase) -> String {
    match phase {
        novarocks_physical_plan::TopNPhase::Single => "single".to_string(),
        novarocks_physical_plan::TopNPhase::Partial => "partial".to_string(),
        novarocks_physical_plan::TopNPhase::Final => "final".to_string(),
    }
}

fn join_side(side: novarocks_physical_plan::JoinSide) -> &'static str {
    match side {
        novarocks_physical_plan::JoinSide::Left => "left",
        novarocks_physical_plan::JoinSide::Right => "right",
    }
}

fn scan_filter_decision(kind: crate::compiler::ScanFilterDecision) -> &'static str {
    match kind {
        crate::compiler::ScanFilterDecision::Exact => "exact",
        crate::compiler::ScanFilterDecision::PruningOnly => "pruning-only",
    }
}

fn nest_loop_distribution(
    distribution: novarocks_physical_plan::NestLoopJoinDistribution,
) -> &'static str {
    match distribution {
        novarocks_physical_plan::NestLoopJoinDistribution::Singleton => "singleton",
        novarocks_physical_plan::NestLoopJoinDistribution::BroadcastRight => "broadcast-right",
    }
}

fn set_operation_kind(kind: novarocks_physical_plan::SetOperationKind) -> &'static str {
    match kind {
        novarocks_physical_plan::SetOperationKind::UnionAll => "union-all",
        novarocks_physical_plan::SetOperationKind::Intersect => "intersect",
        novarocks_physical_plan::SetOperationKind::IntersectAll => "intersect-all",
        novarocks_physical_plan::SetOperationKind::Except => "except",
        novarocks_physical_plan::SetOperationKind::ExceptAll => "except-all",
    }
}

struct TableFunctionOutputsDisplay<'a>(&'a [novarocks_physical_plan::TableFunctionOutput]);

impl fmt::Display for TableFunctionOutputsDisplay<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, output) in self.0.iter().enumerate() {
            if index != 0 {
                formatter.write_str(",")?;
            }
            match output {
                novarocks_physical_plan::TableFunctionOutput::PassThrough(value) => {
                    write!(formatter, "pass-through(v{})", value.get())?
                }
                novarocks_physical_plan::TableFunctionOutput::Ordinality(value) => {
                    write!(formatter, "ordinality(v{})", value.get())?
                }
                novarocks_physical_plan::TableFunctionOutput::FunctionResult {
                    result_ordinal,
                    value,
                } => write!(
                    formatter,
                    "result(ordinal={result_ordinal}, value=v{})",
                    value.get()
                )?,
            }
        }
        Ok(())
    }
}

pub(super) fn format_table_function_outputs(
    outputs: &[novarocks_physical_plan::TableFunctionOutput],
) -> impl fmt::Display + '_ {
    TableFunctionOutputsDisplay(outputs)
}

struct RowCountAssertionDisplay<'a>(&'a novarocks_physical_plan::RowCountAssertionSpec);

impl fmt::Display for RowCountAssertionDisplay<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            novarocks_physical_plan::RowCountAssertionSpec::Global {
                subject,
                desired_rows,
                comparison,
            } => write!(
                formatter,
                "global(subject={}, comparison={}, rows={desired_rows})",
                quote_text(subject),
                row_count_comparison(*comparison)
            ),
            novarocks_physical_plan::RowCountAssertionSpec::RecursionProbe { max_depth } => {
                write!(formatter, "recursion-probe(max-depth={max_depth})")
            }
            novarocks_physical_plan::RowCountAssertionSpec::PerKeyAtMostOne {
                keys,
                labels,
                message,
                ..
            } => {
                write!(
                    formatter,
                    "per-key-at-most-one(keys=[{}], labels=[",
                    format_value_ids(keys)
                )?;
                for (index, label) in labels.iter().enumerate() {
                    if index != 0 {
                        formatter.write_str(",")?;
                    }
                    quote_text(label).fmt(formatter)?;
                }
                write!(formatter, "], message={})", quote_text(message))
            }
        }
    }
}

fn format_row_count_assertion(
    assertion: &novarocks_physical_plan::RowCountAssertionSpec,
) -> RowCountAssertionDisplay<'_> {
    RowCountAssertionDisplay(assertion)
}

fn row_count_comparison(comparison: novarocks_physical_plan::RowCountAssertion) -> &'static str {
    match comparison {
        novarocks_physical_plan::RowCountAssertion::Eq => "eq",
        novarocks_physical_plan::RowCountAssertion::Ne => "ne",
        novarocks_physical_plan::RowCountAssertion::Lt => "lt",
        novarocks_physical_plan::RowCountAssertion::Le
        | novarocks_physical_plan::RowCountAssertion::ScalarSubquery => "le",
        novarocks_physical_plan::RowCountAssertion::Gt => "gt",
        novarocks_physical_plan::RowCountAssertion::Ge => "ge",
    }
}

fn writer_relation_field_role(
    role: novarocks_physical_plan::WriterRelationFieldRole,
) -> &'static str {
    match role {
        novarocks_physical_plan::WriterRelationFieldRole::Kind => "kind",
        novarocks_physical_plan::WriterRelationFieldRole::TargetOrdinal => "target-ordinal",
        novarocks_physical_plan::WriterRelationFieldRole::RowCount => "row-count",
        novarocks_physical_plan::WriterRelationFieldRole::CommitFragment => "commit-fragment",
        novarocks_physical_plan::WriterRelationFieldRole::Auxiliary => "auxiliary",
    }
}

struct EdgeIdsDisplay<'a>(&'a [novarocks_physical_plan::EdgeId]);

impl fmt::Display for EdgeIdsDisplay<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        joined(
            self.0,
            ",",
            |edge: &novarocks_physical_plan::EdgeId, output: &mut fmt::Formatter<'_>| {
                write!(output, "edge{}", edge.get())
            },
        )
        .fmt(formatter)
    }
}

fn format_edge_ids(edges: &[novarocks_physical_plan::EdgeId]) -> EdgeIdsDisplay<'_> {
    EdgeIdsDisplay(edges)
}

fn render_nodes_iterative(
    context: &RenderContext<'_>,
    fragment_id: FragmentId,
    fragment: &Fragment,
    lines: &mut ExplainRenderOutput,
) -> Result<(), SqlCompileError> {
    const MAX_INDENT_BYTES: usize = 64;
    let mut rendered = BTreeSet::new();
    let mut pending = vec![(fragment.root(), 1_usize)];
    while let Some((node_id, depth)) = pending.pop() {
        let pad_width = depth.saturating_mul(2).min(MAX_INDENT_BYTES);
        lines.ensure_prefix_fits(pad_width)?;
        let pad = " ".repeat(pad_width);
        if !rendered.insert(node_id) {
            lines.push(format_args!("{pad}NODE {} (shared)", node_id.get()))?;
            continue;
        }
        let Some(node) = fragment.nodes().get(&node_id) else {
            lines.push(format_args!("{pad}UNKNOWN NODE {}", node_id.get()))?;
            continue;
        };
        lines.push(format_args!(
            "{pad}{} [fragment={}, node={}, depth={depth}]",
            node_header(context, fragment_id, node),
            context.numbers[fragment_id],
            node.id.get()
        ))?;
        let subject = AnnotationSubject::Node(fragment_id, node.id);
        super::estimates::render_estimates(
            context.level,
            |key| context.annotations.value(subject, key),
            &pad,
            lines,
        )?;
        let mut contract = NodeContractLines::new(lines);
        render_node_contract(context, fragment_id, fragment, node, &pad, &mut contract);
        contract.finish()?;
        render_expression_unit(context, fragment_id, node, &pad, lines)?;
        if shows_annotations(context.level) {
            render_annotations(context, subject, &format!("{pad}  "), lines)?;
        }
        if let Some(observation) = context.profile.and_then(|profile| {
            profile
                .operators
                .get(&SqlExplainNodeKey::new(fragment_id, node.id))
        }) {
            // OrderedFinal is validated against one private exchange source
            // in this fragment. Keep both entries in coverage, but show the
            // driver's actuals only at their original receiver.
            if let NodeKind::Limit {
                phase: novarocks_physical_plan::LimitPhase::OrderedFinal,
                ..
            } = &node.kind
                && let [input] = node.inputs.as_ref()
                && let Some(PhysicalNode {
                    kind: NodeKind::ExchangeSource { edge, .. },
                    ..
                }) = fragment.nodes().get(input)
                && context
                    .plan
                    .edges()
                    .get(edge)
                    .is_some_and(|edge| edge.merge_keys.is_some())
            {
                lines.push(format_args!(
                    "{pad}  fused with MERGING-EXCHANGE [fragment={}, node={}]",
                    context.numbers[fragment_id],
                    input.get()
                ))?;
            } else {
                render_operator_profile(observation, &pad, lines)?;
            }
            if matches!(context.level, ExplainLevel::Analyze { verbose: true })
                && matches!(node.kind, NodeKind::Scan { .. })
            {
                let (cache, external) = match observation {
                    SqlExplainObservation::Available(metrics) => {
                        (metrics.bytes_read_from_cache, metrics.bytes_read_externally)
                    }
                    SqlExplainObservation::Unavailable(_) => (None, None),
                };
                lines.push(format_args!(
                    "{pad}  bytesReadFromCache={}, bytesReadExternally={}",
                    OptionalBytes(cache),
                    OptionalBytes(external)
                ))?;
            }
        }
        if let Some(supply) = context.profile.and_then(|profile| {
            profile
                .scans
                .get(&SqlExplainNodeKey::new(fragment_id, node.id))
        }) {
            render_scan_supply(supply, &pad, lines)?;
        }
        pending.extend(
            node.inputs
                .iter()
                .rev()
                .map(|input| (*input, depth.saturating_add(1))),
        );
    }
    Ok(())
}

fn render_scan_supply(
    supply: &SqlExplainScanSupply,
    pad: &str,
    lines: &mut ExplainRenderOutput,
) -> Result<(), SqlCompileError> {
    lines.push(format_args!(
        "{pad}  splitWait={{builds={}, dynamicFilters={}}}",
        supply.build_wait, supply.filter_wait
    ))?;
    for filter in &supply.filters {
        let SqlExplainScanFilter {
            id,
            usage,
            wait,
            at_first_wait,
            latest,
            applied,
        } = filter;
        match applied {
            Some(applied) => lines.push(format_args!(
                "{pad}  dynamicFilter {id}: {usage}, wait={wait}, atFirstWait={at_first_wait}, final={latest}, appliedTasks={}/{}, rows={}->{}",
                applied.applied_tasks, applied.tasks, applied.input_rows, applied.output_rows
            ))?,
            None => lines.push(format_args!(
                "{pad}  dynamicFilter {id}: {usage}, wait={wait}, atFirstWait={at_first_wait}, final={latest}, applied=unavailable"
            ))?,
        }
    }
    Ok(())
}

struct OptionalBytes(Option<u64>);

impl fmt::Display for OptionalBytes {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(bytes) => write!(output, "{bytes}B"),
            None => output.write_str("unavailable"),
        }
    }
}

pub(crate) const WINDOW_INPUT_KEY: &str = "sql.window.input";

pub(super) struct ExchangeDisplay<'a>(pub &'a novarocks_physical_plan::LocalExchange);
impl fmt::Display for ExchangeDisplay<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            novarocks_physical_plan::LocalExchange::Gather => f.write_str("Gather"),
            novarocks_physical_plan::LocalExchange::BatchesToLanes => {
                f.write_str("BatchesToLanes width=TaskDOP passthrough=MultipleLanes")
            }
            novarocks_physical_plan::LocalExchange::MergeLanes { keys, limit } => {
                f.write_str("MergeLanes keys=[")?;
                for (i, key) in keys.iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    write!(
                        f,
                        "v{} {} {}",
                        key.value.get(),
                        sort_direction(key.direction),
                        null_ordering(key.null_ordering)
                    )?;
                }
                f.write_str("]")?;
                if let Some(limit) = limit {
                    write!(f, " limit={limit}")?;
                }
                f.write_str(" passthrough=OneLane")
            }
            novarocks_physical_plan::LocalExchange::HashToLanes(keys) => {
                f.write_str("HashToLanes H=[")?;
                for (i, key) in keys.iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "v{}", key.get())?;
                }
                f.write_str("] width=TaskDOP")
            }
        }
    }
}

struct LaneInputDisplay<'a>(&'a SqlExplainLaneInput);
impl fmt::Display for LaneInputDisplay<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            SqlExplainLaneInput::NotApplicable => f.write_str("not applicable"),
            SqlExplainLaneInput::Unavailable => f.write_str("unavailable"),
            SqlExplainLaneInput::Incomplete => f.write_str("incomplete"),
            SqlExplainLaneInput::Complete {
                instances,
                nonempty,
                ..
            } => {
                let Some(mean) = self.0.mean() else {
                    return f.write_str("unavailable");
                };
                write!(
                    f,
                    "nonempty={nonempty}/{instances}, avg={mean:.2}, relative-stddev="
                )?;
                if let Some(percent) = self.0.relative_stddev_percent() {
                    write!(f, "{percent:.2}%")
                } else {
                    f.write_str("not applicable")
                }
            }
        }
    }
}

struct MeasuredCount(Option<i64>, &'static str);

impl fmt::Display for MeasuredCount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            None => f.write_str("unavailable"),
            Some(n) => write!(f, "{n}{}", self.1),
        }
    }
}

fn render_operator_profile(
    observation: &SqlExplainObservation<SqlExplainOperatorMetrics>,
    pad: &str,
    lines: &mut ExplainRenderOutput,
) -> Result<(), SqlCompileError> {
    match observation {
        SqlExplainObservation::Available(metrics) => {
            if metrics.merge_tasks.is_empty() {
                lines.push(format_args!(
            "{pad}  act={{rows={}, time={}ns, cpu={}ns, min={}ns, max={}ns, peak-mem={}, build-ht={}ns, search={}ns, out-build={}ns, out-probe={}ns, dict={{in_rows={}, kept_rows={}, hydrated_rows={}, in_cols={}, kept_cols={}, hydrated_cols={}, unsupported_cols={}}}}}",
            MeasuredCount(metrics.output_rows, ""),
            metrics.total_time_ns,
            metrics.cpu_time_ns,
            metrics.total_time_min_ns,
            metrics.total_time_max_ns,
            OptionalBytes(metrics.peak_mem_bytes),
            metrics.build_ht_ns,
            metrics.search_ns,
            metrics.out_build_ns,
            metrics.out_probe_ns,
            metrics.dict_input_rows,
            metrics.dict_kept_rows,
            metrics.dict_hydrated_rows,
            metrics.dict_input_columns,
            metrics.dict_kept_columns,
            metrics.dict_hydrated_columns,
            metrics.dict_unsupported_columns
        ))?;
            } else {
                for task in &metrics.merge_tasks {
                    lines.push(format_args!(
                        "{pad}  act={{scope={:?}, receivedRows={}, mergedRows={}, skippedRows={}, rows={}, time={}, peak-mem={}{}{}}}",
                        task.scope, MeasuredCount(task.received, ""), MeasuredCount(task.merged, ""),
                        MeasuredCount(task.skipped, ""), MeasuredCount(task.output, ""),
                        MeasuredCount(task.time_ns, "ns"), OptionalBytes(task.peak_bytes),
                        if task.counters_truncated { ", counters-truncated" } else { "" },
                        if task.operators_truncated { ", operators-truncated" } else { "" },
                    ))?;
                }
            }
            for (operator, input) in metrics.lane_inputs() {
                lines.push(format_args!(
                    "{pad}  lane-input [{operator}]: {}",
                    LaneInputDisplay(input)
                ))?;
                if operator.starts_with("LOCAL_MERGE_SINK")
                    && let SqlExplainLaneInput::Complete { instances, sum, .. } = input
                {
                    lines.push(format_args!(
                        "{pad}  local-merge: lanes={instances}, input-rows={sum}, output-rows={}",
                        MeasuredCount(metrics.output_rows, "")
                    ))?;
                }
            }
            Ok(())
        }
        SqlExplainObservation::Unavailable(reason) => lines.push(format_args!(
            "{pad}  act={{unavailable={}}}",
            reason.stable_name()
        )),
    }
}

struct NodeContractLines<'a, 'control> {
    output: &'a mut ExplainRenderOutput<'control>,
    error: Option<SqlCompileError>,
}

impl<'a, 'control> NodeContractLines<'a, 'control> {
    fn new(output: &'a mut ExplainRenderOutput<'control>) -> Self {
        Self {
            output,
            error: None,
        }
    }

    fn push(&mut self, arguments: impl fmt::Display) {
        if self.error.is_none()
            && let Err(error) = self.output.push(format_args!("{arguments}"))
        {
            self.error = Some(error);
        }
    }

    fn finish(self) -> Result<(), SqlCompileError> {
        match self.error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

fn render_node_contract(
    context: &RenderContext<'_>,
    fragment_id: FragmentId,
    fragment: &Fragment,
    node: &PhysicalNode,
    pad: &str,
    lines: &mut NodeContractLines<'_, '_>,
) {
    let plan = context.plan;
    let level = context.level;
    if matches!(level, ExplainLevel::Verbose | ExplainLevel::Analyze { .. }) {
        lines.push(format_args!(
            "{pad}  output values: [{}]",
            joined(
                &node.output.columns,
                ", ",
                |value: &ValueId, output: &mut fmt::Formatter<'_>| {
                    write!(output, "v{}", value.get())
                }
            )
        ));
        for (ordinal, properties) in node.required_inputs.iter().enumerate() {
            lines.push(format_args!(
                "{pad}  required-input[{ordinal}] distribution={}, multiplicity={}, ordering=[{}]",
                format_distribution_complete(context, fragment_id, &properties.distribution),
                row_multiplicity(properties.row_multiplicity),
                joined(
                    &properties.ordering,
                    ", ",
                    |key: &novarocks_physical_plan::OrderingKey,
                     output: &mut fmt::Formatter<'_>| {
                        write!(
                            output,
                            "{} {} NULLS {}",
                            context.value_name(fragment_id, key.value),
                            sort_direction(key.direction),
                            null_ordering(key.null_ordering)
                        )
                    }
                )
            ));
        }
        lines.push(format_args!(
            "{pad}  PARTITION: {}",
            format_distribution(context, fragment_id, &node.output_properties.distribution)
        ));
        lines.push(format_args!(
            "{pad}  multiplicity={}, ordering=[{}]",
            row_multiplicity(node.output_properties.row_multiplicity),
            joined(
                &node.output_properties.ordering,
                ", ",
                |key: &novarocks_physical_plan::OrderingKey, output: &mut fmt::Formatter<'_>| {
                    write!(
                        output,
                        "{} {} NULLS {}",
                        context.value_name(fragment_id, key.value),
                        sort_direction(key.direction),
                        null_ordering(key.null_ordering)
                    )
                }
            )
        ));
    }
    match &node.kind {
        NodeKind::Scan {
            occurrence,
            relation,
            connector_outputs,
            residuals,
            ..
        } => {
            let relation_kind = match relation.as_ref() {
                novarocks_physical_plan::Relation::Data(_) => "data".to_string(),
                novarocks_physical_plan::Relation::Metadata(metadata) => {
                    format!("metadata({})", metadata.kind.as_str())
                }
            };
            lines.push(format_args!(
                "{pad}  occurrence=cr{}, relation={relation_kind}, schema-fields={}",
                occurrence.get(),
                relation.schema().len(),
            ));
            lines.push(format_args!(
                "{pad}  connector-read={}",
                format_connector_read(relation.read())
            ));
            match relation.as_ref() {
                novarocks_physical_plan::Relation::Data(data) => lines.push(format_args!(
                    "{pad}  selection-digest={}",
                    format_hex(&data.selection_digest)
                )),
                novarocks_physical_plan::Relation::Metadata(metadata) => lines.push(format_args!(
                    "{pad}  selection-digest={}, coverage-evidence={{bytes={}, digest={}}}",
                    format_hex(&metadata.selection_digest),
                    metadata.coverage_evidence.len(),
                    digest_bytes(&metadata.coverage_evidence)
                )),
            }
            for (ordinal, field) in relation.schema().iter().enumerate() {
                lines.push(format_args!(
                    "{pad}  relation-field[{ordinal}] column={} type={}",
                    format_connector_payload!(&field.column.column_payload),
                    format_value_type(&field.ty)
                ));
            }
            for (ordinal, (column, value)) in connector_outputs.iter().enumerate() {
                if let Some(ty) = fragment.values().get(value).map(|value| &value.ty) {
                    lines.push(format_args!(
                        "{pad}  connector-output[{ordinal}] column={} -> {} type={}",
                        format_connector_payload!(&column.column_payload),
                        context.value_name(fragment_id, *value),
                        format_value_type(ty)
                    ));
                } else {
                    lines.push(format_args!(
                        "{pad}  connector-output[{ordinal}] column={} -> {} type=unknown",
                        format_connector_payload!(&column.column_payload),
                        context.value_name(fragment_id, *value)
                    ));
                }
            }
            if lines.error.is_none() {
                lines.error = render_connector_filter(context.connector_filters, *occurrence, format_args!("{pad}  "), lines.output).err();
            }
            for residual in residuals {
                lines.push(format_args!("{pad}  residual root={}", RootRef(node.id, *residual)));
            }
            if let Some(materialized_view) = context.annotations.value(
                AnnotationSubject::Node(fragment_id, node.id),
                "sql.mv_rewritten_from",
            ) {
                lines.push(format_args!("{pad}  rewritten with mv: {materialized_view}"));
            }
            if let Some(provenance) = context.annotations.value(
                AnnotationSubject::Node(fragment_id, node.id),
                "sql.mv_rewrite_provenance",
            ) {
                lines.push(format_args!("{pad}  mv rewrite provenance: {provenance}"));
            }
            lines.push(format_args!(
                "{pad}  connector-outputs=[{}], residuals=[{}]",
                joined(connector_outputs, ", ", |(_, value): &(novarocks_physical_plan::ConnectorColumnReference, ValueId), output: &mut fmt::Formatter<'_>| write!(output, "v{}", value.get())),
                format_root_refs(node.id, residuals)
            ));
        }
        NodeKind::Filter { predicates } => {
            for (ordinal, predicate) in predicates.iter().enumerate() {
                lines.push(format_args!(
                    "{pad}  predicates[{ordinal}]: {}",
                    format_root(plan, fragment_id, fragment, node.id, *predicate)
                ));
            }
        }
        NodeKind::Project { expressions } => lines.push(format_args!(
            "{pad}  expressions=[{}]",
            joined(expressions, ", ", |(expression, output): &(RootOrdinal, ValueId), formatter: &mut fmt::Formatter<'_>| write!(
                    formatter,
                    "{} AS {}",
                    format_root(plan, fragment_id, fragment, node.id, *expression),
                    context.value_name(fragment_id, *output)
                ))
        )),
        NodeKind::Aggregate { group_by, calls, .. } => {
            lines.push(format_args!(
                "{pad}  group-by=[{}]",
                joined(group_by, ", ", |(expression, output): &(RootOrdinal, ValueId), formatter: &mut fmt::Formatter<'_>| write!(
                            formatter,
                            "{} AS {}",
                            format_root(plan, fragment_id, fragment, node.id, *expression),
                            context.value_name(fragment_id, *output)
                        ))
            ));
            lines.push(format_args!(
                "{pad}  calls=[{}]",
                joined(calls, "; ", |call: &novarocks_physical_plan::AggregateCall, formatter: &mut fmt::Formatter<'_>| {
                    write!(
                        formatter,
                        "a{}:{}@{} phase={} args=[{}] distinct={} order-by=[{}]",
                        call.id.get(),
                        call.binding.function.function_id.as_str(),
                        call.binding.function.overload.as_str(),
                        aggregate_phase(call.binding.phase),
                        joined(&call.arguments, ", ", |expression: &RootOrdinal, output: &mut fmt::Formatter<'_>| format_root(plan, fragment_id, fragment, node.id, *expression).fmt(output)),
                        call.distinct,
                        format_sort_exprs(plan, fragment_id, fragment, node.id, &call.order_by),
                    )?;
                    if let Some(predicate) = call.filter_root {
                        write!(
                            formatter,
                            " filter=[{}]",
                            format_root(plan, fragment_id, fragment, node.id, predicate),
                        )?;
                    }
                    write!(formatter, " ->v{}", context.value_name(fragment_id, call.output))
                })
            ));
        }
        NodeKind::ExchangeSource { edge, imports } => {
            lines.push(format_args!(
                "{pad}  edge={}, imports=[{}]",
                edge.get(),
                joined(imports, ", ", |(source, destination): &(ValueId, ValueId), formatter: &mut fmt::Formatter<'_>| write!(formatter, "v{}->v{}", source.get(), destination.get()))
            ));
            if let Some(keys) = plan.edges().get(edge).and_then(|edge| edge.merge_keys.as_ref()) {
                lines.push(format_args!("{pad}  merge-by=[{}]",
                    joined(&keys.destination, ", ", |key: &novarocks_physical_plan::OrderingKey, output: &mut fmt::Formatter<'_>| {
                        write!(output, "{} {} NULLS {}", context.value_name(fragment_id, key.value),
                            sort_direction(key.direction), null_ordering(key.null_ordering))
                    })));
            }
        },
        NodeKind::HashJoin {
            kind,
            build_side,
            distribution,
            null_extended,
condition,
} => {
            let keys = condition.keys();
            let residual = condition.residual();
            lines.push(format_args!("{pad}  join: {} JOIN", join_kind_label(*kind, condition.is_null_aware())));
            lines.push(format_args!(
                "{pad}  kind={}, build-side={}, distribution={}, keys=[{}], residual={}, null-extended=[{}]",
                join_kind_label(*kind, condition.is_null_aware()),
                join_side(*build_side),
                join_distribution_label(*distribution),
                joined(keys, ", ", |key: &novarocks_physical_plan::JoinKey, formatter: &mut fmt::Formatter<'_>| write!(
                        formatter,
                        "{} {} {}",
                        format_root(plan, fragment_id, fragment, node.id, key.left),
                        if key.null_safe { "<=>" } else { "=" },
                        format_root(plan, fragment_id, fragment, node.id, key.right)
                    )),
                format_optional_root(plan, fragment_id, fragment, node.id, *residual),
                format_value_ids(null_extended)
            ));
            if let novarocks_physical_plan::HashJoinCondition::NullAwareEqual { member_relation, .. } = condition {
                lines.push(format_args!("{pad}  membership={member_relation:?}"));
            }
            if let Some(scope) = condition.scope_keys() {
                lines.push(format_args!(
                    "{pad}  scope-keys=[{}]",
                    joined(scope, ", ", |key: &novarocks_physical_plan::JoinKey, formatter: &mut fmt::Formatter<'_>| write!(
                        formatter, "{} {} {}",
                        format_root(plan, fragment_id, fragment, node.id, key.left),
                        if key.null_safe { "<=>" } else { "=" },
                        format_root(plan, fragment_id, fragment, node.id, key.right)
                    ))
                ));
            }
        }
        NodeKind::NestLoopJoin {
            kind,
            distribution,
            member,
            predicate,
            null_extended,
        } => {
            if let Some(member) = member {
                lines.push(format_args!(
                    "{pad}  membership={:?}({}, {})",
                    member.member_relation,
                    format_root(plan, fragment_id, fragment, node.id, member.probe),
                    format_root(plan, fragment_id, fragment, node.id, member.build)
                ));
            }
            lines.push(format_args!("{pad}  join: {} JOIN", join_kind_label(*kind, member.is_some())));
            lines.push(format_args!(
                "{pad}  kind={}, distribution={}, on: {}, null-extended=[{}]",
                join_kind_label(*kind, member.is_some()),
                nest_loop_distribution(*distribution),
                format_optional_root(plan, fragment_id, fragment, node.id, *predicate),
                format_value_ids(null_extended)
            ));
        }
        NodeKind::Sort { order_by, mode } => match mode {
                novarocks_physical_plan::SortMode::Global => lines.push(format_args!(
                    "{pad}  mode=global, order-by=[{}]",
                    format_sort_exprs(plan, fragment_id, fragment, node.id, order_by)
                )),
                novarocks_physical_plan::SortMode::Lanes => lines.push(format_args!(
                    "{pad}  mode=lanes, order-by=[{}]",
                    format_sort_exprs(plan, fragment_id, fragment, node.id, order_by)
                )),
                novarocks_physical_plan::SortMode::Analytic { partition_by, known_prefix } => lines.push(format_args!(
                    "{pad}  mode=analytic partition-by=[{}], order-by=[{}], prefix={known_prefix}",
                    format_sort_exprs(plan, fragment_id, fragment, node.id, partition_by),
                    format_sort_exprs(plan, fragment_id, fragment, node.id, order_by)
                )),
                novarocks_physical_plan::SortMode::PartitionTopN {
                    partition_by,
                    limit,
                    kind,
                } => lines.push(format_args!(
                    "{pad}  mode=analytic, partition_limit={limit} topn_type={} partition-by=[{}], order-by=[{}]",
                    partition_topn_label(*kind),
                    format_sort_exprs(plan, fragment_id, fragment, node.id, partition_by),
                    format_sort_exprs(plan, fragment_id, fragment, node.id, order_by)
                )),
            },
        NodeKind::TopN {
            order_by,
            limit,
            offset,
            phase,
            reduction,
        } => {
            lines.push(format_args!(
                "{pad}  phase={}, limit={limit}, offset={offset}, order-by=[{}]",
                topn_phase(*phase),
                format_sort_exprs(plan, fragment_id, fragment, node.id, order_by)
            ));
            if matches!(reduction, novarocks_physical_plan::TopNReduction::RowsWithTies) {
                lines.push(format_args!("{pad}  unit=row, ties=kept"));
            }
            if let novarocks_physical_plan::TopNReduction::GroupedStates { group_by, calls, comparator } = reduction {
                lines.push(format_args!("{pad}  unit=group-key, keys={}, merged-states={}, comparator={}", group_by.len(), calls.len(), comparator.stable_name()));
            }
        },
        NodeKind::Limit { limit, offset, .. } => match limit {
            Some(limit) => lines.push(format_args!("{pad}  limit={limit}, offset={offset}")),
            None => lines.push(format_args!("{pad}  limit=none, offset={offset}")),
        },
        NodeKind::LocalExchange(action) => lines.push(format_args!("{pad}  {}",ExchangeDisplay(action))),
        NodeKind::Window(spec) | NodeKind::RowNumber(novarocks_physical_plan::RowNumberSpec {window:spec,..}) => {
            if let Some(value) = context.annotations.value(AnnotationSubject::Node(fragment_id, node.id), WINDOW_INPUT_KEY) {
                lines.push(format_args!("{pad}  {value}"));
            }
            lines.push(format_args!("{pad}  partition-by=[{}], order-by=[{}]",
                format_sort_exprs(plan, fragment_id, fragment, node.id, &spec.partition_by),
                format_sort_exprs(plan, fragment_id, fragment, node.id, &spec.order_by)));
            for (ordinal, call) in spec.calls.iter().enumerate() {
                lines.push(format_args!("{pad}  WINDOW CALL {ordinal}: {}", WindowCallDisplay { node: node.id, call }));
            }
        }
        NodeKind::RowPattern(spec) => {
            if let Some(value) = context.annotations.value(AnnotationSubject::Node(fragment_id, node.id), WINDOW_INPUT_KEY) {
                lines.push(format_args!("{pad}  {value}"));
            }
            lines.push(format_args!(
                "{pad}  partition-by=[{}], order-by=[{}]",
                joined(&spec.partition_by, ", ", |key: &ValueId, formatter: &mut fmt::Formatter<'_>| {
                    context.value_name(fragment_id, *key).fmt(formatter)
                }),
                joined(&spec.order_by, ", ", |key: &novarocks_physical_plan::OrderingKey, formatter: &mut fmt::Formatter<'_>| write!(
                    formatter,
                    "{} {} NULLS {}",
                    context.value_name(fragment_id, key.value),
                    sort_direction(key.direction),
                    null_ordering(key.null_ordering)
                ))
            ));
            lines.push(format_args!("{pad}  pattern={}", super::row_pattern::pattern_text(&spec.pattern, &spec.labels)));
            lines.push(format_args!("{pad}  {}", super::row_pattern::output_text(spec.output)));
            lines.push(format_args!("{pad}  {}", super::row_pattern::skip_text(&spec.skip, &spec.labels)));
            for (kind, reads) in [("ROW", &spec.rows), ("READ", &spec.reads), ("MEASURE", &spec.measures)] {
                for read in reads {
                    lines.push(format_args!(
                        "{pad}  {kind} v{}={}",
                        read.output.get(),
                        super::row_pattern::ReadText(read, &spec.labels, read.source.input().map(|input| context.value_name(fragment_id, input)))
                    ));
                }
            }
            for (call, fold) in spec.calls.iter().zip(&spec.folds) {
                let arguments = joined(&call.arguments, ", ", |root: &RootOrdinal, formatter: &mut fmt::Formatter<'_>| {
                    format_root(plan, fragment_id, fragment, node.id, *root).fmt(formatter)
                });
                let text = format!("{}({arguments})", call.binding.function.function_id.as_str());
                lines.push(format_args!(
                    "{pad}  AGGREGATE v{}={}",
                    call.output.get(),
                    super::row_pattern::FoldText(fold, &spec.labels, text)
                ));
            }
            for (label, condition) in &spec.definitions {
                lines.push(format_args!(
                    "{pad}  DEFINE {} AS {}",
                    spec.labels[label.index()],
                    format_root(plan, fragment_id, fragment, node.id, *condition)
                ));
            }
        }
        NodeKind::SetOp {
            kind,
            input_mappings,
        } => lines.push(format_args!(
            "{pad}  kind={}, input-mappings=[{}]",
            set_operation_kind(*kind),
            SetOpMappingsDisplay(input_mappings)
        )),
        NodeKind::SystemRelation { output_fields, data } => {
            let state = match data {
                novarocks_physical_plan::SystemRelationData::Deferred => "deferred",
                novarocks_physical_plan::SystemRelationData::Batches { .. } => "snapshot",
            };
            lines.push(format_args!("{pad}  system-relation columns={}, data={state}", output_fields.len()));
            for (key, label) in [("sql.system.required_columns", "required-columns"), ("sql.system.key_constraint", "key-constraint")] {
                if let Some(value) = context.annotations.value(AnnotationSubject::Node(fragment_id, node.id), key) {
                    lines.push(format_args!("{pad}  {label}={value}"));
                }
            }
        }
        NodeKind::Values { rows } => lines.push(format_args!(
            "{pad}  rows=[{}]",
            ValuesRowsDisplay { plan, fragment_id, fragment, node: node.id, rows }
        )),
        NodeKind::Repeat {
            grouping_sets,
            grouping_values,
            grouping_outputs,
            ..
        } => lines.push(format_args!(
            "{pad}  grouping-sets=[{}], grouping-values=[{}], grouping-outputs=[{}]",
            GroupingSetsDisplay(grouping_sets),
            joined(grouping_values, ", ", |(input, output): &(ValueId, ValueId), formatter: &mut fmt::Formatter<'_>| write!(formatter, "v{}->v{}", input.get(), output.get())),
            joined(grouping_outputs, ", ", |output: &novarocks_physical_plan::GroupingOutput, formatter: &mut fmt::Formatter<'_>| write!(
                    formatter,
                    "{}->v{}",
                    if output.arguments.is_empty() {
                        "ordinal".to_owned()
                    } else {
                        format!("[{}]", format_value_ids(&output.arguments))
                    },
                    output.output.get()
                ))
        )),

        NodeKind::GenerateSeries { start, stop, step } => lines.push(format_args!(
            "{pad}  start={}, stop={}, step={}",
            format_root(plan, fragment_id, fragment, node.id, *start),
            format_root(plan, fragment_id, fragment, node.id, *stop),
            format_optional_root(plan, fragment_id, fragment, node.id, *step)
        )),
        NodeKind::TableFunction {
            function,
            arguments,
            outputs,
            left_outer,
        } => lines.push(format_args!(
            "{pad}  function={}@{}, arguments=[{}], outputs=[{}], left-outer={left_outer}",
            function.function_id.as_str(),
            function.overload.as_str(),
            joined(arguments, ", ", |argument: &RootOrdinal, formatter: &mut fmt::Formatter<'_>| format_root(plan, fragment_id, fragment, node.id, *argument).fmt(formatter)),
            format_table_function_outputs(outputs)
        )),
        NodeKind::AssertOneRow(assertion) => {
            lines.push(format_args!(
                "{pad}  assertion={}",
                format_row_count_assertion(assertion)
            ));
        }
        NodeKind::ChangeEventExpand {
            events,
            effect_output,
        } => lines.push(format_args!(
            "{pad}  effect-output=v{}, events=[{}]",
            effect_output.get(),
            joined(events, "; ", |event: &novarocks_physical_plan::ChangeEventSpec, formatter: &mut fmt::Formatter<'_>| write!(
                    formatter,
                    "effect={} predicate={} assignments=[{}]",
                    connector_row_mutation_effect(event.effect),
                    format_optional_root(plan, fragment_id, fragment, node.id, event.predicate),
                    joined(&event.assignments, ", ", |assignment: &novarocks_physical_plan::ChangeAssignment, output: &mut fmt::Formatter<'_>| write!(
                            output,
                            "v{}->{}",
                            assignment.output.get(),
                            format_optional_root(
                                plan,
                                fragment_id,
                                fragment,
                                node.id,
                                assignment.expression
                            )
                        ))
                ))
        )),
        NodeKind::WriteLayoutKey { key_inputs, output_key } => lines.push(format_args!(
            "{pad}  partition-inputs=[{}], layout-key=v{}",
            format_value_ids(key_inputs),
            output_key.get(),
        )),
        NodeKind::PersistentGroupingHash { key_inputs, output_key, algorithm } => lines.push(format_args!(
            "{pad}  inputs=[{}], hash=v{}, algorithm={}",
            format_value_ids(key_inputs), output_key.get(), algorithm.stable_name(),
        )),
        NodeKind::ContentApply(spec) => lines.push(format_args!(
            "{pad}  weighted-content=[{}], target-content=[{}], route-keys={:?}, weight=v{}",
            format_value_ids(&spec.weighted_content),
            format_value_ids(&spec.target_content),
            spec.route_keys,
            spec.weight.get(),
        )),
        NodeKind::PositionShard(spec) => lines.push(format_args!(
            "{pad}  target={}, contribution-routes={}",
            spec.target.get(),
            spec.inputs.len(),
        )),
        NodeKind::TableWriter { target } => lines.push(format_args!(
            "{pad}  target={}, input=[{}], required-distribution={}, fields=[{}], output-schema={}, partial-aggregates=[{}]",
            target.write_target_ordinal.get(),
            format_value_ids(&target.input),
            format_distribution_complete(context, fragment_id, &target.required_distribution),
            joined(&target.target_fields, "; ", |field: &novarocks_physical_plan::WriterTargetField, formatter: &mut fmt::Formatter<'_>| write!(
                    formatter,
                    "token={} input=v{} projected=v{} type={} hidden={}",
                    format_hex(&field.token.to_bytes()),
                    field.input.get(),
                    field.projected.get(),
                    format_value_type(&field.ty),
                    field.hidden
                )),
            format_writer_schema(&target.output_schema),
            format_writer_aggregates(&target.partial_aggregates)
        )),
        NodeKind::TableFinish(spec) => lines.push(format_args!(
            "{pad}  targets=[{}], count-mode={}, writer-results-input={}, summary-inputs={:?}, input-schema={}, output-schema={}, final-aggregates=[{}], statistics-targets=[{}]",
            joined(&spec.expected_target_ordinals, ", ", |ordinal: &WriteTargetOrdinal, formatter: &mut fmt::Formatter<'_>| ordinal.get().fmt(formatter)),
            finish_count_mode_name(spec.count_mode),
            spec.inputs.writer_results,
            spec.inputs.summaries,
            format_writer_schema(&spec.input_schema),
            format_writer_schema(&spec.output_schema),
            format_writer_aggregates(&spec.final_aggregates),
            joined(&spec.statistics_targets,", ", |target:&WriterStatisticsTarget, formatter:&mut fmt::Formatter<'_>|write!(formatter,"target={} outputs=[{}]", target.write_target_ordinal.get(),format_value_ids(&target.final_outputs)))
        )),
    }
}

#[derive(Clone, Copy)]
struct DefinitionRef(NodeId, ExprId);
impl fmt::Display for DefinitionRef {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(out, "n{}:e{}", self.0.get(), self.1.get())
    }
}
#[derive(Clone, Copy)]
struct RootRef(NodeId, RootOrdinal);
impl fmt::Display for RootRef {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(out, "n{}:r{}", self.0.get(), self.1.get())
    }
}
struct RootRefsDisplay<'a>(NodeId, &'a [RootOrdinal]);
impl fmt::Display for RootRefsDisplay<'_> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        joined(
            self.1,
            ", ",
            |root: &RootOrdinal, out: &mut fmt::Formatter<'_>| RootRef(self.0, *root).fmt(out),
        )
        .fmt(out)
    }
}
fn format_root_refs(node: NodeId, roots: &[RootOrdinal]) -> RootRefsDisplay<'_> {
    RootRefsDisplay(node, roots)
}

struct SetOpMappingsDisplay<'a>(&'a [Box<[ValueId]>]);

impl fmt::Display for SetOpMappingsDisplay<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, mapping) in self.0.iter().enumerate() {
            if index != 0 {
                formatter.write_str(", ")?;
            }
            write!(formatter, "[{}]", format_value_ids(mapping))?;
        }
        Ok(())
    }
}

struct GroupingSetsDisplay<'a>(&'a [Box<[ValueId]>]);

impl fmt::Display for GroupingSetsDisplay<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, set) in self.0.iter().enumerate() {
            if index != 0 {
                formatter.write_str(", ")?;
            }
            write!(formatter, "[{}]", format_value_ids(set))?;
        }
        Ok(())
    }
}

struct ValuesRowsDisplay<'a> {
    plan: &'a PhysicalPlan,
    fragment_id: FragmentId,
    fragment: &'a Fragment,
    node: NodeId,
    rows: &'a [Box<[RootOrdinal]>],
}

impl fmt::Display for ValuesRowsDisplay<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (row_index, row) in self.rows.iter().enumerate() {
            if row_index != 0 {
                formatter.write_str(", ")?;
            }
            formatter.write_str("[")?;
            for (column_index, expression) in row.iter().enumerate() {
                if column_index != 0 {
                    formatter.write_str(", ")?;
                }
                format_root(
                    self.plan,
                    self.fragment_id,
                    self.fragment,
                    self.node,
                    *expression,
                )
                .fmt(formatter)?;
            }
            formatter.write_str("]")?;
        }
        Ok(())
    }
}

fn format_optional_root(
    _plan: &PhysicalPlan,
    _fragment_id: FragmentId,
    _fragment: &Fragment,
    node: NodeId,
    expression: Option<RootOrdinal>,
) -> String {
    expression.map_or_else(|| "none".to_string(), |root| format_root_ref(node, root))
}

fn format_root(
    _plan: &PhysicalPlan,
    _fragment_id: FragmentId,
    _fragment: &Fragment,
    node: NodeId,
    expression: RootOrdinal,
) -> String {
    format_root_ref(node, expression)
}

fn format_root_ref(node: NodeId, expression: RootOrdinal) -> String {
    format!("{}", RootRef(node, expression))
}

fn function_display_name(identity: &novarocks_physical_plan::FunctionId) -> &str {
    identity
        .as_str()
        .split('/')
        .rev()
        .nth(1)
        .unwrap_or_else(|| identity.as_str())
}

struct ValueIdsDisplay<'a>(&'a [ValueId]);

impl fmt::Display for ValueIdsDisplay<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        joined(
            self.0,
            ", ",
            |value: &ValueId, output: &mut fmt::Formatter<'_>| write!(output, "v{}", value.get()),
        )
        .fmt(formatter)
    }
}

fn format_value_ids(values: &[ValueId]) -> ValueIdsDisplay<'_> {
    ValueIdsDisplay(values)
}

struct SortExprsDisplay<'a>(NodeId, &'a [SortExpr]);

impl fmt::Display for SortExprsDisplay<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        joined(
            self.1,
            ", ",
            |expression: &SortExpr, output: &mut fmt::Formatter<'_>| {
                write!(
                    output,
                    "{} {} NULLS {}",
                    RootRef(self.0, expression.expr),
                    sort_direction(expression.direction),
                    null_ordering(expression.null_ordering)
                )
            },
        )
        .fmt(formatter)
    }
}

fn format_sort_exprs<'a>(
    _plan: &PhysicalPlan,
    _fragment_id: FragmentId,
    _fragment: &Fragment,
    node: NodeId,
    expressions: &'a [SortExpr],
) -> SortExprsDisplay<'a> {
    SortExprsDisplay(node, expressions)
}

fn format_distribution<'a>(
    context: &'a RenderContext<'a>,
    fragment: FragmentId,
    distribution: &'a novarocks_physical_plan::Distribution,
) -> DistributionDisplay<'a> {
    format_distribution_complete(context, fragment, distribution)
}

fn join_distribution_label(
    distribution: novarocks_physical_plan::JoinDistribution,
) -> &'static str {
    match distribution {
        novarocks_physical_plan::JoinDistribution::Colocated => "COLOCATED",
        novarocks_physical_plan::JoinDistribution::Partitioned => "PARTITIONED",
        novarocks_physical_plan::JoinDistribution::BroadcastBuild => "BROADCAST",
        novarocks_physical_plan::JoinDistribution::Singleton => "SINGLETON",
    }
}

fn join_kind_label(kind: novarocks_physical_plan::JoinKind, membership: bool) -> &'static str {
    match kind {
        novarocks_physical_plan::JoinKind::Cross => "CROSS",
        novarocks_physical_plan::JoinKind::Inner => "INNER",
        novarocks_physical_plan::JoinKind::LeftOuter => "LEFT OUTER",
        novarocks_physical_plan::JoinKind::RightOuter => "RIGHT OUTER",
        novarocks_physical_plan::JoinKind::FullOuter => "FULL OUTER",
        novarocks_physical_plan::JoinKind::LeftSemi => "LEFT SEMI",
        novarocks_physical_plan::JoinKind::RightSemi => "RIGHT SEMI",
        novarocks_physical_plan::JoinKind::LeftAnti => "LEFT ANTI",
        novarocks_physical_plan::JoinKind::RightAnti => "RIGHT ANTI",
        novarocks_physical_plan::JoinKind::LeftMark if membership => "NULL AWARE LEFT MARK",
        novarocks_physical_plan::JoinKind::LeftMark => "LEFT MARK",
        novarocks_physical_plan::JoinKind::NullAwareLeftAnti => "NULL AWARE LEFT ANTI",
    }
}

fn partition_topn_label(kind: novarocks_physical_plan::PartitionTopNType) -> &'static str {
    match kind {
        novarocks_physical_plan::PartitionTopNType::RowNumber => "ROW_NUMBER",
        novarocks_physical_plan::PartitionTopNType::Rank => "RANK",
        novarocks_physical_plan::PartitionTopNType::DenseRank => "DENSE_RANK",
    }
}

pub(super) fn aggregate_phase_label(
    calls: &[novarocks_physical_plan::AggregateCall],
    grouping: novarocks_physical_plan::AggregateGrouping,
) -> &'static str {
    use novarocks_physical_plan::{AggregateGrouping, AggregatePhase};
    let Some(first) = calls.first() else {
        return match grouping {
            AggregateGrouping::Partial => "LOCAL",
            AggregateGrouping::Complete => "DISTINCT_GLOBAL",
        };
    };
    if calls
        .iter()
        .any(|call| call.binding.phase != first.binding.phase)
    {
        return "MIXED";
    }
    match first.binding.phase {
        AggregatePhase::Single => "SINGLE",
        AggregatePhase::Partial if grouping == AggregateGrouping::Complete => "DISTINCT_GLOBAL",
        AggregatePhase::Partial => "LOCAL",
        AggregatePhase::Intermediate => "INTERMEDIATE",
        AggregatePhase::Final => "GLOBAL",
    }
}

struct WriterAggregatesDisplay<'a>(&'a [novarocks_physical_plan::WriterAggregateCall]);

impl fmt::Display for WriterAggregatesDisplay<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        joined(
            self.0,
            "; ",
            |call: &novarocks_physical_plan::WriterAggregateCall,
             output: &mut fmt::Formatter<'_>| {
                write!(
                    output,
                    "{}@{} phase={} v{}->v{}",
                    call.binding.function.function_id.as_str(),
                    call.binding.function.overload.as_str(),
                    aggregate_phase(call.binding.phase),
                    call.input.get(),
                    call.output.get()
                )
            },
        )
        .fmt(formatter)
    }
}

fn format_writer_aggregates(
    calls: &[novarocks_physical_plan::WriterAggregateCall],
) -> WriterAggregatesDisplay<'_> {
    WriterAggregatesDisplay(calls)
}

struct WriterSchemaDisplay<'a>(&'a novarocks_physical_plan::WriterRelationSchema);

impl fmt::Display for WriterSchemaDisplay<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{{revision={}, fields=[{}]}}",
            self.0.revision,
            joined(
                &self.0.fields,
                "; ",
                |field: &novarocks_physical_plan::WriterRelationField,
                 output: &mut fmt::Formatter<'_>| write!(
                    output,
                    "v{}:{}:{}:{}",
                    field.value.get(),
                    quote_text(&field.name),
                    format_value_type(&field.ty),
                    writer_relation_field_role(field.role)
                )
            )
        )
    }
}

fn format_writer_schema(
    schema: &novarocks_physical_plan::WriterRelationSchema,
) -> WriterSchemaDisplay<'_> {
    WriterSchemaDisplay(schema)
}

fn format_hex(bytes: &[u8]) -> Hex<'_> {
    Hex(bytes)
}

fn render_annotations(
    context: &RenderContext<'_>,
    subject: AnnotationSubject,
    pad: &str,
    lines: &mut ExplainRenderOutput,
) -> Result<(), SqlCompileError> {
    for annotation in context
        .annotations
        .get(subject)
        .iter()
        .filter(|annotation| !annotation_is_internal_display(&annotation.key))
    {
        lines.push(format_args!("{pad}{}={}", annotation.key, annotation.value))?;
    }
    Ok(())
}

/// Both display paths use the same public SQL domains and FE decisions.
pub(super) fn render_connector_filter(
    filters: Option<&ConnectorFilterDisplays>,
    scan: novarocks_physical_plan::ConnectorReadOccurrenceId,
    pad: impl fmt::Display,
    lines: &mut ExplainRenderOutput,
) -> Result<(), SqlCompileError> {
    let Some(filters) = filters else {
        return Ok(());
    };
    let filter = filters
        .get(&scan)
        .ok_or_else(|| invalid_request("EXPLAIN scan has no matching connector filter display"))?;
    if !filter.remote_operations.is_empty()
        || filter.estimate_origin != novarocks_connector_types::relation::EstimateOrigin::Unknown
    {
        lines.push(format_args!(
            "{pad}connector-operations scan=cr{} remote=[{}] estimate={:?}",
            scan.get(),
            filter.remote_operations.join(", "),
            filter.estimate_origin
        ))?;
    }
    let disposition = match filter.disposition {
        Some(ReadPushdownDisposition::Unsupported) => "unsupported",
        Some(ReadPushdownDisposition::PruningOnly) => "pruning-only",
        Some(ReadPushdownDisposition::Exact) => "exact",
        None if filter.predicates.is_empty() => "not-offered",
        None => "unavailable",
    };
    lines.push(format_args!(
        "{pad}connector-filter scan=cr{} disposition={disposition}",
        scan.get()
    ))?;
    for (position, predicate) in &filter.predicates {
        let occurrence = position.get();
        let extracted = predicate.extraction_exact;
        let exact = predicate.exact_eligible;
        let guarantee = scan_filter_decision(predicate.guarantee);
        let summary = predicate.constraint.summary();
        if summary.is_none() || summary.is_all() {
            let kind = if summary.is_none() { "none" } else { "all" };
            lines.push(format_args!(
                "{pad}  connector-constraint occurrence={occurrence} summary={kind} exact_eligible={exact} sql_guarantee={guarantee} extraction_exact={extracted}"
            ))?;
            continue;
        }
        for (&ordinal, domain) in summary.domains().expect("non-empty tuple domain") {
            let name = filter.columns.get(ordinal as usize).ok_or_else(|| {
                invalid_request(
                    "EXPLAIN connector constraint references an absent projection column",
                )
            })?;
            lines.push(format_args!(
                "{pad}  connector-constraint occurrence={occurrence} column={} ordinal={ordinal} values={} null_allowed={} exact_eligible={exact} sql_guarantee={guarantee} extraction_exact={extracted}",
                ConstraintColumn(name), ConstraintValues(domain.values()), domain.null_allowed(),
            ))?;
        }
    }
    Ok(())
}

struct ConstraintColumn<'a>(&'a str);
impl fmt::Display for ConstraintColumn<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self
            .0
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        {
            f.write_str(self.0)
        } else {
            Quoted(self.0).fmt(f)
        }
    }
}

/// Stream values, including arbitrarily long lists and escaped strings, into
/// the bounded writer. The shared ValueSet already owns the canonical order.
struct ConstraintValues<'a>(&'a ValueSet);
impl fmt::Display for ConstraintValues<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_none() {
            return f.write_str("none");
        }
        for (index, range) in self.0.ranges().iter().enumerate() {
            if index > 0 {
                f.write_str(" U ")?;
            }
            match range.low() {
                Bound::Unbounded => f.write_str("(-inf")?,
                Bound::Inclusive(v) => write!(f, "[{}", ConstraintValue(v))?,
                Bound::Exclusive(v) => write!(f, "({}", ConstraintValue(v))?,
            }
            match range.high() {
                Bound::Unbounded => f.write_str(",+inf)")?,
                Bound::Inclusive(v) => write!(f, ",{}]", ConstraintValue(v))?,
                Bound::Exclusive(v) => write!(f, ",{})", ConstraintValue(v))?,
            }
        }
        Ok(())
    }
}

struct ConstraintValue<'a>(&'a ConnectorValue);
impl fmt::Display for ConstraintValue<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use ConnectorValue::*;
        match self.0 {
            Boolean(v) => v.fmt(f),
            TinyInt(v) => v.fmt(f),
            SmallInt(v) => v.fmt(f),
            Integer(v) => v.fmt(f),
            BigInt(v) => v.fmt(f),
            Real(v) => v.fmt(f),
            Double(v) => v.fmt(f),
            Decimal {
                unscaled, scale, ..
            } => write!(f, "{unscaled}e{}", -i16::from(*scale)),
            Date(days) => {
                let (year, month, day) =
                    novarocks_functions::datetime_value::date32_to_gregorian(*days);
                write!(f, "{year:04}-{month:02}-{day:02}")
            }
            TimeMicros(v) => write!(f, "time_us({v})"),
            TimestampMicros(v) => write!(f, "timestamp_us({v})"),
            TimestampMillis(v) => write!(f, "timestamp_ms({v})"),
            TimestampTzMicros(v) => write!(f, "timestamp_tz_us({v})"),
            TimestampNanos(v) => write!(f, "timestamp_ns({v})"),
            TimestampTzNanos(v) => write!(f, "timestamp_tz_ns({v})"),
            Temporal { data_type, value } => {
                use novarocks_functions::temporal_value::{TemporalTextFormat, format};
                format(f, *data_type, *value, TemporalTextFormat::Cast).map_err(|_| fmt::Error)
            }
            Varchar(v) => Quoted(v).fmt(f),
            Varbinary(v) | Fixed(v) => write!(f, "0x{}", Hex(v)),
            Uuid(v) => write!(f, "0x{}", Hex(v)),
        }
    }
}

fn render_display_annotations(
    annotations: &[SqlDisplayAnnotation],
    lines: &mut ExplainRenderOutput,
) -> Result<(), SqlCompileError> {
    let mut annotations = annotations
        .iter()
        .filter(|annotation| annotation.connector_filters().is_none())
        .peekable();
    if annotations.peek().is_none() {
        return Ok(());
    }
    lines.push(format_args!("DISPLAY ANNOTATIONS"))?;
    for annotation in annotations {
        lines.push(format_args!(
            "  {}={}",
            annotation.key(),
            annotation.value()
        ))?;
    }
    Ok(())
}

const fn is_detailed(level: ExplainLevel) -> bool {
    matches!(
        level,
        ExplainLevel::Verbose | ExplainLevel::Analyze { .. } | ExplainLevel::Contract
    )
}

/// The operator tree of `VERBOSE` states what it needs from an annotation in its
/// own words.
const fn shows_annotations(level: ExplainLevel) -> bool {
    matches!(level, ExplainLevel::Analyze { .. } | ExplainLevel::Contract)
}

fn annotation_is_internal_display(key: &str) -> bool {
    matches!(
        key,
        super::estimates::ESTIMATES_KEY
            | super::estimates::REORDER_COST_KEY
            | "sql.display_name"
            | "sql.relation"
            | "sql.mv_rewritten_from"
            | "sql.split_samples"
            | "sql.system.required_columns"
            | "sql.system.key_constraint"
    )
}

struct NodeHeaderDisplay<'a> {
    context: &'a RenderContext<'a>,
    fragment_id: FragmentId,
    node: &'a PhysicalNode,
}

impl fmt::Display for NodeHeaderDisplay<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let context = self.context;
        let node = self.node;
        match &node.kind {
            NodeKind::Scan { .. } => {
                formatter.write_str("SCAN")?;
                if let Some(relation) = context.annotations.value(
                    AnnotationSubject::Node(self.fragment_id, node.id),
                    "sql.relation",
                ) {
                    write!(formatter, " {relation}")?;
                }
            }
            NodeKind::Filter { .. } => formatter.write_str("FILTER")?,
            NodeKind::Project { .. } => formatter.write_str("PROJECT")?,
            NodeKind::Aggregate {
                calls, grouping, ..
            } => write!(
                formatter,
                "HASH AGGREGATE ({})",
                aggregate_phase_label(calls, *grouping)
            )?,
            NodeKind::HashJoin {
                kind,
                distribution,
                condition,
                ..
            } => write!(
                formatter,
                "HASH JOIN ({}, {})",
                join_distribution_label(*distribution),
                join_kind_label(*kind, condition.is_null_aware())
            )?,
            NodeKind::NestLoopJoin { kind, member, .. } => write!(
                formatter,
                "NEST LOOP JOIN ({})",
                join_kind_label(*kind, member.is_some())
            )?,
            NodeKind::Sort { .. } => formatter.write_str("SORT")?,
            NodeKind::TopN { .. } => formatter.write_str("TOP-N")?,
            NodeKind::Limit {
                limit: Some(limit),
                phase: novarocks_physical_plan::LimitPhase::Partial { .. },
                ..
            } => write!(formatter, "LOCAL LIMIT (limit={limit})")?,
            NodeKind::Limit { .. } => formatter.write_str("LIMIT")?,
            NodeKind::LocalExchange(_) => formatter.write_str("LOCAL EXCHANGE")?,
            NodeKind::RowNumber(_) => formatter.write_str("ROW NUMBER")?,
            NodeKind::Window(_) => formatter.write_str("WINDOW")?,
            NodeKind::RowPattern(_) => formatter.write_str("ROW PATTERN")?,
            NodeKind::SetOp { kind, .. } => formatter.write_str(match kind {
                novarocks_physical_plan::SetOperationKind::UnionAll => "UNION ALL",
                novarocks_physical_plan::SetOperationKind::Intersect => "INTERSECT",
                novarocks_physical_plan::SetOperationKind::IntersectAll => "INTERSECT ALL",
                novarocks_physical_plan::SetOperationKind::Except => "EXCEPT",
                novarocks_physical_plan::SetOperationKind::ExceptAll => "EXCEPT ALL",
            })?,
            NodeKind::SystemRelation { .. } => {
                formatter.write_str("SYSTEM RELATION")?;
                if let Some(relation) = context.annotations.value(
                    AnnotationSubject::Node(self.fragment_id, node.id),
                    "sql.relation",
                ) {
                    write!(formatter, " {relation}")?;
                }
            }
            NodeKind::Values { .. } => formatter.write_str("VALUES")?,
            NodeKind::Repeat { .. } => formatter.write_str("REPEAT")?,

            NodeKind::GenerateSeries { .. } => formatter.write_str("GENERATE SERIES")?,
            NodeKind::TableFunction { function, .. } => write!(
                formatter,
                "TABLE FUNCTION {}",
                function_display_name(&function.function_id)
            )?,
            NodeKind::AssertOneRow(
                novarocks_physical_plan::RowCountAssertionSpec::RecursionProbe { max_depth },
            ) => write!(formatter, "RECURSION PROBE (MAX DEPTH {max_depth})")?,
            NodeKind::AssertOneRow(_) => formatter.write_str("ASSERT ONE ROW")?,
            NodeKind::ChangeEventExpand { .. } => formatter.write_str("CHANGE EVENT EXPAND")?,
            NodeKind::WriteLayoutKey { .. } => formatter.write_str("WRITE LAYOUT KEY")?,
            NodeKind::PersistentGroupingHash { .. } => {
                formatter.write_str("PERSISTENT GROUPING HASH")?
            }
            NodeKind::ContentApply(_) => formatter.write_str("CONTENT APPLY")?,
            NodeKind::PositionShard(_) => formatter.write_str("POSITION SHARD AGGREGATION")?,
            NodeKind::ExchangeSource { edge, .. } => {
                let label = context.plan.edges().get(edge).map_or("EXCHANGE", |edge| {
                    if edge.merge_keys.is_some() {
                        "MERGING-EXCHANGE"
                    } else if matches!(
                        edge.partitioning.destination,
                        novarocks_physical_plan::Distribution::Hash { .. }
                            | novarocks_physical_plan::Distribution::BucketShuffle { .. }
                    ) {
                        "HASH EXCHANGE"
                    } else {
                        "EXCHANGE"
                    }
                });
                write!(formatter, "{label} (EXCHANGE ID: {})", edge.get())?;
            }
            NodeKind::TableWriter { .. } => formatter.write_str("TABLE WRITER")?,
            NodeKind::TableFinish(_) => formatter.write_str("TABLE FINISH")?,
        }
        Ok(())
    }
}

fn node_header<'a>(
    context: &'a RenderContext<'a>,
    fragment_id: FragmentId,
    node: &'a PhysicalNode,
) -> NodeHeaderDisplay<'a> {
    NodeHeaderDisplay {
        context,
        fragment_id,
        node,
    }
}

#[cfg(test)]
mod tests;
