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

//! Operator enum for the Cascades optimizer.
//!
//! Logical operators mirror `LogicalPlanNode` node fields minus child references
//! (children are represented as `GroupId`s in `MExpr`).
//! Physical operators add physical execution decisions (distribution, agg mode).

use std::collections::HashSet;

use crate::column_id::ColumnId;
use crate::common::{
    ApplyKind, CteId, ImvVersionRef, JoinKind, OutputColumn, SqlTopNType, WindowFrame,
};
use crate::optimizer::scalar::{ColumnDisplay, ScalarId, SortKey};
use crate::optimizer::stats_input::StatsRef;
use crate::planner::payload::{MvRewriteSelection, PlanAssertOneRowNode};
use crate::planner::table::{BranchScope, TableDef};

// ---------------------------------------------------------------------------
// Physical decision enums
// ---------------------------------------------------------------------------

#[allow(dead_code)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum JoinDistribution {
    Unknown,
    Shuffle,
    Broadcast,
    Colocate,
    Singleton,
}

/// Exact physical input chosen as the hash-table build side.
///
/// This is a planner decision, not a convention that final lowering may
/// reconstruct from a join name or from child order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HashJoinBuildSide {
    Left,
    Right,
}

impl HashJoinBuildSide {
    pub(crate) const fn input_ordinal(self) -> usize {
        match self {
            Self::Left => 0,
            Self::Right => 1,
        }
    }

    pub(crate) const fn probe_ordinal(self) -> usize {
        1 - self.input_ordinal()
    }
}

pub(crate) const fn exact_hash_join_build_side(join_type: JoinKind) -> Option<HashJoinBuildSide> {
    match join_type {
        JoinKind::Cross => None,
        // Preserve outer rows on the probe side. The mirror is the same
        // probe-preserving implementation used by a left outer join.
        JoinKind::RightOuter | JoinKind::RightSemi | JoinKind::RightAnti => {
            Some(HashJoinBuildSide::Left)
        }
        JoinKind::Inner
        | JoinKind::LeftOuter
        | JoinKind::FullOuter
        | JoinKind::LeftSemi
        | JoinKind::LeftAnti
        | JoinKind::NullAwareLeftAnti
        | JoinKind::LeftMark { .. } => Some(HashJoinBuildSide::Right),
    }
}

#[allow(dead_code)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AggMode {
    Single,
    Local,
    Global,
    /// Dedup by distinct-column + merge non-DISTINCT aggregate states across
    /// instances. Used as the shuffle-receive phase of 3- and 4-phase DISTINCT
    /// aggregation.
    DistinctGlobal,
    /// Per-instance scalar rollup of DISTINCT_GLOBAL output — emits
    /// `count(x)` (update) for each DISTINCT call and merges threaded
    /// non-DISTINCT states. Only used in 4-phase (scalar DISTINCT).
    DistinctLocal,
}

#[allow(dead_code)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub(crate) enum TopNPhase {
    Partial,
    #[default]
    Final,
}

// ---------------------------------------------------------------------------
// Logical operator structs
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AggStage {
    Single,
    Local,
    Global,
}

impl AggStage {
    pub(crate) fn to_physical_mode(self) -> AggMode {
        match self {
            AggStage::Single => AggMode::Single,
            AggStage::Local => AggMode::Local,
            AggStage::Global => AggMode::Global,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ScalarProjectItem {
    pub expr: ScalarId,
    pub output_name: String,
    pub output_column_id: ColumnId,
    pub expr_display: Option<ColumnDisplay>,
}

#[derive(Clone, Debug)]
pub(crate) struct ScalarAggregateSpec {
    pub output_column_id: ColumnId,
    pub name: String,
    pub distinct: bool,
    pub source: crate::binding::AggregateArgumentSource<ScalarId, SortKey>,
}

#[derive(Clone, Debug)]
pub(crate) struct AggregateOutputLayout {
    pub group_key_columns: Vec<OutputColumn>,
    pub aggregate_columns: Vec<OutputColumn>,
}

impl AggregateOutputLayout {
    pub(crate) fn new(
        group_key_columns: Vec<OutputColumn>,
        aggregate_columns: Vec<OutputColumn>,
    ) -> Self {
        Self {
            group_key_columns,
            aggregate_columns,
        }
    }

    pub(crate) fn full_output_columns(&self) -> Vec<OutputColumn> {
        self.group_key_columns
            .iter()
            .chain(self.aggregate_columns.iter())
            .cloned()
            .collect()
    }

    pub(crate) fn contains_column_id(&self, column_id: ColumnId) -> bool {
        self.group_key_columns
            .iter()
            .chain(self.aggregate_columns.iter())
            .any(|column| column.column_id == column_id)
    }

    pub(crate) fn validate_visible_outputs(
        &self,
        output_columns: &[OutputColumn],
    ) -> Result<(), String> {
        for output in output_columns {
            if !self.contains_column_id(output.column_id) {
                return Err(format!(
                    "visible aggregate output column id {} is not in AggregateOutputLayout",
                    output.column_id.0
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn validate_aggregate_calls(
        &self,
        aggregates: &[ScalarAggregateSpec],
        state_inputs_len: usize,
    ) -> Result<(), String> {
        if self.aggregate_columns.len() != aggregates.len() || state_inputs_len != aggregates.len()
        {
            return Err(format!(
                "AggregateOutputLayout arity mismatch: group_keys={}, aggregate_columns={}, aggregates={}, state_inputs={}",
                self.group_key_columns.len(),
                self.aggregate_columns.len(),
                aggregates.len(),
                state_inputs_len
            ));
        }
        let mut seen_specs = HashSet::new();
        for aggregate in aggregates {
            if aggregate.output_column_id == ColumnId::UNSET {
                return Err(format!(
                    "ScalarAggregateSpec {} must carry output_column_id",
                    aggregate.name
                ));
            }
            if !seen_specs.insert(aggregate.output_column_id) {
                return Err(format!(
                    "duplicate ScalarAggregateSpec output_column_id {}",
                    aggregate.output_column_id.0
                ));
            }
        }

        let mut seen_layout = HashSet::new();
        for (idx, column) in self.aggregate_columns.iter().enumerate() {
            if column.column_id == ColumnId::UNSET {
                return Err(format!(
                    "AggregateOutputLayout.aggregate_columns[{idx}] must carry column_id"
                ));
            }
            if !seen_layout.insert(column.column_id) {
                return Err(format!(
                    "duplicate aggregate output column id {}",
                    column.column_id.0
                ));
            }
        }

        for (idx, aggregate) in aggregates.iter().enumerate() {
            let layout_id = self.aggregate_columns[idx].column_id;
            if aggregate.output_column_id != layout_id {
                return Err(format!(
                    "aggregate output layout mismatch at index {}: spec id {} != layout id {}",
                    idx, aggregate.output_column_id.0, layout_id.0
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ScalarWindowSpec {
    pub output_column_id: ColumnId,
    pub name: String,
    pub args: Vec<ScalarId>,
    pub distinct: bool,
    pub binding: crate::binding::SqlFunctionBinding,
    pub function_order_by: Vec<SortKey>,
    pub aggregate_binding: Option<crate::binding::SqlFunctionBinding>,
    pub partition_by: Vec<ScalarId>,
    pub order_by: Vec<SortKey>,
    pub window_frame: Option<WindowFrame>,
    pub ignore_nulls: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct ScanOp {
    pub database: String,
    pub table: TableDef,
    pub alias: Option<String>,
    pub stats_ref: Option<StatsRef>,
    pub columns: Vec<OutputColumn>,
    pub predicates: Vec<ScalarId>,
    /// Exact ordered connector output occurrences materialized by this scan.
    pub required_columns: Option<Vec<ColumnId>>,
    /// When this scan was injected by the MvRewrite rule, the source MV name
    /// (shown in EXPLAIN as `rewritten with mv: <name>`). None for all
    /// user-written scans.
    pub mv_rewritten_from: Option<MvRewriteSelection>,
}

#[derive(Clone, Debug)]
pub(crate) struct FilterOp {
    pub predicate: ScalarId,
}

#[derive(Clone, Debug)]
pub(crate) struct ProjectOp {
    pub items: Vec<ScalarProjectItem>,
    pub output_qualifier: Option<String>,
}

#[derive(Clone, Debug)]
pub(crate) struct LogicalAggregateOp {
    pub stage: AggStage,
    pub group_by: Vec<ScalarId>,
    pub aggregates: Vec<ScalarAggregateSpec>,
    pub output_layout: AggregateOutputLayout,
    pub output_columns: Vec<OutputColumn>,
    /// Per call, None reads the original rows and Some names the input state column.
    pub state_inputs: Vec<Option<ColumnId>>,
    pub is_split: bool,
}

impl LogicalAggregateOp {
    pub(crate) fn single(
        group_by: Vec<ScalarId>,
        aggregates: Vec<ScalarAggregateSpec>,
        output_layout: AggregateOutputLayout,
        output_columns: Vec<OutputColumn>,
    ) -> Self {
        let state_inputs = vec![None; aggregates.len()];
        output_layout
            .validate_aggregate_calls(&aggregates, state_inputs.len())
            .expect("LogicalAggregateOp::single aggregate layout contract");
        output_layout
            .validate_visible_outputs(&output_columns)
            .expect("LogicalAggregateOp::single visible outputs contract");
        Self {
            stage: AggStage::Single,
            group_by,
            aggregates,
            output_layout,
            output_columns,
            state_inputs,
            is_split: false,
        }
    }

    pub(crate) fn staged(
        stage: AggStage,
        group_by: Vec<ScalarId>,
        aggregates: Vec<ScalarAggregateSpec>,
        output_layout: AggregateOutputLayout,
        output_columns: Vec<OutputColumn>,
        state_inputs: Vec<Option<ColumnId>>,
        is_split: bool,
    ) -> Self {
        output_layout
            .validate_aggregate_calls(&aggregates, state_inputs.len())
            .expect("LogicalAggregateOp::staged aggregate layout contract");
        output_layout
            .validate_visible_outputs(&output_columns)
            .expect("LogicalAggregateOp::staged visible outputs contract");
        Self {
            stage,
            group_by,
            aggregates,
            output_layout,
            output_columns,
            state_inputs,
            is_split,
        }
    }

    pub(crate) fn effective_required_outputs(
        &self,
        parent_needed: &HashSet<ColumnId>,
    ) -> HashSet<ColumnId> {
        if !parent_needed.is_empty() {
            return parent_needed.clone();
        }
        let fallback = self
            .output_layout
            .group_key_columns
            .first()
            .or_else(|| self.output_layout.aggregate_columns.first())
            .unwrap_or_else(|| {
                panic!("AggregateOutputLayout must expose at least one fallback output")
            });
        let mut effective = HashSet::new();
        effective.insert(fallback.column_id);
        effective
    }
}

#[derive(Clone, Debug)]
pub(crate) struct LogicalJoinOp {
    pub naa_author: Option<crate::common::naa::NaaAuthorFacts<ScalarId>>,
    pub join_type: JoinKind,
    pub condition: Option<ScalarId>,
}

#[derive(Clone, Debug)]
pub(crate) struct SortOp {
    pub items: Vec<SortKey>,
    /// Set by `build_window_and_project` when this Sort was inserted as a
    /// precursor to a Window (PARTITION BY + ORDER BY). Empty otherwise.
    /// When non-empty, the sort can be done locally per partition after a
    /// HASH EXCHANGE keyed on these columns — no global Gather needed.
    /// Mirrors StarRocks's `TSortNode.analytic_partition_exprs`. Stored as
    /// `ScalarId` handles into `Memo.scalars`; bridge/codegen phases materialize
    /// them when they need analyzer expressions or wire-level `TExpr`s.
    pub analytic_partition_exprs: Vec<ScalarId>,
    /// Set by RankingWindowPredicatePushdown: per-partition rank cap + ranking
    /// kind. `None` ⇒ ordinary sort. See OQ-13 ranking-window design spec §4.
    pub partition_limit: Option<usize>,
    pub topn_type: Option<SqlTopNType>,
}

#[derive(Clone, Debug)]
pub(crate) struct LimitOp {
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

#[derive(Clone, Debug)]
pub(crate) struct TopNOp {
    pub items: Vec<SortKey>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
    pub phase: TopNPhase,
    pub is_split: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct WindowOp {
    pub window_exprs: Vec<ScalarWindowSpec>,
    pub output_columns: Vec<OutputColumn>,
}

#[derive(Clone, Debug)]
pub(crate) struct UnionOp {
    pub all: bool,
    pub output_columns: Vec<OutputColumn>,
    pub child_output_columns: Vec<Vec<OutputColumn>>,
}

#[derive(Clone, Debug)]
pub(crate) struct IntersectOp {
    pub output_columns: Vec<OutputColumn>,
    pub child_output_columns: Vec<Vec<OutputColumn>>,
}

#[derive(Clone, Debug)]
pub(crate) struct ExceptOp {
    pub output_columns: Vec<OutputColumn>,
    pub child_output_columns: Vec<Vec<OutputColumn>>,
}

#[derive(Clone, Debug)]
pub(crate) struct ValuesOp {
    pub rows: Vec<Vec<ScalarId>>,
    pub columns: Vec<OutputColumn>,
}

#[derive(Clone, Debug)]
pub(crate) struct GenerateSeriesOp {
    pub start: i64,
    pub end: i64,
    pub step: i64,
    pub column_name: String,
    pub alias: Option<String>,
    pub output_column_id: crate::column_id::ColumnId,
}

#[derive(Clone, Debug)]
pub(crate) struct TableFunctionOp {
    pub function_name: String,
    pub args: Vec<ScalarId>,
    pub binding: crate::binding::SqlFunctionBinding,
    pub output_columns: Vec<OutputColumn>,
    pub alias: Option<String>,
    pub is_left_join: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct RepeatOp {
    pub repeat_column_ref_list: Vec<Vec<String>>,
    pub repeat_column_ref_ids: Vec<Vec<ColumnId>>,
    pub grouping_ids: Vec<u64>,
    pub all_rollup_columns: Vec<String>,
    pub all_rollup_column_ids: Vec<ColumnId>,
    pub grouping_key_aliases: Vec<(String, String)>,
    pub grouping_fn_args: Vec<(String, Vec<String>)>,
    pub grouping_fn_arg_ids: Vec<Vec<ColumnId>>,
    pub grouping_fn_ids: Vec<(String, ColumnId)>,
}

#[derive(Clone, Debug)]
pub(crate) struct PersistentGroupingHashOp {
    pub(crate) key_columns: Box<[crate::column_id::ColumnId]>,
    pub(crate) output_columns: Vec<OutputColumn>,
    pub(crate) algorithm: novarocks_scalar_types::PartitionHashAlgorithm,
}

#[derive(Clone, Debug)]
pub(crate) struct ContentApplyOp {
    pub(crate) verify_only: bool,
    pub(crate) route_keys: Box<[u32]>,
    pub(crate) demand_keys: Box<[u32]>,
    pub(crate) output_columns: Vec<OutputColumn>,
}

#[derive(Clone, Debug)]
pub(crate) struct ChangeEventExpandOp {
    pub(crate) events: Vec<ChangeEventSpec>,
    pub(crate) output_columns: Vec<OutputColumn>,
    pub(crate) effect_column_id: ColumnId,
}

#[derive(Clone, Debug)]
pub(crate) struct ChangeEventSpec {
    pub(crate) predicate: Option<ScalarId>,
    pub(crate) effect: crate::common::change_stream::ConnectorRowMutationEffect,
    pub(crate) assignments: Vec<ChangeEventOutputExpr>,
}

#[derive(Clone, Debug)]
pub(crate) struct ChangeEventOutputExpr {
    pub(crate) write_input: Option<novarocks_scalar_types::WriteInputDeclaration>,
    pub(crate) output_column_id: ColumnId,
    pub(crate) expr: Option<ScalarId>,
}

#[derive(Clone, Debug)]
pub(crate) struct CTEAnchorOp {
    pub cte_id: CteId,
}

#[derive(Clone, Debug)]
pub(crate) struct CTEProduceOp {
    pub cte_id: CteId,
    pub output_columns: Vec<OutputColumn>,
}

#[derive(Clone, Debug)]
pub(crate) struct CTEConsumeOp {
    pub cte_id: CteId,
    pub alias: String,
    pub output_columns: Vec<OutputColumn>,
    pub producer_column_ids: Vec<ColumnId>,
}

#[allow(dead_code)]
impl CTEConsumeOp {
    pub(crate) fn validate_mapping(&self) -> Result<(), String> {
        if self.output_columns.len() != self.producer_column_ids.len() {
            return Err(format!(
                "CTEConsume output/producers arity mismatch for cte_id={}",
                self.cte_id
            ));
        }
        let mut seen = HashSet::new();
        for column in &self.output_columns {
            if !seen.insert(column.column_id) {
                return Err(format!(
                    "CTEConsume duplicate output column {} for cte_id={}",
                    column.column_id.0, self.cte_id
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn producer_column_for_consumer(
        &self,
        consumer_column_id: ColumnId,
    ) -> Option<ColumnId> {
        self.output_columns
            .iter()
            .position(|column| column.column_id == consumer_column_id)
            .and_then(|idx| self.producer_column_ids.get(idx).copied())
    }

    pub(crate) fn first_mapping_pair(&self) -> Option<(ColumnId, ColumnId)> {
        self.output_columns
            .first()
            .zip(self.producer_column_ids.first())
            .map(|(consumer, producer)| (consumer.column_id, *producer))
    }
}

#[derive(Clone, Debug)]
pub(crate) struct AssertOneRowOp(pub PlanAssertOneRowNode);

/// Apply (correlated subquery) operator. Eliminated by the SubqueryRewrite
/// stage before memo conversion; must not reach derive/cost/codegen.
///
/// `TypedExpr` fields from `LogicalApplyNode` are interned as `ScalarId`.
/// `HashSet<ColumnId>` (non-scalar, pure metadata) is kept as-is.
#[derive(Clone, Debug)]
pub(crate) struct ApplyOp {
    pub kind: ApplyKind,
    /// Interned scalar for the subquery expression.
    pub subquery_expr: ScalarId,
    pub output_column: OutputColumn,
    pub inner_output_column_id: ColumnId,
    pub correlation_column_ids: Vec<ColumnId>,
    /// Interned scalars for the correlation conjuncts.
    pub correlation_conjuncts: Vec<ScalarId>,
    /// Interned scalar for the residual predicate, if any.
    pub residual_predicate: Option<ScalarId>,
    pub need_check_max_rows: bool,
    pub use_semi_anti: bool,
    pub uncorrelated_outer_predicate_columns: HashSet<ColumnId>,
}

/// IMV delta marker operator. Eliminated during the IMV rewrite stage;
/// must not reach derive/cost/codegen.
#[derive(Clone, Debug)]
pub(crate) struct ImvDeltaOp {
    pub is_root: bool,
    pub action_column: Option<ColumnId>,
    pub branch_scope: Option<BranchScope>,
}

/// IMV version marker operator. Eliminated during the IMV rewrite stage;
/// must not reach derive/cost/codegen.
#[derive(Clone, Debug)]
pub(crate) struct ImvVersionOp {
    pub version_ref: ImvVersionRef,
}

// ---------------------------------------------------------------------------
// Physical operator structs
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub(crate) struct PhysicalHashJoinOp {
    pub join_type: JoinKind,
    pub condition:
        novarocks_physical_plan::HashJoinCondition<Vec<PhysicalHashJoinEqCondition>, ScalarId>,
    pub build_side: HashJoinBuildSide,
    pub distribution: JoinDistribution,
}

/// The original comparison authorizes derivation before any private input
/// projections replace its operands. These facts stay in the planner.
#[derive(Clone, Copy, Debug)]
pub(crate) struct HashJoinKeyFacts {
    pub private_left: Option<ColumnId>,
    pub private_right: Option<ColumnId>,
    pub runtime_filter_eligible: bool,
}

impl HashJoinKeyFacts {
    pub(crate) fn new(runtime_filter_eligible: bool) -> Self {
        Self {
            private_left: None,
            private_right: None,
            runtime_filter_eligible,
        }
    }

    pub(crate) fn has_private_columns(self) -> bool {
        self.private_left.is_some() || self.private_right.is_some()
    }

    pub(crate) fn private_columns(self) -> impl Iterator<Item = ColumnId> {
        [self.private_left, self.private_right]
            .into_iter()
            .flatten()
    }
}

#[derive(Clone, Debug)]
pub(crate) struct PhysicalHashJoinEqCondition {
    pub facts: HashJoinKeyFacts,
    pub left: ScalarId,
    pub right: ScalarId,
    pub null_safe: bool,
    pub match_relation: novarocks_scalar_types::JoinKeyMatch,
}

#[derive(Clone, Debug)]
pub(crate) struct PhysicalNestLoopJoinOp {
    pub join_type: JoinKind,
    pub condition: Option<ScalarId>,
}

#[derive(Clone, Debug)]
pub(crate) struct PhysicalHashAggregateOp {
    pub mode: AggMode,
    pub group_by: Vec<ScalarId>,
    pub aggregates: Vec<ScalarAggregateSpec>,
    pub output_layout: AggregateOutputLayout,
    pub output_columns: Vec<OutputColumn>,
    /// Per-aggregate merge flag. `true` → this phase applies the aggregate's
    /// merge function over an intermediate state slot from the child; `false`
    /// → this phase applies the update function over raw args from the child
    /// scope. Length must equal `aggregates.len()`.
    /// Per call, None reads the original rows and Some names the input state column.
    pub state_inputs: Vec<Option<ColumnId>>,
}

/// Distribution enforcer node.
#[derive(Clone, Debug)]
pub(crate) struct PhysicalDistributionOp {
    pub spec: super::property::DistributionSpec,
}

// ---------------------------------------------------------------------------
// Operator enum
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub(crate) enum Operator {
    // Logical operators
    LogicalScan(ScanOp),
    LogicalFilter(FilterOp),
    LogicalProject(ProjectOp),
    LogicalAggregate(LogicalAggregateOp),
    LogicalJoin(LogicalJoinOp),
    LogicalSort(SortOp),
    LogicalLimit(LimitOp),
    LogicalTopN(TopNOp),
    LogicalWindow(WindowOp),
    LogicalUnion(UnionOp),
    LogicalIntersect(IntersectOp),
    LogicalExcept(ExceptOp),
    LogicalValues(ValuesOp),
    LogicalSystemTable(crate::planner::system_relation::PlanSystemTableNode),
    LogicalGenerateSeries(GenerateSeriesOp),
    LogicalTableFunction(TableFunctionOp),
    LogicalRepeat(RepeatOp),
    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    LogicalChangeEventExpand(ChangeEventExpandOp),
    LogicalContentApply(ContentApplyOp),
    LogicalPersistentGroupingHash(PersistentGroupingHashOp),
    LogicalCTEAnchor(CTEAnchorOp),
    LogicalCTEProduce(CTEProduceOp),
    LogicalCTEConsume(CTEConsumeOp),
    LogicalAssertOneRow(AssertOneRowOp),
    /// Apply (correlated subquery). Eliminated by SubqueryRewrite before memo.
    LogicalApply(ApplyOp),
    /// IMV delta marker. Eliminated by the IMV rewrite stage before memo.
    LogicalImvDelta(ImvDeltaOp),
    /// IMV version marker. Eliminated by the IMV rewrite stage before memo.
    LogicalImvVersion(ImvVersionOp),

    // Physical operators
    PhysicalScan(ScanOp),
    PhysicalFilter(FilterOp),
    PhysicalProject(ProjectOp),
    PhysicalHashJoin(PhysicalHashJoinOp),
    PhysicalNestLoopJoin(PhysicalNestLoopJoinOp),
    PhysicalHashAggregate(PhysicalHashAggregateOp),
    PhysicalSort(SortOp),
    PhysicalLimit(LimitOp),
    PhysicalTopN(TopNOp),
    PhysicalWindow(WindowOp),
    PhysicalDistribution(PhysicalDistributionOp),
    PhysicalCTEAnchor(CTEAnchorOp),
    PhysicalCTEProduce(CTEProduceOp),
    PhysicalCTEConsume(CTEConsumeOp),
    PhysicalRepeat(RepeatOp),
    PhysicalChangeEventExpand(ChangeEventExpandOp),
    PhysicalContentApply(ContentApplyOp),
    PhysicalPersistentGroupingHash(PersistentGroupingHashOp),
    PhysicalUnion(UnionOp),
    PhysicalIntersect(IntersectOp),
    PhysicalExcept(ExceptOp),
    PhysicalValues(ValuesOp),
    PhysicalSystemTable(crate::planner::system_relation::PlanSystemTableNode),
    PhysicalGenerateSeries(GenerateSeriesOp),
    PhysicalTableFunction(TableFunctionOp),
    PhysicalAssertOneRow(AssertOneRowOp),
}

impl Operator {
    pub(crate) fn is_logical(&self) -> bool {
        matches!(
            self,
            Operator::LogicalScan(_)
                | Operator::LogicalFilter(_)
                | Operator::LogicalProject(_)
                | Operator::LogicalAggregate(_)
                | Operator::LogicalJoin(_)
                | Operator::LogicalSort(_)
                | Operator::LogicalLimit(_)
                | Operator::LogicalTopN(_)
                | Operator::LogicalWindow(_)
                | Operator::LogicalUnion(_)
                | Operator::LogicalIntersect(_)
                | Operator::LogicalExcept(_)
                | Operator::LogicalValues(_)
                | Operator::LogicalSystemTable(_)
                | Operator::LogicalGenerateSeries(_)
                | Operator::LogicalTableFunction(_)
                | Operator::LogicalRepeat(_)
                | Operator::LogicalChangeEventExpand(_)
                | Operator::LogicalContentApply(_)
                | Operator::LogicalPersistentGroupingHash(_)
                | Operator::LogicalCTEAnchor(_)
                | Operator::LogicalCTEProduce(_)
                | Operator::LogicalCTEConsume(_)
                | Operator::LogicalAssertOneRow(_)
                | Operator::LogicalApply(_)
                | Operator::LogicalImvDelta(_)
                | Operator::LogicalImvVersion(_)
        )
    }

    pub(crate) fn is_physical(&self) -> bool {
        !self.is_logical()
    }
}

#[cfg(test)]
mod aggregate_stage_tests {
    use super::*;
    use crate::analysis::{OutputColumn, TypedExpr};
    use crate::column_id::ColumnId;
    use crate::optimizer::scalar::ScalarArena;

    use crate::planner::optimizer_bridge::scalar::intern_typed;

    #[test]
    fn hash_join_build_side_is_a_closed_planner_decision() {
        for kind in [
            JoinKind::RightOuter,
            JoinKind::RightSemi,
            JoinKind::RightAnti,
        ] {
            assert_eq!(
                exact_hash_join_build_side(kind),
                Some(HashJoinBuildSide::Left)
            );
        }
        for kind in [
            JoinKind::Inner,
            JoinKind::LeftOuter,
            JoinKind::FullOuter,
            JoinKind::LeftSemi,
            JoinKind::LeftAnti,
            JoinKind::NullAwareLeftAnti,
        ] {
            assert_eq!(
                exact_hash_join_build_side(kind),
                Some(HashJoinBuildSide::Right)
            );
        }
        assert_eq!(exact_hash_join_build_side(JoinKind::Cross), None);
    }

    fn output_column(id: u32, name: &str) -> OutputColumn {
        OutputColumn {
            column_id: ColumnId::new_for_test(id),
            name: name.to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Int64,
                false,
            ),

            is_internal: false,
        }
    }

    fn col_ref(id: u32, name: &str) -> TypedExpr {
        TypedExpr {
            kind: crate::analysis::ExprKind::ColumnRef {
                column_id: ColumnId::new_for_test(id),
                qualifier: Some("t".to_string()),
                column: name.to_string(),
            },
            value_type: novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Int64,
                false,
            ),
        }
    }

    fn scalar_col_ref(arena: &mut ScalarArena, id: u32, name: &str) -> ScalarId {
        intern_typed(
            arena,
            &col_ref(id, name),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap()
    }

    fn count_call(arena: &mut ScalarArena) -> ScalarAggregateSpec {
        ScalarAggregateSpec {
            output_column_id: ColumnId::new_for_test(3),
            name: "count".to_string(),
            distinct: false,
            source: crate::binding::AggregateArgumentSource::uncertified(
                vec![scalar_col_ref(arena, 2, "v")],
                vec![],
                crate::functions::test_resolved_aggregate(
                    "count",
                    &[arrow::datatypes::DataType::Int64],
                    false,
                ),
            ),
        }
    }

    fn aggregate_spec(id: u32, name: &str) -> ScalarAggregateSpec {
        ScalarAggregateSpec {
            output_column_id: ColumnId::new_for_test(id),
            name: name.to_string(),
            distinct: false,
            source: crate::binding::AggregateArgumentSource::uncertified(
                vec![],
                vec![],
                crate::functions::test_resolved_aggregate(
                    name,
                    if name == "count" {
                        &[]
                    } else {
                        &[arrow::datatypes::DataType::Int64]
                    },
                    false,
                ),
            ),
        }
    }

    #[test]
    fn single_constructor_sets_unsplit_single_metadata() {
        let mut arena = ScalarArena::new();
        let group_by = vec![scalar_col_ref(&mut arena, 1, "k")];
        let aggregates = vec![count_call(&mut arena)];
        let output_columns = vec![output_column(1, "k"), output_column(3, "count(v)")];
        let output_layout = AggregateOutputLayout::new(
            output_columns
                .iter()
                .take(group_by.len())
                .cloned()
                .collect(),
            output_columns
                .iter()
                .skip(group_by.len())
                .cloned()
                .collect(),
        );
        let op = LogicalAggregateOp::single(group_by, aggregates, output_layout, output_columns);
        assert_eq!(op.stage, AggStage::Single);
        assert_eq!(op.stage.to_physical_mode(), AggMode::Single);
        assert_eq!(op.state_inputs, vec![None]);
        assert!(!op.is_split);
    }

    #[test]
    fn staged_constructor_preserves_state_inputs_and_split_marker() {
        assert_eq!(AggStage::Local.to_physical_mode(), AggMode::Local);

        let mut arena = ScalarArena::new();
        let group_by = vec![scalar_col_ref(&mut arena, 1, "k")];
        let aggregates = vec![count_call(&mut arena)];
        let output_columns = vec![output_column(1, "k"), output_column(3, "count(v)")];
        let output_layout = AggregateOutputLayout::new(
            output_columns
                .iter()
                .take(group_by.len())
                .cloned()
                .collect(),
            output_columns
                .iter()
                .skip(group_by.len())
                .cloned()
                .collect(),
        );
        let op = LogicalAggregateOp::staged(
            AggStage::Global,
            group_by,
            aggregates,
            output_layout,
            output_columns,
            vec![Some(ColumnId(3))],
            true,
        );
        assert_eq!(op.stage, AggStage::Global);
        assert_eq!(op.stage.to_physical_mode(), AggMode::Global);
        assert_eq!(op.state_inputs, vec![Some(ColumnId(3))]);
        assert!(op.is_split);
    }

    #[test]
    fn aggregate_output_layout_rejects_duplicate_spec_output_id() {
        let layout = AggregateOutputLayout::new(
            vec![],
            vec![output_column(11, "sum_a"), output_column(12, "count_b")],
        );

        let err = layout
            .validate_aggregate_calls(&[aggregate_spec(11, "sum"), aggregate_spec(11, "count")], 2)
            .unwrap_err();

        assert_eq!(err, "duplicate ScalarAggregateSpec output_column_id 11");
    }

    #[test]
    fn aggregate_output_layout_rejects_unset_layout_output_id() {
        let mut output = output_column(11, "sum_a");
        output.column_id = ColumnId::UNSET;
        let layout = AggregateOutputLayout::new(vec![], vec![output]);

        let err = layout
            .validate_aggregate_calls(&[aggregate_spec(11, "sum")], 1)
            .unwrap_err();

        assert_eq!(
            err,
            "AggregateOutputLayout.aggregate_columns[0] must carry column_id"
        );
    }

    #[test]
    fn aggregate_output_layout_rejects_duplicate_layout_output_id() {
        let layout = AggregateOutputLayout::new(
            vec![],
            vec![
                output_column(11, "sum_a"),
                output_column(11, "sum_a_duplicate"),
            ],
        );

        let err = layout
            .validate_aggregate_calls(&[aggregate_spec(11, "sum"), aggregate_spec(12, "count")], 2)
            .unwrap_err();

        assert_eq!(err, "duplicate aggregate output column id 11");
    }

    #[test]
    fn aggregate_output_layout_rejects_positional_mismatch() {
        let layout = AggregateOutputLayout::new(
            vec![],
            vec![output_column(12, "count_b"), output_column(11, "sum_a")],
        );

        let err = layout
            .validate_aggregate_calls(&[aggregate_spec(11, "sum"), aggregate_spec(12, "count")], 2)
            .unwrap_err();

        assert_eq!(
            err,
            "aggregate output layout mismatch at index 0: spec id 11 != layout id 12"
        );
    }
}
