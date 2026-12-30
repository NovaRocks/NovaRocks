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

    pub(crate) const fn planned(self) -> crate::planner::physical::PhysicalHashJoinBuildSide {
        match self {
            Self::Left => crate::planner::physical::PhysicalHashJoinBuildSide::Left,
            Self::Right => crate::planner::physical::PhysicalHashJoinBuildSide::Right,
        }
    }

    pub(crate) const fn physical(self) -> novarocks_physical_plan::JoinSide {
        match self {
            Self::Left => novarocks_physical_plan::JoinSide::Left,
            Self::Right => novarocks_physical_plan::JoinSide::Right,
        }
    }
}

/// The build side every hash join offers first. It wins equal costs and any
/// choice made without a grounded size.
pub(crate) const fn default_hash_join_build_side(join_type: JoinKind) -> Option<HashJoinBuildSide> {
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

/// The other build side a hash join of this kind can also run with: the side
/// whose rows it returns. The commuted form of an inner join already offers
/// both, a full join returns both, and the NULL-aware kinds need every build
/// row in one place to judge a miss.
pub(crate) const fn preserved_hash_join_build_side(
    join_type: JoinKind,
) -> Option<HashJoinBuildSide> {
    match join_type {
        JoinKind::LeftOuter | JoinKind::LeftSemi | JoinKind::LeftAnti => {
            Some(HashJoinBuildSide::Left)
        }
        JoinKind::RightOuter | JoinKind::RightSemi | JoinKind::RightAnti => {
            Some(HashJoinBuildSide::Right)
        }
        JoinKind::Inner
        | JoinKind::Cross
        | JoinKind::FullOuter
        | JoinKind::NullAwareLeftAnti
        | JoinKind::LeftMark { .. } => None,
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
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub(crate) enum TopNPhase {
    Partial,
    /// A local candidate reduction, independent of a paired partial/final.
    /// These bindings feed predicates that must observe the original rows.
    Local {
        required: super::property::ColumnIdSet,
    },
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

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ScalarProjectItem {
    pub expr: ScalarId,
    pub output_name: String,
    pub output_column_id: ColumnId,
    pub expr_display: Option<ColumnDisplay>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ScalarAggregateSpec {
    pub output_column_id: ColumnId,
    pub name: String,
    pub distinct: bool,
    pub source: crate::binding::AggregateArgumentSource<ScalarId, SortKey>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct AggregateOutputLayout {
    pub group_key_columns: Vec<OutputColumn>,
    pub aggregate_columns: Vec<OutputColumn>,
    /// The groups that exist even without input rows, one per empty grouping
    /// set. Each has a value for every key: NULL, or the constant that Repeat
    /// writes for that set.
    pub empty_groups: Vec<Vec<Option<i64>>>,
    /// Keys that have one value per combination of the other keys. Without a
    /// reader such a key can be dropped.
    pub determined_keys: Vec<ColumnId>,
}

impl AggregateOutputLayout {
    pub(crate) fn new(
        group_key_columns: Vec<OutputColumn>,
        aggregate_columns: Vec<OutputColumn>,
    ) -> Self {
        Self {
            group_key_columns,
            aggregate_columns,
            empty_groups: Vec::new(),
            determined_keys: Vec::new(),
        }
    }

    pub(crate) fn with_empty_groups(mut self, empty_groups: Vec<Vec<Option<i64>>>) -> Self {
        self.empty_groups = empty_groups;
        self
    }

    pub(crate) fn with_determined_keys(mut self, determined_keys: Vec<ColumnId>) -> Self {
        self.determined_keys = determined_keys;
        self
    }

    /// Whether the key with output `key` stays when a parent reads `needed`.
    pub(crate) fn keeps_key(&self, key: ColumnId, needed: &HashSet<ColumnId>) -> bool {
        needed.contains(&key) || !self.determined_keys.contains(&key)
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

#[derive(Clone, Debug, PartialEq)]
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
    pub window_frame: Option<WindowFrame<ScalarId>>,
    pub ignore_nulls: bool,
}

impl ScalarWindowSpec {
    /// Includes lambda captures, ordering and frame dependencies, not just
    /// the arguments submitted for overload selection.
    pub(crate) fn input_roots(&self) -> impl Iterator<Item = ScalarId> + '_ {
        self.args
            .iter()
            .chain(&self.partition_by)
            .chain(
                self.order_by
                    .iter()
                    .chain(&self.function_order_by)
                    .map(|key| &key.expr),
            )
            .chain(self.window_frame.iter().flat_map(WindowFrame::inputs))
            .copied()
    }
}

#[derive(Clone, Debug, PartialEq)]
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

impl ScanOp {
    pub(crate) fn output_columns(&self) -> Result<Vec<OutputColumn>, String> {
        let Some(required_columns) = &self.required_columns else {
            return Ok(self.columns.clone());
        };
        let mut output = Vec::with_capacity(required_columns.len());
        for (ordinal, required) in required_columns.iter().enumerate() {
            let mut matches = self
                .columns
                .iter()
                .filter(|column| column.column_id == *required);
            let column = matches.next().ok_or_else(|| {
            format!(
                "optimizer extraction scan required-column occurrence {ordinal} ColumnId({}) has no exact source occurrence",
                required.0
            )
        })?;
            if matches.next().is_some() {
                return Err(format!(
                    "optimizer extraction scan required-column occurrence {ordinal} ColumnId({}) is ambiguous",
                    required.0
                ));
            }
            output.push(column.clone());
        }
        Ok(output)
    }
}
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct FilterOp {
    pub predicate: ScalarId,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ProjectOp {
    pub items: Vec<ScalarProjectItem>,
    pub output_qualifier: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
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

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct LogicalJoinOp {
    /// Ordered legal occurrences after pruning. None inherits the complete
    /// layout for this join kind. Some([]) still produces one row per match.
    pub output_columns: Option<std::sync::Arc<[OutputColumn]>>,
    pub naa_author: Option<crate::common::naa::NaaAuthorFacts<ScalarId>>,
    pub join_type: JoinKind,
    pub condition: Option<ScalarId>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SortOp {
    pub items: Vec<SortKey>,
    /// A partitioned precursor carries the exact original partition
    /// through pruning and ranking selection. Only a bounded ranking
    /// enters the Memo. Ordinary ordering is planned on the winner.
    pub analytic_partition_exprs: Vec<ScalarId>,
    /// The ranking rule sets the per-partition cap and kind together.
    pub partition_limit: Option<usize>,
    pub topn_type: Option<SqlTopNType>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct LimitOp {
    pub requires_order: bool,
    pub limit: Option<i64>,
    pub with_ties: bool,
    pub offset: Option<i64>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct TopNOp {
    pub items: Vec<SortKey>,
    pub limit: Option<i64>,
    /// Rows equal to the last kept row under `items` are kept as well.
    pub with_ties: bool,
    pub offset: Option<i64>,
    pub phase: TopNPhase,
    pub is_split: bool,
}

impl TopNOp {
    pub(crate) fn can_push(&self) -> bool {
        !self.is_split && !matches!(self.phase, TopNPhase::Partial)
    }

    pub(crate) fn required_inputs(&self) -> super::property::ColumnIdSet {
        match &self.phase {
            TopNPhase::Local { required } => required.clone(),
            _ => Default::default(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct WindowOp {
    pub planning: crate::planner::payload::WindowPlanning,
    /// The immediate Sort was introduced for this group, not reused
    /// from an independently ordered input.
    pub owns_sort: bool,
    pub window_exprs: Vec<ScalarWindowSpec>,
    pub output_columns: Vec<OutputColumn>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct RowPatternOp {
    pub spec: crate::common::RowPatternSpec<ScalarId, SortKey>,
    /// Input columns of the first matched row, then the measures.
    pub output_columns: Vec<OutputColumn>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct UnionOp {
    pub all: bool,
    pub output_columns: Vec<OutputColumn>,
    pub child_output_columns: Vec<Vec<OutputColumn>>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct IntersectOp {
    pub all: bool,
    pub output_columns: Vec<OutputColumn>,
    pub child_output_columns: Vec<Vec<OutputColumn>>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ExceptOp {
    pub all: bool,
    pub output_columns: Vec<OutputColumn>,
    pub child_output_columns: Vec<Vec<OutputColumn>>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ValuesOp {
    pub rows: Vec<Vec<ScalarId>>,
    pub columns: Vec<OutputColumn>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct GenerateSeriesOp {
    pub start: i64,
    pub end: i64,
    pub step: i64,
    pub column_name: String,
    pub alias: Option<String>,
    pub output_column_id: crate::column_id::ColumnId,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct TableFunctionOp {
    pub function_name: String,
    pub args: Vec<ScalarId>,
    pub binding: crate::binding::SqlFunctionBinding,
    pub output_columns: Vec<OutputColumn>,
    pub alias: Option<String>,
    pub ordinality: Option<ColumnId>,
    pub is_left_join: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct RepeatOp {
    pub repeat_column_ref_list: Vec<Vec<String>>,
    pub repeat_column_ref_ids: Vec<Vec<ColumnId>>,
    pub all_rollup_columns: Vec<String>,
    pub all_rollup_column_ids: Vec<ColumnId>,
    pub grouping_key_aliases: Vec<(String, String)>,
    pub grouping_fn_args: Vec<(String, Vec<String>)>,
    pub grouping_fn_arg_ids: Vec<Vec<ColumnId>>,
    pub grouping_fn_ids: Vec<(String, ColumnId)>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct PersistentGroupingHashOp {
    pub(crate) key_columns: Box<[crate::column_id::ColumnId]>,
    pub(crate) output_columns: Vec<OutputColumn>,
    pub(crate) algorithm: novarocks_scalar_types::PartitionHashAlgorithm,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ContentApplyOp {
    pub(crate) verify_only: bool,
    pub(crate) route_keys: Box<[u32]>,
    pub(crate) demand_keys: Box<[u32]>,
    pub(crate) output_columns: Vec<OutputColumn>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ChangeEventExpandOp {
    pub(crate) old_row_selection: Option<usize>,
    pub(crate) events: Vec<ChangeEventSpec>,
    pub(crate) output_columns: Vec<OutputColumn>,
    pub(crate) effect_column_id: ColumnId,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ChangeEventSpec {
    pub(crate) predicate: Option<ScalarId>,
    pub(crate) effect: crate::common::change_stream::ConnectorRowMutationEffect,
    pub(crate) assignments: Vec<ChangeEventOutputExpr>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ChangeEventOutputExpr {
    pub(crate) write_input: Option<novarocks_scalar_types::WriteInputDeclaration>,
    pub(crate) output_column_id: ColumnId,
    pub(crate) expr: Option<ScalarId>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct CTEAnchorOp {
    pub cte_id: CteId,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct CTEProduceOp {
    pub cte_id: CteId,
    pub output_columns: Vec<OutputColumn>,
}

#[derive(Clone, Debug, PartialEq)]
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

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct AssertOneRowOp(pub PlanAssertOneRowNode);

/// Apply (correlated subquery) operator. Eliminated by the SubqueryRewrite
/// stage before memo conversion; must not reach derive/cost/codegen.
///
/// `TypedExpr` fields from `LogicalApplyNode` are interned as `ScalarId`.
/// `HashSet<ColumnId>` (non-scalar, pure metadata) is kept as-is.
#[derive(Clone, Debug, PartialEq)]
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
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ImvDeltaOp {
    pub is_root: bool,
    pub action_column: Option<ColumnId>,
    pub branch_scope: Option<BranchScope>,
}

/// IMV version marker operator. Eliminated during the IMV rewrite stage;
/// must not reach derive/cost/codegen.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ImvVersionOp {
    pub version_ref: ImvVersionRef,
}

// ---------------------------------------------------------------------------
// Physical operator structs
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct PhysicalHashJoinOp {
    pub join_type: JoinKind,
    pub condition:
        novarocks_physical_plan::HashJoinCondition<Vec<PhysicalHashJoinEqCondition>, ScalarId>,
    pub build_side: HashJoinBuildSide,
    pub distribution: JoinDistribution,
}

/// The original comparison authorizes derivation before any private input
/// projections replace its operands. These facts stay in the planner.
#[derive(Clone, Copy, Debug, PartialEq)]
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

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct PhysicalHashJoinEqCondition {
    pub facts: HashJoinKeyFacts,
    pub left: ScalarId,
    pub right: ScalarId,
    pub null_safe: bool,
    pub match_relation: novarocks_scalar_types::JoinKeyMatch,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct PhysicalNestLoopJoinOp {
    pub join_type: JoinKind,
    pub condition: Option<ScalarId>,
}

#[derive(Clone, Debug, PartialEq)]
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
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct PhysicalDistributionOp {
    pub spec: super::property::DistributionSpec,
}

// ---------------------------------------------------------------------------
// Operator enum
// ---------------------------------------------------------------------------

/// Equality is structural and decides whether a memo group already holds an
/// expression. It compares every field except the per-construction receipts
/// described on [`AggregateArgumentSource`]; scalars compare by interned id.
///
/// [`AggregateArgumentSource`]: crate::binding::AggregateArgumentSource
#[derive(Clone, Debug, PartialEq)]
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
    LogicalRowPattern(RowPatternOp),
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
    PhysicalRowPattern(RowPatternOp),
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
                | Operator::LogicalRowPattern(_)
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
mod tests;
