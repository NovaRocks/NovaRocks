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

//! Flat, checked local-program graph. Every edge names a prior node, so neither
//! construction nor Drop recursively owns the plan tree.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::Arc;

use crate::SlotId;
use arrow_schema::{DataType, FieldRef};
use novarocks_connector_api::ConnectorReadProgramRecipe;
use novarocks_connector_types::{
    ConnectorMutationContributionGroupId, ConnectorRowMutationEffect, WriteTargetOrdinal,
};
use novarocks_functions::ResolvedAggregateSignature;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl, RowPattern,
    RowPatternFold, RowPatternLabel, RowPatternOutput, RowPatternRead, RowPatternSkip,
};

use crate::{
    BindingRequirement, BindingRequirements, CompileProfile, DiagnosticSourceNodeId,
    LayoutCompileError, ProgramNodeId, ProgramRootRef, ScanSourceKind, SinkCompileError,
    StaticFilterConsumer, StaticFilterProducer, StaticLayout, StaticSinkProgram, StaticValues,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RowAssertion {
    /// A scalar subquery permits at most one row and owns a distinct SQL error.
    ScalarSubquery,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProgramAssertionApplicability {
    AllRows,
    WhenTrue(SlotId),
}

#[derive(Clone, Debug)]
pub enum AssertRowsMode {
    Global {
        desired_num_rows: Option<usize>,
        assertion: RowAssertion,
        subquery_string: Option<Arc<str>>,
    },
    RecursionProbe {
        max_depth: std::num::NonZeroU32,
    },
    PerKeyAtMostOne {
        applicability: ProgramAssertionApplicability,
        declared_violation: Option<novarocks_failure_types::FailureReason>,
        key_slots: Vec<SlotId>,
        key_labels: Vec<Arc<str>>,
        message_prefix: Arc<str>,
    },
}

#[derive(Clone, Debug)]
pub struct ProjectExpressionSlot {
    pub slot_id: SlotId,
    pub field: FieldRef,
    /// The complete immutable expression purpose; Field is only its label/encoding.
    pub binding: novarocks_scalar_types::TypedValueBinding,
    /// The finite creator responsibility for the independently shared Field.
    pub storage: novarocks_scalar_types::ValueTypeStorageLifetime,
    pub unique_id: Option<i32>,
}

/// Only complete immutable purpose facts can inhabit this shared source.
/// The collection's own creation storage does not retain a whole program.
#[derive(Clone, Debug)]
pub struct ProjectExpressionSlots(Option<Arc<ProjectExpressionSlotBacking>>);
#[derive(Debug)]
struct ProjectExpressionSlotBacking {
    slots: Box<[ProjectExpressionSlot]>,
    storage: novarocks_scalar_types::ValueTypeStorageLifetime,
}
impl ProjectExpressionSlots {
    pub fn storage_allocation_layout() -> Result<
        std::alloc::Layout,
        novarocks_scalar_types::owned_resources::layout::LayoutResourceError,
    > {
        novarocks_scalar_types::owned_resources::layout::arc_layout(std::alloc::Layout::new::<
            ProjectExpressionSlotBacking,
        >())
    }
    /// The caller created this Box through its original creator. No owned
    /// unguarded collection is returned, and refusal precedes the Arc header.
    pub fn try_from_boxed_observed<
        E: From<novarocks_scalar_types::owned_resources::layout::LayoutResourceError>,
    >(
        slots: Box<[ProjectExpressionSlot]>,
        storage: novarocks_scalar_types::ValueTypeStorageLifetime,
        mut request: impl FnMut(std::alloc::Layout) -> Result<(), E>,
    ) -> Result<Self, E> {
        if slots.is_empty() {
            return Ok(Self(None));
        }
        request(Self::storage_allocation_layout()?)?;
        Ok(Self(Some(Arc::new(ProjectExpressionSlotBacking {
            slots,
            storage,
        }))))
    }
    pub fn storage_lifetime(&self) -> novarocks_scalar_types::ValueTypeStorageLifetime {
        self.0.as_ref().map_or_else(
            novarocks_scalar_types::ValueTypeStorageLifetime::pure,
            |source| source.storage.clone(),
        )
    }
}
impl std::ops::Deref for ProjectExpressionSlots {
    type Target = [ProjectExpressionSlot];
    fn deref(&self) -> &Self::Target {
        self.0.as_ref().map_or(&[], |source| source.slots.as_ref())
    }
}

#[derive(Clone, Debug)]
pub struct ChangeEventOutputExpr {
    pub write_input: Option<novarocks_scalar_types::WriteInputDeclaration>,
    pub output_slot_id: SlotId,
    pub expr: Option<ProgramRootRef>,
}

#[derive(Clone, Debug)]
pub struct ChangeEventSpec {
    pub predicate: Option<ProgramRootRef>,
    pub effect: ConnectorRowMutationEffect,
    pub assignments: Vec<ChangeEventOutputExpr>,
}

#[derive(Clone, Debug)]
pub struct FilterConsumerAtExpr {
    pub expr_id: ProgramRootRef,
    pub consumer: StaticFilterConsumer,
}

/// An admitted consumer of exactly one key of its owning hash join.
#[derive(Clone, Debug)]
pub struct FilterConsumerAtJoinKey {
    pub expr_id: ProgramRootRef,
    pub key_ordinal: usize,
    pub consumer: StaticFilterConsumer,
}

#[derive(Clone, Debug)]
pub struct FilterProducerAtExpr {
    pub expr_id: ProgramRootRef,
    pub key_ordinal: usize,
    pub producer: StaticFilterProducer,
}

#[derive(Clone, Debug)]
pub struct StaticAggregateTypeSignature {
    pub intermediate_type: Option<DataType>,
    pub output_type: Option<DataType>,
    pub input_arg_type: Option<DataType>,
}

#[derive(Clone, Debug, Default)]
pub struct StaticAggregateOrder {
    pub is_asc_order: Vec<bool>,
    pub nulls_first: Vec<bool>,
    pub is_distinct: bool,
}

#[derive(Clone, Debug)]
pub struct StaticAggregateCall {
    pub callbacks: Vec<ProgramRootRef>,
    pub filter_root: Option<ProgramRootRef>,
    pub frozen: Option<Arc<crate::FrozenAggregateSelection>>,
    pub state_interpretation: Option<novarocks_scalar_types::AggregateStateInterpretation>,
    pub name: Arc<str>,
    pub inputs: Vec<ProgramRootRef>,
    pub input_is_intermediate: bool,
    pub types: Option<StaticAggregateTypeSignature>,
    pub order: StaticAggregateOrder,
    pub resolved: Option<ResolvedAggregateSignature>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StreamingPreaggregationMode {
    Auto,
    ForceStreaming,
    ForcePreaggregation,
    LimitedMem,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JoinType {
    Inner,
    LeftOuter,
    RightOuter,
    FullOuter,
    LeftSemi,
    RightSemi,
    LeftAnti,
    RightAnti,
    NullAwareLeftAnti,
    LeftMark,
}

impl JoinType {
    /// Whether a probe row without a match leaves no trace in the output, so
    /// that a filter on the probe keys may drop it first. The right kinds
    /// return build rows and read the probe only for matches.
    pub const fn drops_unmatched_probe_rows(self) -> bool {
        match self {
            Self::Inner | Self::LeftSemi | Self::RightOuter | Self::RightSemi | Self::RightAnti => {
                true
            }
            Self::LeftOuter
            | Self::FullOuter
            | Self::LeftAnti
            | Self::NullAwareLeftAnti
            | Self::LeftMark => false,
        }
    }
}

/// Source of one hash join result slot after orienting the inputs.
/// Ordinals address the original input layouts. Output slots are independent
/// and multiple occurrences may read the same source.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JoinOutputSource {
    Probe(usize),
    Build(usize),
    Mark,
}

/// One typed key pair. Its equality mode belongs to this pair, so a parallel
/// NULL-mode or build/probe vector cannot disagree with its arity.
#[derive(Clone, Debug, PartialEq)]
pub struct ProgramJoinKey {
    pub probe: ProgramRootRef,
    pub build: ProgramRootRef,
    pub null_safe: bool,
    pub match_relation: novarocks_scalar_types::JoinKeyMatch,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ProgramNestLoopMember {
    pub probe: ProgramRootRef,
    pub build: ProgramRootRef,
    pub member_relation: novarocks_scalar_types::KeyRelation,
}

/// The admitted local condition. Value equality and scope equality retain
/// independent ordered key domains. Eligibility remains the original root,
/// rather than a predicate reconstructed from the keys.
#[derive(Clone, Debug, PartialEq)]
pub enum ProgramJoinCondition {
    Ordinary {
        keys: Vec<ProgramJoinKey>,
        residual_predicate: Option<ProgramRootRef>,
    },
    NullAwareEqual {
        member_relation: novarocks_scalar_types::KeyRelation,
        value_equal_keys: Vec<ProgramJoinKey>,
        scope_keys: Vec<ProgramJoinKey>,
        eligibility: Option<ProgramRootRef>,
    },
}

impl ProgramJoinCondition {
    /// Keys named by the original join/RF ordinal, never flattened with scope.
    pub fn keys(&self) -> &[ProgramJoinKey] {
        match self {
            Self::Ordinary { keys, .. } => keys,
            Self::NullAwareEqual {
                value_equal_keys, ..
            } => value_equal_keys,
        }
    }
    pub fn scope_keys(&self) -> &[ProgramJoinKey] {
        match self {
            Self::Ordinary { .. } => &[],
            Self::NullAwareEqual { scope_keys, .. } => scope_keys,
        }
    }
    pub fn residual_predicate(&self) -> Option<ProgramRootRef> {
        match self {
            Self::Ordinary {
                residual_predicate, ..
            } => *residual_predicate,
            Self::NullAwareEqual { eligibility, .. } => *eligibility,
        }
    }
    pub fn is_null_aware(&self) -> bool {
        matches!(self, Self::NullAwareEqual { .. })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JoinDistributionMode {
    /// One local instance shares its immutable build across all probe drivers.
    SharedBuild,
    /// A distinct local co-partitioned layout, not an index partition count.
    PartitionedBuild,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NestedLoopJoinType {
    Inner,
    Cross,
    LeftOuter,
    RightOuter,
    FullOuter,
    LeftSemi,
    LeftAnti,
    NullAwareLeftAnti,
    LeftMark,
}

pub use novarocks_scalar_types::WindowFrameUnits as WindowType;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WindowOffset {
    Count(ProgramRootRef),
    Range {
        boundary: ProgramRootRef,
        comparison_key: ProgramRootRef,
        ascending: bool,
        nulls_first: bool,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WindowBoundary {
    CurrentRow,
    Preceding(WindowOffset),
    Following(WindowOffset),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WindowFrame {
    pub start: Option<WindowBoundary>,
    pub end: Option<WindowBoundary>,
    pub window_type: WindowType,
    pub exclusion: novarocks_scalar_types::WindowFrameExclusion,
}

impl WindowFrame {
    pub fn offsets(&self) -> impl Iterator<Item = WindowOffset> {
        [self.start, self.end]
            .into_iter()
            .filter_map(|bound| match bound {
                Some(WindowBoundary::Preceding(offset) | WindowBoundary::Following(offset)) => {
                    Some(offset)
                }
                _ => None,
            })
    }
    pub fn roots(&self) -> impl Iterator<Item = ProgramRootRef> {
        self.offsets()
            .flat_map(|offset| match offset {
                WindowOffset::Count(root) => [Some(root), None],
                WindowOffset::Range {
                    boundary,
                    comparison_key,
                    ..
                } => [Some(boundary), Some(comparison_key)],
            })
            .flatten()
    }
    pub fn shape(&self) -> novarocks_scalar_types::WindowFrame<()> {
        use novarocks_scalar_types::WindowBound;
        let bound = |b| match b {
            WindowBoundary::CurrentRow => WindowBound::CurrentRow,
            WindowBoundary::Preceding(_) => WindowBound::Preceding(()),
            WindowBoundary::Following(_) => WindowBound::Following(()),
        };
        novarocks_scalar_types::WindowFrame {
            units: self.window_type,
            exclusion: self.exclusion,
            start: self
                .start
                .map(bound)
                .unwrap_or(WindowBound::UnboundedPreceding),
            end: self
                .end
                .map(bound)
                .unwrap_or(WindowBound::UnboundedFollowing),
        }
    }
}

#[derive(Clone, Debug)]
pub enum WindowFunctionKind {
    RowNumber,
    Rank,
    DenseRank,
    CumeDist,
    PercentRank,
    Ntile,
    FirstValue,
    FirstValueRewrite,
    LastValue,
    Lead,
    Lag,
    SessionNumber,
    Count,
    Sum,
    Avg,
    Min,
    Max,
    BitmapUnion,
    BitmapUnionCount,
    MaxBy,
    MinBy,
    VarianceSamp,
    StddevSamp,
    BoolOr,
    CovarPop,
    CovarSamp,
    Corr,
    ArrayAgg {
        is_distinct: bool,
        is_asc_order: Vec<bool>,
        nulls_first: Vec<bool>,
    },
    ApproxTopK,
    /// Compiled programs only: the call is exactly the prepared window kernel
    /// attached at its `ProgramCallSite::Window`. The compiler never derives a
    /// legacy kind from a function name, and the legacy runtime refuses it.
    Prepared {
        aggregate_order: Option<StaticAggregateOrder>,
    },
}
impl WindowFunctionKind {
    /// Whether IGNORE NULLS can be a fact of this call kind.
    pub const fn admits_ignore_nulls(&self) -> bool {
        matches!(
            self,
            Self::FirstValue
                | Self::FirstValueRewrite
                | Self::LastValue
                | Self::Lead
                | Self::Lag
                | Self::Prepared { .. }
        )
    }
}

/// One window call with its own frame and NULL treatment: calls of one
/// Analytic node share only partition and order keys. A legacy call copies
/// its node's frame, where `None` is the legacy absence of a frame. A
/// `Prepared` call always carries the explicit frame its compiler froze.
#[derive(Clone, Debug)]
pub struct StaticWindowFunction {
    pub callbacks: Vec<ProgramRootRef>,
    pub frozen_aggregate: Option<Arc<crate::FrozenAggregateSelection>>,
    pub kind: WindowFunctionKind,
    pub args: Vec<ProgramRootRef>,
    pub function_order_by: Vec<ProgramRootRef>,
    pub state_interpretation: Option<novarocks_scalar_types::AggregateStateInterpretation>,
    pub return_type: DataType,
    pub aggregate_binding: Option<(Arc<str>, ResolvedAggregateSignature)>,
    pub frame: Option<WindowFrame>,
    pub ignore_nulls: bool,
}

/// Row pattern recognition over one ordered, colocated input. The output is
/// the whole input row followed by the measure reads and the calls of measures.
#[derive(Clone, Debug)]
pub struct LocalRowPattern {
    pub partition_by: Box<[SlotId]>,
    pub order_by: Box<[StreamOrderingKey]>,
    pub labels: Box<[Box<str>]>,
    pub pattern: RowPattern,
    pub skip: RowPatternSkip,
    pub output: RowPatternOutput,
    /// The complete input of the calls, one slot per read of a matched row.
    pub rows_layout: StaticLayout,
    pub rows: Box<[RowPatternRead<SlotId, SlotId>]>,
    /// The complete input of the conditions, one slot per read and then one
    /// per call of a condition.
    pub reads_layout: StaticLayout,
    pub reads: Box<[RowPatternRead<SlotId, SlotId>]>,
    pub definitions: Box<[(RowPatternLabel, ProgramRootRef)]>,
    pub measures: Box<[RowPatternRead<SlotId, SlotId>]>,
    pub calls: Box<[LocalRowPatternCall]>,
}

/// One aggregate over rows of a match.
#[derive(Clone, Debug)]
pub struct LocalRowPatternCall {
    pub call: StaticAggregateCall,
    pub fold: RowPatternFold,
    pub output: SlotId,
}

impl LocalRowPattern {
    /// The output slots of the calls of the conditions, or of the measures.
    fn call_outputs(&self, of_conditions: bool) -> impl Iterator<Item = SlotId> + '_ {
        self.calls
            .iter()
            .filter(move |call| call.fold.extent.is_condition() == of_conditions)
            .map(|call| call.output)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AnalyticOutputColumn {
    InputSlotId(SlotId),
    Window(usize),
}

#[derive(Clone, Debug)]
pub struct WriterPartialAggregateCall {
    pub frozen: Option<Arc<crate::FrozenAggregateSelection>>,
    pub input_slot_id: SlotId,
    pub function_name: Arc<str>,
    pub resolved: ResolvedAggregateSignature,
    pub intermediate_slot_id: SlotId,
}

#[derive(Clone, Debug)]
pub struct WriterFinalAggregateCall {
    pub frozen: Option<Arc<crate::FrozenAggregateSelection>>,
    pub function_name: Arc<str>,
    pub resolved: ResolvedAggregateSignature,
    pub intermediate_input_slot_id: SlotId,
    pub final_output_slot_id: SlotId,
}

#[derive(Clone, Debug)]
pub struct WriterStatisticsTarget {
    pub write_target_ordinal: u32,
    pub final_output_slots: Vec<SlotId>,
}

#[derive(Clone, Debug)]
pub struct WriterStatisticsPlan {
    pub grouping_input_slot_id: SlotId,
    pub grouping_output_slot_id: SlotId,
    pub targets: Vec<WriterStatisticsTarget>,
}

#[derive(Clone, Debug)]
pub struct WriterFinalAggregatePlan {
    pub prepared: Option<crate::PreparedWriterAggregateCalls>,
    pub calls: Vec<WriterFinalAggregateCall>,
    pub statistics: Option<WriterStatisticsPlan>,
}

#[derive(Clone, Debug)]
pub struct AggregateTopNFilter {
    pub group_key_expr: ProgramRootRef,
    pub group_key_ordinal: usize,
    pub limit: NonZeroU32,
    pub producer: StaticFilterProducer,
}

#[derive(Clone, Debug)]
pub struct StaticWriterProjection {
    /// One independent storage declaration per projected input occurrence.
    pub storage_types: Vec<Option<novarocks_scalar_types::FunctionValueType>>,
    /// Roots address the same compiled unit table as every other node field.
    pub expressions: Vec<ProgramRootRef>,
    pub layout: StaticLayout,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PartitionRank {
    /// Keep the first K rows; ties follow arrival order.
    RowNumber,
    /// Keep every row whose SQL RANK is at most K, including boundary ties.
    Rank,
    /// Keep the first K distinct peer groups, including every tied row.
    DenseRank,
}

#[derive(Clone, Debug)]
pub enum LocalExchangeAction {
    Gather,
    HashToLanes(Vec<SlotId>),
    BatchesToLanes,
    MergeLanes {
        keys: Vec<StreamOrderingKey>,
        limit: Option<NonZeroUsize>,
    },
}

/// The original bound window function and SQL partition expressions survive
/// specialization. The optional bound applies independently to each full key.
#[derive(Clone, Debug)]
pub struct LocalRowNumber {
    pub partition_exprs: Vec<SortExpression>,
    pub function: StaticWindowFunction,
    pub output_columns: Vec<AnalyticOutputColumn>,
    pub limit: Option<std::num::NonZeroU64>,
}

/// Closed local ordering operations. Only row-count TopN carries an offset.
#[derive(Clone, Debug)]
pub enum LocalSortMode {
    Full,
    /// The complete order of each lane on its own.
    Lanes,
    Partitioned {
        known_prefix: usize,
        partition_by: Vec<SortExpression>,
    },
    RowsTopN {
        limit: usize,
        offset: usize,
        /// Rows equal to the last kept row are kept as well.
        with_ties: bool,
        /// The bound applies to each lane instead of to one gathered stream.
        per_lane: bool,
    },
    PartitionTopN {
        partition_by: Vec<SortExpression>,
        limit: NonZeroUsize,
        rank: PartitionRank,
    },
}

impl LocalSortMode {
    pub fn partition_by(&self) -> &[SortExpression] {
        match self {
            Self::Partitioned { partition_by, .. } | Self::PartitionTopN { partition_by, .. } => {
                partition_by
            }
            Self::Full | Self::Lanes | Self::RowsTopN { .. } => &[],
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct SortExpression {
    pub expr: ProgramRootRef,
    pub asc: bool,
    pub nulls_first: bool,
}

/// The rows covered by one LIMIT counter.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LimitScope {
    /// One counter consuming the merged stream directly, without a gather.
    OrderedFinal,
    /// All rows of the input, gathered to one driver.
    WholeInput,
    /// One Task's input, counted across all drivers of this node.
    PerInstance,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SetOpKind {
    Intersect,
    IntersectAll,
    Except,
    ExceptAll,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TableFunctionOutputSlot {
    Ordinality,
    Outer { slot: SlotId },
    Result { index: usize },
}

/// Slots of the keys, every read list and the output around the input row.
fn validate_row_pattern(
    input: &StaticLayout,
    spec: &LocalRowPattern,
    node: &ProgramNode,
    work: &mut ProgramWork<'_>,
) -> Result<(), ProgramCompileError> {
    let keys = spec
        .partition_by
        .iter()
        .copied()
        .chain(spec.order_by.iter().map(|key| key.slot));
    let reads = || spec.rows.iter().chain(&spec.reads).chain(&spec.measures);
    let sources = reads().filter_map(|read| read.source.input());
    for slot in keys.chain(sources) {
        work.step()?;
        if input.value_binding(slot).is_none() {
            return Err(LocalProgramError::LayoutMismatch.into());
        }
    }
    let outputs = |reads: &[RowPatternRead<SlotId, SlotId>]| -> Vec<SlotId> {
        reads.iter().map(|read| read.output).collect()
    };
    let mut conditions = outputs(&spec.reads);
    conditions.extend(spec.call_outputs(true));
    let mut measures = input.slots().to_vec();
    measures.extend(outputs(&spec.measures));
    measures.extend(spec.call_outputs(false));
    let ports = [
        (&spec.rows_layout, outputs(&spec.rows)),
        (&spec.reads_layout, conditions),
        (&node.output_layout, measures),
    ];
    for (layout, slots) in ports {
        if layout.slots() != slots {
            return Err(LocalProgramError::LayoutMismatch.into());
        }
        work.step()?;
    }
    let known = |label: &RowPatternLabel| label.index() < spec.labels.len();
    let folded = |call: &LocalRowPatternCall| {
        !call.call.name.is_empty()
            && !call.call.input_is_intermediate
            && call.call.filter_root.is_none()
            && call.fold.labels.iter().all(known)
    };
    if !spec.pattern.labels().all(|label| known(&label))
        || !spec.skip.labels().iter().all(known)
        || !spec.definitions.iter().all(|(label, _)| known(label))
        || !reads().all(|read| read.navigation.labels.iter().all(known))
        || !spec.calls.iter().all(folded)
    {
        return Err(LocalProgramError::InvalidNodeShape.into());
    }
    Ok(())
}

/// Every execution node has a closed static representation. Task-owned inputs,
/// exchange receivers, writer handles, and filter sessions are requirements.
#[derive(Clone, Debug)]
pub struct ProgramWriteLayoutEffects {
    pub slot: SlotId,
    pub accepted: Arc<[novarocks_connector_types::ConnectorRowMutationEffect]>,
}

#[derive(Clone, Debug)]
pub struct ProgramPositionShardInput {
    pub input: ProgramNodeId,
    pub file: SlotId,
    pub position: SlotId,
    pub spec_id: SlotId,
    pub partition: SlotId,
}

#[derive(Clone, Copy, Debug)]
pub struct ProgramContentApplyTarget {
    pub file: SlotId,
    pub position: SlotId,
    pub spec_id: SlotId,
    pub partition: SlotId,
}

#[derive(Clone, Debug)]
pub struct ProgramContentApply {
    pub verify_only: bool,
    pub weighted_input: ProgramNodeId,
    pub target_input: ProgramNodeId,
    pub weighted_content: Box<[SlotId]>,
    pub target_content: Box<[SlotId]>,
    pub route_keys: Box<[u32]>,
    pub weight: SlotId,
    pub target: ProgramContentApplyTarget,
    pub demand_filters: Box<[(usize, crate::StaticFilterProducer)]>,
    /// The ordered DeleteVerification layout, independent of the data port.
    pub summary_slots: [SlotId; 4],
}

#[derive(Clone, Debug)]
#[allow(
    clippy::large_enum_variant,
    reason = "Both join kinds keep their three layouts in the fallibly reserved node array without extra per-join allocations"
)]
pub enum ProgramNodeKind {
    AssertNumRows {
        input: ProgramNodeId,
        mode: AssertRowsMode,
    },
    Values {
        values: StaticValues,
    },
    SystemRelation {
        batches: crate::StaticBatchSequence,
    },
    /// Original integer-series computation over the subordinate bounds Values.
    GenerateSeries {
        input: ProgramNodeId,
        parameter_slots: Arc<[SlotId]>,
    },
    Project {
        input: ProgramNodeId,
        is_subordinate: bool,
        /// Check runtime identity input domains at the final result boundary.
        validate_final_result_input: bool,
        exprs: Vec<ProgramRootRef>,
        expr_slot_ids: Vec<SlotId>,
        expr_slot_schemas: Option<ProjectExpressionSlots>,
        output_indices: Option<Vec<usize>>,
    },

    Filter {
        input: ProgramNodeId,
        predicates: Box<[ProgramRootRef]>,
    },
    Repeat {
        input: ProgramNodeId,
        null_slot_ids: Vec<Vec<SlotId>>,
        grouping_slot_ids: Vec<SlotId>,
        grouping_list: Vec<Vec<i64>>,
        repeat_times: usize,
    },
    ChangeEventExpand {
        input: ProgramNodeId,
        events: Vec<ChangeEventSpec>,
        output_slot_ids: Vec<SlotId>,
        effect_slot_id: SlotId,
    },
    WriteLayoutKey {
        input: ProgramNodeId,
        key_inputs: Box<[SlotId]>,
        output_key: SlotId,
        recipe: novarocks_connector_api::ConnectorWriteLayoutRecipe,
        branch: usize,
        effects: Option<ProgramWriteLayoutEffects>,
    },
    PersistentGroupingHash {
        input: ProgramNodeId,
        keys: Box<[SlotId]>,
        algorithm: novarocks_scalar_types::PartitionHashAlgorithm,
    },
    PositionShard {
        group: ConnectorMutationContributionGroupId,
        inputs: Box<[ProgramPositionShardInput]>,
        /// File, spec, partition, author driver, high32, container, index, count, bitmap.
        output_slots: [SlotId; 9],
    },
    ContentApply(ProgramContentApply),
    UnionAll {
        inputs: Vec<ProgramNodeId>,
    },
    Limit {
        input: ProgramNodeId,
        limit: Option<usize>,
        offset: usize,
        scope: LimitScope,
    },
    Scan {
        source: ProgramScanSource,
        runtime_filters: crate::ScanFilterConsumers,
        residuals: Vec<ProgramRootRef>,
        limit: Option<usize>,
    },
    ExchangeSource {
        runtime_filters: crate::ScanFilterConsumers,
        hash_partition_exprs: Vec<ProgramRootRef>,
    },
    Aggregate {
        input: ProgramNodeId,
        group_by: Vec<ProgramRootRef>,
        functions: Vec<StaticAggregateCall>,
        need_finalize: bool,
        input_is_intermediate: bool,
        topn_filters: crate::AggregateTopNFilters,
        streaming_preaggregation_mode: Option<StreamingPreaggregationMode>,
    },
    /// A complete-key budget over intermediate state contributions.
    GroupedTopN {
        input: ProgramNodeId,
        group_by: Vec<ProgramRootRef>,
        order_by: Vec<SortExpression>,
        rank_group_ordinals: Vec<usize>,
        limit: usize,
        comparator: novarocks_scalar_types::OrderedComparisonAlgorithm,
        functions: Vec<StaticAggregateCall>,
    },
    Join {
        left: ProgramNodeId,
        right: ProgramNodeId,
        join_type: JoinType,
        distribution_mode: JoinDistributionMode,
        left_layout: StaticLayout,
        right_layout: StaticLayout,
        join_scope_layout: StaticLayout,
        output_sources: Arc<[JoinOutputSource]>,
        condition: ProgramJoinCondition,
        runtime_filters: Vec<FilterProducerAtExpr>,
        runtime_filter_consumers: Vec<FilterConsumerAtJoinKey>,
        runtime_filter_build_presence: Option<StaticFilterProducer>,
    },
    NestedLoopJoin {
        left: ProgramNodeId,
        right: ProgramNodeId,
        join_type: NestedLoopJoinType,
        member: Option<ProgramNestLoopMember>,
        join_conjunct: Option<ProgramRootRef>,
        left_layout: StaticLayout,
        right_layout: StaticLayout,
        join_scope_layout: StaticLayout,
    },
    LocalExchange {
        input: ProgramNodeId,
        action: LocalExchangeAction,
    },
    RowNumber {
        input: ProgramNodeId,
        spec: Box<LocalRowNumber>,
    },
    Analytic {
        input: ProgramNodeId,
        partition_exprs: Vec<SortExpression>,
        order_by_exprs: Vec<SortExpression>,
        functions: Vec<StaticWindowFunction>,
        output_columns: Vec<AnalyticOutputColumn>,
    },
    RowPattern {
        input: ProgramNodeId,
        spec: Box<LocalRowPattern>,
    },
    RuntimeFilterConsumer {
        input: ProgramNodeId,
        bindings: Vec<FilterConsumerAtExpr>,
    },
    TableWriter {
        input: ProgramNodeId,
        target: WriteTargetOrdinal,
        projection: StaticWriterProjection,
        writer_multiplex_layout: StaticLayout,
        partial_aggregates: Vec<WriterPartialAggregateCall>,
        partial_preparation: Option<crate::PreparedWriterAggregateCalls>,
    },
    TableFinish {
        count_mode: novarocks_result_types::FinishCountMode,
        input_roles: novarocks_result_types::FinishInputs,
        summary_layouts: novarocks_result_types::PerKind<Box<StaticLayout>>,
        inputs: Vec<ProgramNodeId>,
        expected_targets: Vec<WriteTargetOrdinal>,
        writer_multiplex_layout: StaticLayout,
        root_result_layout: StaticLayout,
        final_aggregates: WriterFinalAggregatePlan,
    },
    Sort {
        input: ProgramNodeId,
        order_by: Vec<SortExpression>,
        mode: LocalSortMode,
    },
    TableFunction {
        input: ProgramNodeId,
        function_name: Arc<str>,
        param_slots: Vec<SlotId>,
        outer_slots: Vec<SlotId>,
        fn_result_slots: Vec<SlotId>,
        fn_result_required: bool,
        is_left_join: bool,
        param_types: Vec<DataType>,
        ret_types: Vec<DataType>,
        output_slot_sources: Vec<TableFunctionOutputSlot>,
    },
    SetOp {
        kind: SetOpKind,
        inputs: Vec<ProgramNodeId>,
    },
}

pub(crate) struct WindowParts<'a> {
    pub partition_exprs: &'a [SortExpression],
    pub order_by_exprs: &'a [SortExpression],
    pub functions: &'a [StaticWindowFunction],
    pub output_columns: &'a [AnalyticOutputColumn],
}

impl ProgramNodeKind {
    pub(crate) fn window_parts(&self) -> WindowParts<'_> {
        match self {
            Self::Analytic {
                partition_exprs,
                order_by_exprs,
                functions,
                output_columns,
                ..
            } => WindowParts {
                partition_exprs,
                order_by_exprs,
                functions,
                output_columns,
            },
            Self::RowNumber { spec, .. } => WindowParts {
                partition_exprs: &spec.partition_exprs,
                order_by_exprs: &[],
                functions: std::slice::from_ref(&spec.function),
                output_columns: &spec.output_columns,
            },
            _ => unreachable!("a window variant was matched"),
        }
    }

    pub const fn summary_authorship(&self) -> Option<crate::SummaryKind> {
        match self {
            Self::ContentApply(_) => Some(crate::SummaryKind::DeleteVerification),
            _ => None,
        }
    }

    /// The unary pipeline steps built iteratively by Execution.
    pub const fn linear_pipeline_input(&self) -> Option<ProgramNodeId> {
        match self {
            Self::Project { input, .. } | Self::Aggregate { input, .. } => Some(*input),
            _ => None,
        }
    }

    fn try_for_each_child<E>(
        &self,
        mut visit: impl FnMut(ProgramNodeId) -> Result<(), E>,
    ) -> Result<(), E> {
        match self {
            Self::Values { .. }
            | Self::SystemRelation { .. }
            | Self::Scan { .. }
            | Self::ExchangeSource { .. } => {}
            Self::AssertNumRows { input, .. }
            | Self::Project { input, .. }
            | Self::Filter { input, .. }
            | Self::Repeat { input, .. }
            | Self::ChangeEventExpand { input, .. }
            | Self::WriteLayoutKey { input, .. }
            | Self::PersistentGroupingHash { input, .. }
            | Self::Limit { input, .. }
            | Self::Sort { input, .. }
            | Self::TableFunction { input, .. }
            | Self::GenerateSeries { input, .. }
            | Self::Aggregate { input, .. }
            | Self::GroupedTopN { input, .. }
            | Self::RowNumber { input, .. }
            | Self::LocalExchange { input, .. }
            | Self::Analytic { input, .. }
            | Self::RowPattern { input, .. }
            | Self::RuntimeFilterConsumer { input, .. }
            | Self::TableWriter { input, .. } => visit(*input)?,
            Self::UnionAll { inputs }
            | Self::SetOp { inputs, .. }
            | Self::TableFinish { inputs, .. } => {
                for child in inputs {
                    visit(*child)?;
                }
            }
            Self::PositionShard { inputs, .. } => {
                for input in inputs {
                    visit(input.input)?;
                }
            }
            Self::ContentApply(spec) => {
                visit(spec.weighted_input)?;
                visit(spec.target_input)?;
            }
            Self::Join { left, right, .. } | Self::NestedLoopJoin { left, right, .. } => {
                visit(*left)?;
                visit(*right)?;
            }
        }
        Ok(())
    }
    // None observes a real container/constant/assignment inspection that emits
    // no expression edge; wide empty containers still perform bounded work.
    pub(crate) fn try_for_each_expression<E>(
        &self,
        mut visit: impl FnMut(
            Option<ProgramRootRef>,
            novarocks_scalar_types::EvaluationDemand,
        ) -> Result<(), E>,
    ) -> Result<(), E> {
        use novarocks_scalar_types::EvaluationDemand::{TruthOnly, Value};
        match self {
            Self::SystemRelation { .. }
            | Self::AssertNumRows { .. }
            | Self::Repeat { .. }
            | Self::UnionAll { .. }
            | Self::Limit { .. }
            | Self::TableFunction { .. }
            | Self::GenerateSeries { .. }
            | Self::SetOp { .. } => {}
            Self::Values { values } => {
                for cell in values.dynamic_cells() {
                    visit(Some(cell.definition), Value)?;
                }
            }
            Self::TableWriter { projection, .. } => {
                for root in &projection.expressions {
                    visit(Some(*root), Value)?;
                }
            }
            Self::Project { exprs, .. } => {
                for id in exprs {
                    visit(Some(*id), Value)?;
                }
            }

            Self::Filter { predicates, .. } => {
                for predicate in predicates {
                    visit(Some(*predicate), TruthOnly)?;
                }
            }
            Self::Scan {
                runtime_filters,
                residuals,
                ..
            } => {
                for id in residuals {
                    visit(Some(*id), TruthOnly)?;
                }
                for binding in runtime_filters {
                    visit(Some(binding.expr_id), Value)?;
                }
            }
            Self::ExchangeSource {
                runtime_filters,
                hash_partition_exprs,
                ..
            } => {
                for id in hash_partition_exprs {
                    visit(Some(*id), Value)?;
                }
                for binding in runtime_filters {
                    visit(Some(binding.expr_id), Value)?;
                }
            }
            Self::Aggregate {
                group_by,
                functions,
                topn_filters,
                ..
            } => {
                for id in group_by {
                    visit(Some(*id), Value)?;
                }
                for function in functions {
                    visit(None, Value)?;
                    for id in &function.inputs {
                        visit(Some(*id), Value)?;
                    }
                }
                for filter in topn_filters {
                    visit(Some(filter.group_key_expr), Value)?;
                }
            }
            Self::GroupedTopN {
                group_by,
                order_by,
                functions,
                ..
            } => {
                for id in group_by {
                    visit(Some(*id), Value)?;
                }
                for key in order_by {
                    visit(Some(key.expr), Value)?;
                }
                for function in functions {
                    visit(None, Value)?;
                    for id in &function.inputs {
                        visit(Some(*id), Value)?;
                    }
                }
            }
            Self::Join {
                condition,
                runtime_filters,
                runtime_filter_consumers,
                ..
            } => {
                for keys in [condition.keys(), condition.scope_keys()] {
                    for key in keys {
                        visit(Some(key.probe), Value)?;
                    }
                    for key in keys {
                        visit(Some(key.build), Value)?;
                    }
                }
                if let Some(id) = condition.residual_predicate() {
                    visit(Some(id), TruthOnly)?;
                }
                for filter in runtime_filter_consumers {
                    visit(Some(filter.expr_id), Value)?;
                }
                for filter in runtime_filters {
                    visit(Some(filter.expr_id), Value)?;
                }
            }
            Self::NestedLoopJoin {
                member,
                join_conjunct,
                ..
            } => {
                if let Some(member) = member {
                    visit(Some(member.probe), Value)?;
                    visit(Some(member.build), Value)?;
                }
                if let Some(id) = join_conjunct {
                    visit(Some(*id), TruthOnly)?;
                }
            }
            Self::LocalExchange { .. } => {}
            Self::Analytic { .. } | Self::RowNumber { .. } => {
                let WindowParts {
                    partition_exprs,
                    order_by_exprs,
                    functions,
                    ..
                } = self.window_parts();
                for key in partition_exprs.iter().chain(order_by_exprs) {
                    visit(Some(key.expr), Value)?;
                }
                for function in functions {
                    visit(None, Value)?;
                    for id in function
                        .args
                        .iter()
                        .chain(&function.function_order_by)
                        .copied()
                        .chain(function.frame.iter().flat_map(WindowFrame::roots))
                    {
                        visit(Some(id), Value)?;
                    }
                }
            }
            Self::RowPattern { spec, .. } => {
                for call in &spec.calls {
                    for id in &call.call.inputs {
                        visit(Some(*id), Value)?;
                    }
                }
                for (_, condition) in &spec.definitions {
                    visit(Some(*condition), TruthOnly)?;
                }
            }
            Self::RuntimeFilterConsumer { bindings, .. } => {
                for binding in bindings {
                    visit(Some(binding.expr_id), Value)?;
                }
            }
            Self::TableFinish { .. } => {}
            Self::ChangeEventExpand { events, .. } => {
                for event in events {
                    visit(None, Value)?;
                    if let Some(id) = event.predicate {
                        visit(Some(id), TruthOnly)?;
                    }
                    for assignment in &event.assignments {
                        visit(assignment.expr, Value)?;
                    }
                }
            }
            Self::PositionShard { .. }
            | Self::ContentApply(_)
            | Self::WriteLayoutKey { .. }
            | Self::PersistentGroupingHash { .. } => {}
            Self::Sort { order_by, mode, .. } => {
                for sort in order_by.iter().chain(mode.partition_by()) {
                    visit(Some(sort.expr), Value)?;
                }
            }
        }
        Ok(())
    }
}

/// Each scan shares the complete connector-compiled recipe.
pub type ProgramScanSource = Arc<ConnectorReadProgramRecipe>;

/// Physical properties in the output port's local slot namespace. Hash keys
/// preserve their routing order, independently of the actual ordered prefix.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ProgramStream {
    pub single: bool,
    pub hash_slots: Vec<SlotId>,
    pub ordering: Vec<StreamOrderingKey>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StreamOrderingKey {
    pub slot: SlotId,
    pub ascending: bool,
    pub nulls_first: bool,
}

#[derive(Clone, Debug)]
pub struct ProgramNode {
    stream: ProgramStream,
    id: ProgramNodeId,
    physical_sources: Arc<[DiagnosticSourceNodeId]>,
    kind: ProgramNodeKind,
    output_layout: StaticLayout,
}

impl ProgramNode {
    pub fn with_stream(mut self, stream: ProgramStream) -> Self {
        self.stream = stream;
        self
    }
    pub fn stream(&self) -> &ProgramStream {
        &self.stream
    }

    /// Exact local binding identity and diagnostic physical sources occupy
    /// separate namespaces.
    pub fn new_local(
        id: ProgramNodeId,
        sources: Vec<DiagnosticSourceNodeId>,
        kind: ProgramNodeKind,
        output_layout: StaticLayout,
    ) -> Self {
        Self {
            id,
            physical_sources: Arc::from(sources),
            stream: ProgramStream::default(),
            kind,
            output_layout,
        }
    }
    pub const fn local_id(&self) -> ProgramNodeId {
        self.id
    }
    pub fn physical_sources(&self) -> &[DiagnosticSourceNodeId] {
        &self.physical_sources
    }

    pub const fn kind(&self) -> &ProgramNodeKind {
        &self.kind
    }

    pub const fn output_layout(&self) -> &StaticLayout {
        &self.output_layout
    }
}

#[derive(Clone, Debug)]
pub struct LocalProgramGraph {
    nodes: Arc<[ProgramNode]>,
    root: ProgramNodeId,
    profile: CompileProfile,
    requirements: BindingRequirements,
    sink: Option<StaticSinkProgram>,
    summaries: Arc<[crate::StaticSummaryBranch]>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LocalProgramError {
    Empty,
    InvalidRoot,
    InvalidChild,
    UnreachableNode,
    InvalidExpression,
    InvalidNodeShape,
    LayoutMismatch,
    InvalidRequirement,
    InvalidSink,
    /// A Root result contract cannot take its slots from the root layout.
    ResultSlots,
    UnsupportedKernelAbi,
    Layout(crate::LayoutError),
    Sink(crate::StaticSinkError),
}

impl fmt::Display for LocalProgramError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "invalid local program: {self:?}")
    }
}

impl std::error::Error for LocalProgramError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Layout(source) => Some(source),
            Self::Sink(source) => Some(source),
            _ => None,
        }
    }
}

/// A graph compilation failure preserves the original request-control cause.
/// No control capability or allocation grant enters the completed graph.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProgramCompileError {
    Program(LocalProgramError),
    Control(CompileControlError),
}
impl From<LocalProgramError> for ProgramCompileError {
    fn from(error: LocalProgramError) -> Self {
        Self::Program(error)
    }
}
impl From<crate::StaticSinkError> for ProgramCompileError {
    fn from(error: crate::StaticSinkError) -> Self {
        Self::Program(LocalProgramError::Sink(error))
    }
}
impl From<CompileControlError> for ProgramCompileError {
    fn from(error: CompileControlError) -> Self {
        Self::Control(error)
    }
}
impl fmt::Display for ProgramCompileError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Program(error) => error.fmt(formatter),
            Self::Control(error) => error.fmt(formatter),
        }
    }
}
impl std::error::Error for ProgramCompileError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Program(error) => Some(error),
            Self::Control(error) => Some(error),
        }
    }
}
/// How the graph obtains its Root result slots.
#[derive(Clone, Copy)]
enum ResultSlots {
    /// The caller composed a sink whose contract already names its slots.
    Verify,
    /// The contract is bound here, from the actual root layout.
    Bind,
}

/// One graph and the exact expression units its roots, sink and inputs were
/// bound against. Neither half can be replaced, so the final program consumes
/// this pair without binding it again.
#[derive(Debug)]
pub struct BoundProgramGraph {
    graph: LocalProgramGraph,
    units: Vec<Arc<novarocks_expression::CompiledExprSet>>,
}

impl BoundProgramGraph {
    /// Construct the graph over `units` and keep both together. A Root result
    /// contract takes its slots from the actual root layout here.
    pub fn try_new_for_compile(
        nodes: Vec<ProgramNode>,
        root: ProgramNodeId,
        units: Vec<Arc<novarocks_expression::CompiledExprSet>>,
        profile: CompileProfile,
        requirements: BindingRequirements,
        sink: StaticSinkProgram,
        summaries: Vec<crate::StaticSummaryBranch>,
        control: &dyn PureCompileControl,
    ) -> Result<Self, ProgramCompileError> {
        let graph = LocalProgramGraph::try_new_observed(
            nodes,
            root,
            &units,
            profile,
            requirements,
            Some(sink),
            summaries,
            ResultSlots::Bind,
            control,
        )?;
        Ok(Self { graph, units })
    }

    /// Bind an independently supplied graph and unit table to each other.
    pub(crate) fn try_pair(
        graph: LocalProgramGraph,
        units: Vec<Arc<novarocks_expression::CompiledExprSet>>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self, crate::LocalProgramCompileError> {
        use crate::LocalProgramCompileError as Error;
        let sink = graph.sink().ok_or(Error::MissingSink)?;
        for node in graph.nodes() {
            node.kind().try_for_each_expression(|reference, demand| {
                work.step()?;
                if reference.is_some_and(|r| {
                    crate::unit_refs::root_type(&units, r).is_none()
                        || !crate::unit_refs::root_has_demand(&units, r, demand)
                }) {
                    return Err(Error::InvalidExpression);
                }
                Ok(())
            })?;
        }
        sink.validate_core::<Error>(&units, &mut || work.step().map_err(Error::Control))?;
        crate::unit_inputs::validate(
            graph.nodes(),
            graph.root(),
            graph.sink(),
            &units,
            || work.step().map_err(Error::Control),
            || Error::InvalidExpression,
        )?;
        Ok(Self { graph, units })
    }

    pub(crate) fn into_parts(
        self,
    ) -> (
        LocalProgramGraph,
        Vec<Arc<novarocks_expression::CompiledExprSet>>,
    ) {
        (self.graph, self.units)
    }
}

struct ProgramWork<'a>(Option<CompileCheckpoints<'a>>);
impl ProgramWork<'_> {
    fn step(&mut self) -> Result<(), ProgramCompileError> {
        if let Some(work) = &mut self.0 {
            work.step()?;
        }
        Ok(())
    }
    fn flush(&mut self) -> Result<(), ProgramCompileError> {
        if let Some(work) = &mut self.0 {
            work.flush()?;
        }
        Ok(())
    }
    // Only external header comparison and Arc allocation are opaque here.
    // Own graph traversal is observed inside its actual loops below.
    fn opaque<T>(&mut self, operation: impl FnOnce() -> T) -> Result<T, ProgramCompileError> {
        self.flush()?;
        let result = operation();
        self.flush()?;
        Ok(result)
    }
    fn layouts_match(
        &mut self,
        actual: &StaticLayout,
        expected: &StaticLayout,
    ) -> Result<bool, ProgramCompileError> {
        actual.matches_exactly_observed(expected, || self.step())
    }
    fn projection_matches(
        &mut self,
        layout: &StaticLayout,
        columns: &[SlotId],
        expected: &StaticLayout,
    ) -> Result<bool, ProgramCompileError> {
        self.flush()?;
        if layout.is_typed() {
            let result = if let Some(work) = &self.0 {
                layout
                    .typed_projection_matches_for_compile(columns, expected, work.control())
                    .map_err(|error| match error {
                        LayoutCompileError::Control(cause) => ProgramCompileError::Control(cause),
                        LayoutCompileError::Layout(source) => {
                            LocalProgramError::Layout(source).into()
                        }
                    })
            } else {
                layout
                    .typed_projection_matches(columns, expected)
                    .map_err(|source| LocalProgramError::Layout(source).into())
            };
            if matches!(&result, Err(ProgramCompileError::Control(_))) {
                return result;
            }
            self.flush()?;
            return result;
        }
        let projected = if let Some(work) = &self.0 {
            layout
                .project_by_slots_for_compile(columns, work.control())
                .map_err(|error| match error {
                    LayoutCompileError::Control(cause) => ProgramCompileError::Control(cause),
                    LayoutCompileError::Layout(source) => LocalProgramError::Layout(source).into(),
                })?
        } else {
            layout
                .project_by_slots(columns)
                .map_err(LocalProgramError::Layout)?
        };
        self.flush()?;
        self.layouts_match(&projected, expected)
    }
    fn sink(
        &mut self,
        sink: &StaticSinkProgram,
        units: &[Arc<novarocks_expression::CompiledExprSet>],
    ) -> Result<(), ProgramCompileError> {
        self.flush()?;
        let result = if let Some(work) = &self.0 {
            sink.validate_for_compile(units, work.control())
                .map_err(|error| match error {
                    SinkCompileError::Control(cause) => ProgramCompileError::Control(cause),
                    SinkCompileError::Sink(source) => {
                        ProgramCompileError::Program(LocalProgramError::Sink(source))
                    }
                })
        } else {
            sink.validate(units)
                .map_err(|source| LocalProgramError::Sink(source).into())
        };
        if matches!(&result, Err(ProgramCompileError::Control(_))) {
            return result;
        }
        self.flush()?;
        result
    }
}
impl LocalProgramGraph {
    pub fn try_new(
        nodes: Vec<ProgramNode>,
        root: ProgramNodeId,
        units: &[Arc<novarocks_expression::CompiledExprSet>],
        profile: CompileProfile,
        requirements: BindingRequirements,
    ) -> Result<Self, LocalProgramError> {
        Self::try_new_with_sink(nodes, root, units, profile, requirements, None)
    }
    /// Construct a graph with its root sink and no independent side outputs.
    pub fn try_new_with_sink(
        nodes: Vec<ProgramNode>,
        root: ProgramNodeId,
        units: &[Arc<novarocks_expression::CompiledExprSet>],
        profile: CompileProfile,
        requirements: BindingRequirements,
        sink: Option<StaticSinkProgram>,
    ) -> Result<Self, LocalProgramError> {
        Self::try_new_with_outputs(nodes, root, units, profile, requirements, sink, Vec::new())
    }
    pub fn try_new_with_outputs(
        nodes: Vec<ProgramNode>,
        root: ProgramNodeId,
        units: &[Arc<novarocks_expression::CompiledExprSet>],
        profile: CompileProfile,
        requirements: BindingRequirements,
        sink: Option<StaticSinkProgram>,
        summaries: Vec<crate::StaticSummaryBranch>,
    ) -> Result<Self, LocalProgramError> {
        match Self::try_new_core(
            nodes,
            root,
            units,
            profile,
            requirements,
            sink,
            summaries,
            ResultSlots::Verify,
            &mut ProgramWork(None),
        ) {
            Ok(program) => Ok(program),
            Err(ProgramCompileError::Program(error)) => Err(error),
            Err(ProgramCompileError::Control(_)) => {
                unreachable!(
                    "graph validation without a compile observer cannot return a control error"
                )
            }
        }
    }
    pub fn try_new_for_compile(
        nodes: Vec<ProgramNode>,
        root: ProgramNodeId,
        units: &[Arc<novarocks_expression::CompiledExprSet>],
        profile: CompileProfile,
        requirements: BindingRequirements,
        control: &dyn PureCompileControl,
    ) -> Result<Self, ProgramCompileError> {
        Self::try_new_with_sink_for_compile(
            nodes,
            root,
            units,
            profile,
            requirements,
            None,
            control,
        )
    }
    pub fn try_new_with_sink_for_compile(
        nodes: Vec<ProgramNode>,
        root: ProgramNodeId,
        units: &[Arc<novarocks_expression::CompiledExprSet>],
        profile: CompileProfile,
        requirements: BindingRequirements,
        sink: Option<StaticSinkProgram>,
        control: &dyn PureCompileControl,
    ) -> Result<Self, ProgramCompileError> {
        Self::try_new_with_outputs_for_compile(
            nodes,
            root,
            units,
            profile,
            requirements,
            sink,
            Vec::new(),
            control,
        )
    }
    pub fn try_new_with_outputs_for_compile(
        nodes: Vec<ProgramNode>,
        root: ProgramNodeId,
        units: &[Arc<novarocks_expression::CompiledExprSet>],
        profile: CompileProfile,
        requirements: BindingRequirements,
        sink: Option<StaticSinkProgram>,
        summaries: Vec<crate::StaticSummaryBranch>,
        control: &dyn PureCompileControl,
    ) -> Result<Self, ProgramCompileError> {
        Self::try_new_observed(
            nodes,
            root,
            units,
            profile,
            requirements,
            sink,
            summaries,
            ResultSlots::Verify,
            control,
        )
    }
    fn try_new_observed(
        nodes: Vec<ProgramNode>,
        root: ProgramNodeId,
        units: &[Arc<novarocks_expression::CompiledExprSet>],
        profile: CompileProfile,
        requirements: BindingRequirements,
        sink: Option<StaticSinkProgram>,
        summaries: Vec<crate::StaticSummaryBranch>,
        result_slots: ResultSlots,
        control: &dyn PureCompileControl,
    ) -> Result<Self, ProgramCompileError> {
        let mut work = ProgramWork(Some(CompileCheckpoints::try_new(
            control,
            CompilePhase::LowerProgram,
        )?));
        let result = Self::try_new_core(
            nodes,
            root,
            units,
            profile,
            requirements,
            sink,
            summaries,
            result_slots,
            &mut work,
        );
        if matches!(&result, Err(ProgramCompileError::Control(_))) {
            return result;
        }
        work.flush()?;
        result
    }
    fn try_new_core(
        nodes: Vec<ProgramNode>,
        root: ProgramNodeId,
        units: &[Arc<novarocks_expression::CompiledExprSet>],
        profile: CompileProfile,
        requirements: BindingRequirements,
        sink: Option<StaticSinkProgram>,
        summaries: Vec<crate::StaticSummaryBranch>,
        result_slots: ResultSlots,
        work: &mut ProgramWork<'_>,
    ) -> Result<Self, ProgramCompileError> {
        let bad_abi = profile.kernel_abi() != crate::KernelAbiVersion::CURRENT;
        work.step()?;
        if bad_abi {
            return Err(LocalProgramError::UnsupportedKernelAbi.into());
        }
        let empty = nodes.is_empty();
        work.step()?;
        if empty {
            return Err(LocalProgramError::Empty.into());
        }
        let bad_root = root.index() >= nodes.len();
        work.step()?;
        if bad_root {
            return Err(LocalProgramError::InvalidRoot.into());
        }
        let mut consumed = vec![false; nodes.len()];
        for (index, node) in nodes.iter().enumerate() {
            let same = node.local_id().index() == index;
            work.step()?;
            if !same {
                return Err(LocalProgramError::InvalidNodeShape.into());
            }
            node.kind.try_for_each_child(|child| {
                let valid = child.index() < index;
                work.step()?;
                if !valid || std::mem::replace(&mut consumed[child.index()], true) {
                    return Err(LocalProgramError::InvalidChild.into());
                }
                Ok::<(), ProgramCompileError>(())
            })?;
            node.kind.try_for_each_expression(|expr, demand| {
                let valid = expr.is_none_or(|id| {
                    crate::unit_refs::root_type(units, id).is_some()
                        && units[id.unit.index()]
                            .root(id.root)
                            .is_some_and(|r| r.demand == demand)
                });
                work.step()?;
                if !valid {
                    return Err(LocalProgramError::InvalidExpression.into());
                }
                Ok::<(), ProgramCompileError>(())
            })?;
            validate_shape(node, work)?;
            validate_relationships(node, &nodes, work)?;
        }
        // Consumer indices strictly increase. Every path therefore ends at
        // an unconsumed node, which must be the declared root alone.
        for (index, used) in consumed.into_iter().enumerate() {
            work.step()?;
            let needs_consumer = index != root.index();
            if used != needs_consumer {
                return Err(LocalProgramError::UnreachableNode.into());
            }
        }
        let mut required_scans = BTreeSet::new();
        let mut required_exchanges = BTreeSet::new();
        let mut required_writers = BTreeSet::new();
        let mut required_finishes = BTreeSet::new();
        let mut required_filters = BTreeSet::new();
        let mut summary_consumers = BTreeMap::new();
        for requirement in requirements.entries() {
            // The iterator yielded this exact requirement. Its lookup,
            // comparison and insertion work is observed separately below.
            work.step()?;
            match requirement {
                BindingRequirement::ResultSink { layout } => {
                    if !work.layouts_match(layout, &nodes[root.index()].output_layout)? {
                        return Err(LocalProgramError::InvalidRequirement.into());
                    }
                }
                BindingRequirement::Scan { node, kind, layout } => {
                    let found = nodes.get(node.index());
                    work.step()?;
                    let Some(ProgramNode {
                        kind: ProgramNodeKind::Scan { source, .. },
                        output_layout,
                        ..
                    }) = found
                    else {
                        return Err(LocalProgramError::InvalidRequirement.into());
                    };
                    let ScanSourceKind::Connector { relation } = kind else {
                        return Err(LocalProgramError::InvalidRequirement.into());
                    };
                    let same_header = work.opaque(|| relation == source.relation_header())?;
                    if !same_header || !work.layouts_match(layout, output_layout)? {
                        return Err(LocalProgramError::InvalidRequirement.into());
                    }
                    required_scans.insert(node.index());
                    work.step()?;
                }
                BindingRequirement::RuntimeFilter { binding_id } => {
                    required_filters.insert(binding_id.get());
                    work.step()?;
                }
                BindingRequirement::ExchangeInput {
                    node,
                    layout,
                    role,
                    delivery,
                    order,
                    ..
                } => {
                    check_node_layout(
                        &nodes,
                        *node,
                        layout,
                        |kind| matches!(kind, ProgramNodeKind::ExchangeSource { .. }),
                        work,
                    )?;
                    if *role != crate::ProgramOutputRole::Relational
                        && *delivery
                            != novarocks_execution_types::ExchangeDeliveryRequirement::MustDrain
                    {
                        return Err(LocalProgramError::InvalidRequirement.into());
                    }
                    let ordered = *order == crate::ExchangeInputOrder::OrderedPerStream;
                    let stream = nodes[node.index()].stream();
                    if *order == crate::ExchangeInputOrder::MergeSorted {
                        if *role != crate::ProgramOutputRole::Relational
                            || !stream.single
                            || stream.ordering.is_empty()
                            || stream
                                .ordering
                                .iter()
                                .any(|key| layout.slot_position(key.slot).is_none())
                        {
                            return Err(LocalProgramError::InvalidRequirement.into());
                        }
                    } else if !stream.ordering.is_empty() {
                        return Err(LocalProgramError::InvalidRequirement.into());
                    }
                    if ordered != matches!(role, crate::ProgramOutputRole::PositionShards { .. }) {
                        return Err(LocalProgramError::InvalidRequirement.into());
                    }
                    if let crate::ProgramOutputRole::Summary(kind) = role {
                        summary_consumers.insert((*kind, *node), false);
                    }
                    required_exchanges.insert(node.index());
                    work.step()?;
                }
                BindingRequirement::TableWriter { node, layout } => {
                    check_node_layout(
                        &nodes,
                        *node,
                        layout,
                        |kind| matches!(kind, ProgramNodeKind::TableWriter { .. }),
                        work,
                    )?;
                    required_writers.insert(node.index());
                    work.step()?;
                }
                BindingRequirement::TableFinish { node, layout } => {
                    check_node_layout(
                        &nodes,
                        *node,
                        layout,
                        |kind| matches!(kind, ProgramNodeKind::TableFinish { .. }),
                        work,
                    )?;
                    required_finishes.insert(node.index());
                    work.step()?;
                }
                BindingRequirement::ExchangeOutput { .. } => {}
            }
        }
        for (index, node) in nodes.iter().enumerate() {
            if let ProgramNodeKind::TableFinish {
                input_roles,
                inputs,
                ..
            } = &node.kind
            {
                for (kind, port) in input_roles.summaries.iter() {
                    let source = inputs
                        .get(*port as usize)
                        .ok_or(LocalProgramError::InvalidRequirement)?;
                    let used = summary_consumers
                        .get_mut(&(kind, *source))
                        .ok_or(LocalProgramError::InvalidRequirement)?;
                    if std::mem::replace(used, true) {
                        return Err(LocalProgramError::InvalidRequirement.into());
                    }
                    work.step()?;
                }
            }
            let required = match &node.kind {
                ProgramNodeKind::Scan { .. } => required_scans.contains(&index),
                ProgramNodeKind::ExchangeSource { .. } => required_exchanges.contains(&index),
                ProgramNodeKind::TableWriter { .. } => required_writers.contains(&index),
                ProgramNodeKind::TableFinish { .. } => required_finishes.contains(&index),
                _ => true,
            };
            work.step()?;
            if !required {
                return Err(LocalProgramError::InvalidRequirement.into());
            }
            for id in node_filter_ids(&node.kind, work)? {
                let present = required_filters.contains(&id);
                work.step()?;
                if !present {
                    return Err(LocalProgramError::InvalidRequirement.into());
                }
            }
        }
        if matches!(&sink, Some(StaticSinkProgram::RootResult(contract))
        if contract.kind() == novarocks_result_types::RootOutputKind::InternalFacts(
            novarocks_result_types::InternalResultDomain::DeleteVerificationV1,
        )) {
            let kind = crate::SummaryKind::DeleteVerification;
            if nodes.len() != 1 || summary_consumers.len() != 1 {
                return Err(LocalProgramError::InvalidRequirement.into());
            }
            let used = summary_consumers
                .get_mut(&(kind, root))
                .ok_or(LocalProgramError::InvalidRequirement)?;
            crate::sink::validate_summary_layout_core(
                kind,
                &nodes[root.index()].output_layout,
                &mut || work.step(),
            )?;
            *used = true;
        }
        for used in summary_consumers.values() {
            work.step()?;
            if !used {
                return Err(LocalProgramError::InvalidRequirement.into());
            }
        }
        if sink.is_none() && !summaries.is_empty() {
            return Err(LocalProgramError::InvalidSink.into());
        }
        let mut seen_summaries = novarocks_result_types::PerKind::<()>::empty();
        for summary in &summaries {
            summary.validate_core(&mut || work.step())?;
            if seen_summaries.insert(summary.kind(), ()).is_some() {
                return Err(LocalProgramError::InvalidSink.into());
            }
            match summary.author() {
                crate::StaticSummaryAuthor::RouterSink => {
                    if summary.kind() != crate::SummaryKind::WriteCounts
                        || !matches!(sink, Some(StaticSinkProgram::ChangeStreamRouter { .. }))
                    {
                        return Err(LocalProgramError::InvalidSink.into());
                    }
                    let root_layout = &nodes[root.index()].output_layout;
                    for slot in summary.layout().slots() {
                        for root_slot in root_layout.slots() {
                            if slot == root_slot {
                                return Err(LocalProgramError::InvalidSink.into());
                            }
                            work.step()?;
                        }
                    }
                }
                crate::StaticSummaryAuthor::Node(id) => {
                    let author = nodes
                        .get(id.index())
                        .ok_or(LocalProgramError::InvalidSink)?;
                    let ProgramNodeKind::ContentApply(spec) = &author.kind else {
                        return Err(LocalProgramError::InvalidSink.into());
                    };
                    let mode_matches = if spec.verify_only {
                        id == root && matches!(sink, Some(StaticSinkProgram::Noop))
                    } else {
                        id != root
                            && matches!(sink, Some(StaticSinkProgram::ChangeStreamRouter { .. }))
                    };
                    if author.kind.summary_authorship() != Some(summary.kind())
                        || spec.summary_slots.as_slice() != summary.layout().slots()
                        || !mode_matches
                    {
                        return Err(LocalProgramError::InvalidSink.into());
                    }
                    for slot in spec.summary_slots {
                        for output in author
                            .output_layout
                            .slots()
                            .iter()
                            .chain(nodes[root.index()].output_layout.slots())
                        {
                            work.step()?;
                            if slot == *output {
                                return Err(LocalProgramError::InvalidSink.into());
                            }
                        }
                    }
                }
            }
        }
        for (ordinal, node) in nodes.iter().enumerate() {
            work.step()?;
            if let Some(kind) = node.kind.summary_authorship()
                && (!matches!(&node.kind, ProgramNodeKind::ContentApply(spec) if spec.verify_only)
                    && seen_summaries.get(crate::SummaryKind::WriteCounts).is_none() || !summaries.iter().any(|summary| {
                    summary.kind() == kind
                        && matches!(summary.author(), crate::StaticSummaryAuthor::Node(owner) if owner.index() == ordinal)
                }))
            {
                return Err(LocalProgramError::InvalidSink.into());
            }
        }
        let sink = match (sink, result_slots) {
            (Some(StaticSinkProgram::RootResult(contract)), ResultSlots::Bind) => {
                let layout = &nodes[root.index()].output_layout;
                let mut slots = Vec::with_capacity(layout.slots().len());
                for slot in layout.slots() {
                    slots.push(slot.as_u32());
                    work.step()?;
                }
                let bound = work
                    .opaque(|| Arc::unwrap_or_clone(contract).bind_slots(&slots))?
                    .map_err(|_| LocalProgramError::ResultSlots)?;
                Some(StaticSinkProgram::RootResult(Arc::new(bound)))
            }
            (sink, _) => sink,
        };
        if let Some(sink) = &sink {
            work.sink(sink, units)?;
            let mut result_count = 0usize;
            for requirement in requirements.entries() {
                if matches!(requirement, BindingRequirement::ResultSink { .. }) {
                    result_count += 1;
                }
                work.step()?;
            }
            let mut outputs = BTreeSet::new();
            for requirement in requirements.entries() {
                if let BindingRequirement::ExchangeOutput { branch, .. } = requirement {
                    outputs.insert(*branch);
                }
                work.step()?;
            }
            let is_result = matches!(
                sink,
                StaticSinkProgram::Result | StaticSinkProgram::RootResult(_)
            );
            if result_count != usize::from(is_result) {
                return Err(LocalProgramError::InvalidSink.into());
            }
            let mut expected = BTreeSet::new();
            for index in 0..sink
                .branches()
                .len()
                .checked_add(summaries.len())
                .ok_or(LocalProgramError::InvalidSink)?
            {
                expected.insert(index);
                work.step()?;
            }
            if !same_set(&outputs, &expected, work)? {
                return Err(LocalProgramError::InvalidSink.into());
            }
            for branch in sink.branches() {
                if matches!(branch.contract().role, crate::ProgramOutputRole::Summary(_)) {
                    return Err(LocalProgramError::InvalidSink.into());
                }
                work.step()?;
            }
            if let StaticSinkProgram::RootResult(contract) = sink
                && let novarocks_result_types::FrozenRootOutput::ClientRows(schema) =
                    contract.output()
            {
                if matches!(result_slots, ResultSlots::Verify) {
                    let slots = nodes[root.index()]
                        .output_layout
                        .slots()
                        .iter()
                        .map(|slot| slot.as_u32())
                        .collect::<Vec<_>>();
                    schema
                        .validate_slots(&slots)
                        .map_err(|_| LocalProgramError::InvalidSink)?;
                }
                let fields = nodes[root.index()].output_layout.schema().fields();
                for column in schema.columns() {
                    let field = fields
                        .get(column.source_ordinal as usize)
                        .ok_or(LocalProgramError::InvalidSink)?;
                    if !novarocks_scalar_types::result_render_type::render_field_matches_storage(
                        &column.field,
                        field.data_type(),
                        field.is_nullable(),
                    ) {
                        return Err(LocalProgramError::InvalidSink.into());
                    }
                }
            }
            if let StaticSinkProgram::MultiCastDataStream {
                branches,
                retained: Some(retained),
            } = sink
            {
                let root_layout = &nodes[root.index()].output_layout;
                validate_retained_multicast(root_layout, retained, branches, work)?;
            }
            if let StaticSinkProgram::ChangeStreamRouter { effect_slot, .. } = sink {
                let root_layout = &nodes[root.index()].output_layout;
                let mut ordinal = None;
                for (index, slot) in root_layout.slots().iter().enumerate() {
                    if slot == effect_slot {
                        ordinal = Some(index);
                    }
                    work.step()?;
                }
                let ordinal = ordinal.ok_or(LocalProgramError::InvalidSink)?;
                let field = root_layout.schema().field(ordinal);
                if field.data_type() != &arrow_schema::DataType::Int8 || field.is_nullable() {
                    return Err(LocalProgramError::InvalidSink.into());
                }
                for branch in sink.branches() {
                    if matches!(
                        branch.contract().role,
                        crate::ProgramOutputRole::ConnectorRoute { .. }
                            | crate::ProgramOutputRole::PositionContribution { .. }
                    ) {
                        let mut includes_effect = branch.output_columns().is_empty();
                        for slot in branch.output_columns() {
                            includes_effect |= slot == effect_slot;
                            work.step()?;
                        }
                        if includes_effect {
                            return Err(LocalProgramError::InvalidSink.into());
                        }
                    }
                    work.step()?;
                }
            }
            for requirement in requirements.entries() {
                // Account the completed iteration before optional field work.
                work.step()?;
                if let BindingRequirement::ExchangeOutput {
                    branch: branch_index,
                    layout,
                    role,
                    delivery,
                    ..
                } = requirement
                {
                    let summary = branch_index
                        .checked_sub(sink.branches().len())
                        .and_then(|index| summaries.get(index));
                    let branch = summary
                        .map(|summary| summary.branch())
                        .or_else(|| sink.branches().get(*branch_index));
                    work.step()?;
                    let branch = branch.ok_or(LocalProgramError::InvalidSink)?;
                    if branch.contract().role != *role || branch.contract().delivery != *delivery {
                        return Err(LocalProgramError::InvalidSink.into());
                    }
                    if matches!(role, crate::ProgramOutputRole::Summary(_)) != summary.is_some() {
                        return Err(LocalProgramError::InvalidSink.into());
                    }
                    let source_layout = summary
                        .map(|summary| summary.layout())
                        .unwrap_or(&nodes[root.index()].output_layout);
                    let columns = branch.output_columns();
                    let exact_empty_multicast = summary.is_none()
                        && matches!(sink, StaticSinkProgram::MultiCastDataStream { .. })
                        && *role == crate::ProgramOutputRole::Relational
                        && columns.is_empty();
                    let matches = if exact_empty_multicast {
                        // A relational multicast branch can transport just row
                        // cardinality. The ordinary empty selection still
                        // denotes all source slots.
                        source_layout.is_typed() && layout.is_typed() && layout.slots().is_empty()
                    } else {
                        work.projection_matches(source_layout, columns, layout)?
                    };
                    if !matches {
                        return Err(LocalProgramError::InvalidSink.into());
                    }
                }
            }
        }
        crate::unit_inputs::validate(
            &nodes,
            root,
            sink.as_ref(),
            units,
            || work.step(),
            || ProgramCompileError::Program(LocalProgramError::InvalidExpression),
        )?;
        let nodes = work.opaque(|| Arc::from(nodes))?;
        let summaries = work.opaque(|| Arc::from(summaries))?;
        Ok(Self {
            nodes,
            root,
            profile,
            requirements,
            sink,
            summaries,
        })
    }

    pub fn nodes(&self) -> &[ProgramNode] {
        &self.nodes
    }

    pub const fn root(&self) -> ProgramNodeId {
        self.root
    }

    pub const fn profile(&self) -> CompileProfile {
        self.profile
    }

    pub const fn requirements(&self) -> &BindingRequirements {
        &self.requirements
    }

    pub fn summaries(&self) -> &[crate::StaticSummaryBranch] {
        &self.summaries
    }
    pub fn stream_branches(&self) -> impl DoubleEndedIterator<Item = &crate::StaticStreamBranch> {
        self.sink
            .as_ref()
            .map_or(&[][..], |sink| sink.branches())
            .iter()
            .chain(self.summaries.iter().map(|summary| summary.branch()))
    }
    pub fn stream_branch(&self, index: usize) -> Option<&crate::StaticStreamBranch> {
        let root = self.sink.as_ref().map_or(&[][..], |sink| sink.branches());
        root.get(index).or_else(|| {
            index
                .checked_sub(root.len())
                .and_then(|ordinal| self.summaries.get(ordinal))
                .map(|summary| summary.branch())
        })
    }
    pub const fn sink(&self) -> Option<&StaticSinkProgram> {
        self.sink.as_ref()
    }
}

fn validate_retained_multicast(
    root: &StaticLayout,
    retained: &crate::StaticRetainedOutput,
    branches: &[crate::StaticStreamBranch],
    work: &mut ProgramWork<'_>,
) -> Result<(), ProgramCompileError> {
    let ordinals = retained.root_ordinals();
    let layout = retained.layout();
    if !root.is_typed() || !layout.is_typed() || ordinals.len() != layout.slots().len() {
        return Err(LocalProgramError::InvalidSink.into());
    }
    let mut previous = None;
    for (compact, (&ordinal, &slot)) in ordinals.iter().zip(layout.slots()).enumerate() {
        work.step()?;
        if previous.is_some_and(|prior| prior >= ordinal)
            || root.slots().get(ordinal) != Some(&slot)
        {
            return Err(LocalProgramError::InvalidSink.into());
        }
        let actual = layout
            .value_binding_at(compact)
            .ok_or(LocalProgramError::InvalidSink)?;
        let original = root
            .value_binding_at(ordinal)
            .ok_or(LocalProgramError::InvalidSink)?;
        if !actual
            .borrowed()
            .exactly_equals_observed(original.borrowed(), || work.step())?
        {
            return Err(LocalProgramError::InvalidSink.into());
        }
        previous = Some(ordinal);
    }
    for branch in branches {
        work.step()?;
        let multicast = branch.multicast().ok_or(LocalProgramError::InvalidSink)?;
        if let crate::StaticMulticastInput::Retained { output_sources } = multicast {
            for (&source, &output) in output_sources.iter().zip(branch.output_columns()) {
                work.step()?;
                let source = layout
                    .value_binding(source)
                    .ok_or(LocalProgramError::InvalidSink)?;
                let destination = root
                    .value_binding(output)
                    .ok_or(LocalProgramError::InvalidSink)?;
                if !source
                    .borrowed()
                    .exactly_equals_observed(destination.borrowed(), || work.step())?
                {
                    return Err(LocalProgramError::InvalidSink.into());
                }
            }
        }
    }
    Ok(())
}

fn check_node_layout(
    nodes: &[ProgramNode],
    node: ProgramNodeId,
    layout: &StaticLayout,
    expected_kind: impl FnOnce(&ProgramNodeKind) -> bool,
    work: &mut ProgramWork<'_>,
) -> Result<(), ProgramCompileError> {
    let found = nodes.get(node.index());
    work.step()?;
    let found = found.ok_or(LocalProgramError::InvalidRequirement)?;
    let correct_kind = expected_kind(&found.kind);
    work.step()?;
    if !correct_kind || !work.layouts_match(layout, &found.output_layout)? {
        return Err(LocalProgramError::InvalidRequirement.into());
    }
    Ok(())
}
fn node_filter_ids(
    kind: &ProgramNodeKind,
    work: &mut ProgramWork<'_>,
) -> Result<Vec<u32>, ProgramCompileError> {
    let mut ids = Vec::new();
    let mut add = |id: u32| -> Result<(), ProgramCompileError> {
        ids.push(id);
        work.step()?;
        Ok(())
    };
    match kind {
        ProgramNodeKind::Scan {
            runtime_filters, ..
        }
        | ProgramNodeKind::ExchangeSource {
            runtime_filters, ..
        } => {
            for binding in runtime_filters {
                add(binding.consumer.binding_id())?;
            }
        }
        ProgramNodeKind::RuntimeFilterConsumer { bindings, .. } => {
            for binding in bindings {
                add(binding.consumer.binding_id())?;
            }
        }
        ProgramNodeKind::Aggregate { topn_filters, .. } => {
            for filter in topn_filters {
                add(filter.producer.binding_id())?;
            }
        }
        ProgramNodeKind::ContentApply(spec) => {
            for (_, producer) in &spec.demand_filters {
                add(producer.binding_id())?;
            }
        }
        ProgramNodeKind::Join {
            runtime_filters,
            runtime_filter_consumers,
            runtime_filter_build_presence,
            ..
        } => {
            if let Some(producer) = runtime_filter_build_presence {
                add(producer.binding_id())?;
            }
            for filter in runtime_filter_consumers {
                add(filter.consumer.binding_id())?;
            }
            for filter in runtime_filters {
                add(filter.producer.binding_id())?;
            }
        }
        _ => {}
    }
    Ok(ids)
}
fn same_set(
    left: &BTreeSet<usize>,
    right: &BTreeSet<usize>,
    work: &mut ProgramWork<'_>,
) -> Result<bool, ProgramCompileError> {
    let same_length = left.len() == right.len();
    work.step()?;
    if !same_length {
        return Ok(false);
    }
    for (left, right) in left.iter().zip(right) {
        let same = left == right;
        work.step()?;
        if !same {
            return Ok(false);
        }
    }
    Ok(true)
}
fn layout_matches(
    nodes: &[ProgramNode],
    child: ProgramNodeId,
    expected: &StaticLayout,
    work: &mut ProgramWork<'_>,
) -> Result<bool, ProgramCompileError> {
    work.layouts_match(&nodes[child.index()].output_layout, expected)
}
fn validate_relationships(
    node: &ProgramNode,
    nodes: &[ProgramNode],
    work: &mut ProgramWork<'_>,
) -> Result<(), ProgramCompileError> {
    match &node.kind {
        ProgramNodeKind::PersistentGroupingHash {
            input,
            keys,
            algorithm,
        } => {
            let input = nodes[input.index()].output_layout();
            let output = &node.output_layout;
            if output.slots().len() != input.slots().len() + 1
                || !output.slots().starts_with(input.slots())
                || output.schema().fields().last().is_none_or(|field| {
                    field.data_type() != &arrow_schema::DataType::Int64 || field.is_nullable()
                })
            {
                return Err(LocalProgramError::LayoutMismatch.into());
            }
            let mut key_types = Vec::with_capacity(keys.len());
            for slot in keys {
                work.step()?;
                let key = input
                    .value_binding(*slot)
                    .ok_or(LocalProgramError::LayoutMismatch)?;
                if !algorithm.supports_partition_binding(key.value_type(), key.layout().data_type())
                {
                    return Err(LocalProgramError::LayoutMismatch.into());
                }
                key_types.push(key.layout().data_type());
            }
            if *algorithm
                != novarocks_scalar_types::PartitionHashAlgorithm::for_grouping_keys(key_types)
            {
                return Err(LocalProgramError::LayoutMismatch.into());
            }
        }
        ProgramNodeKind::ContentApply(spec) => {
            let weighted = nodes[spec.weighted_input.index()].output_layout();
            let target = nodes[spec.target_input.index()].output_layout();
            for (ordinal, producer) in &spec.demand_filters {
                work.step()?;
                let ty = spec
                    .weighted_content
                    .get(*ordinal)
                    .and_then(|slot| weighted.value_binding(*slot))
                    .ok_or(LocalProgramError::LayoutMismatch)?;
                let crate::StaticFilterContract::Membership {
                    canonical,
                    value_type,
                } = producer.contract()
                else {
                    return Err(LocalProgramError::InvalidRequirement.into());
                };
                if canonical.null_semantics() != crate::FilterNullSemantics::NullSafeEqual
                    || ty.value_type() != value_type.value_type()
                {
                    return Err(LocalProgramError::InvalidRequirement.into());
                }
            }
            for (layout, content, extra) in [
                (weighted, spec.weighted_content.as_ref(), &[spec.weight][..]),
                (
                    target,
                    spec.target_content.as_ref(),
                    &[
                        spec.target.file,
                        spec.target.position,
                        spec.target.spec_id,
                        spec.target.partition,
                    ][..],
                ),
            ] {
                for slot in content.iter().chain(extra) {
                    work.step()?;
                    if layout.value_binding(*slot).is_none() {
                        return Err(LocalProgramError::LayoutMismatch.into());
                    }
                }
            }
        }
        ProgramNodeKind::RowPattern { input, spec } => {
            validate_row_pattern(nodes[input.index()].output_layout(), spec, node, work)?;
        }
        ProgramNodeKind::AssertNumRows { input, mode } => {
            if !layout_matches(nodes, *input, &node.output_layout, work)? {
                return Err(LocalProgramError::LayoutMismatch.into());
            }
            if let AssertRowsMode::PerKeyAtMostOne {
                declared_violation,
                applicability,
                key_slots,
                key_labels,
                message_prefix,
            } = mode
            {
                if key_slots.is_empty()
                    || declared_violation.is_some_and(|reason| {
                        !novarocks_failure_types::sql_reason::is_row_match_violation(reason)
                    })
                    || key_slots.len() != key_labels.len()
                    || message_prefix.is_empty()
                    || key_labels.iter().any(|label| label.is_empty())
                {
                    return Err(LocalProgramError::InvalidNodeShape.into());
                }
                let layout = nodes[input.index()].output_layout();
                for key in key_slots {
                    let mut present = false;
                    for slot in layout.slots() {
                        present |= key == slot;
                        work.step()?;
                    }
                    if !present {
                        return Err(LocalProgramError::LayoutMismatch.into());
                    }
                }
                if let ProgramAssertionApplicability::WhenTrue(mask) = applicability {
                    let mut valid = false;
                    for (ordinal, slot) in layout.slots().iter().enumerate() {
                        valid |= slot == mask
                            && layout.schema().field(ordinal).data_type() == &DataType::Boolean;
                        work.step()?;
                    }
                    if !valid {
                        return Err(LocalProgramError::LayoutMismatch.into());
                    }
                }
            }
        }
        ProgramNodeKind::Join {
            left,
            right,
            left_layout,
            right_layout,
            ..
        }
        | ProgramNodeKind::NestedLoopJoin {
            left,
            right,
            left_layout,
            right_layout,
            ..
        } => {
            if !layout_matches(nodes, *left, left_layout, work)?
                || !layout_matches(nodes, *right, right_layout, work)?
            {
                return Err(LocalProgramError::LayoutMismatch.into());
            }
        }
        ProgramNodeKind::GenerateSeries {
            input,
            parameter_slots,
        } => {
            let child = &nodes[input.index()];
            let ProgramNodeKind::Values { values } = child.kind() else {
                return Err(LocalProgramError::InvalidNodeShape.into());
            };
            let same =
                values.num_rows() == 1 && child.output_layout().slots() == parameter_slots.as_ref();
            work.step()?;
            if !same {
                return Err(LocalProgramError::LayoutMismatch.into());
            }
        }
        ProgramNodeKind::RuntimeFilterConsumer { input, .. } => {
            if !layout_matches(nodes, *input, &node.output_layout, work)? {
                return Err(LocalProgramError::LayoutMismatch.into());
            }
        }
        ProgramNodeKind::TableFinish {
            inputs,
            input_roles,
            summary_layouts,
            writer_multiplex_layout,
            root_result_layout,
            ..
        } => {
            for (ordinal, input) in inputs.iter().enumerate() {
                let expected = if ordinal == input_roles.writer_results as usize {
                    writer_multiplex_layout
                } else {
                    let kind = input_roles
                        .summaries
                        .iter()
                        .find_map(|(kind, port)| (*port as usize == ordinal).then_some(kind))
                        .ok_or(LocalProgramError::InvalidNodeShape)?;
                    summary_layouts
                        .get(kind)
                        .ok_or(LocalProgramError::InvalidNodeShape)?
                };
                let matches = layout_matches(nodes, *input, expected, work)?;
                work.step()?;
                if !matches {
                    return Err(LocalProgramError::LayoutMismatch.into());
                }
            }
            if !work.layouts_match(&node.output_layout, root_result_layout)? {
                return Err(LocalProgramError::LayoutMismatch.into());
            }
        }
        _ => {}
    }
    Ok(())
}
fn validate_shape(
    node: &ProgramNode,
    work: &mut ProgramWork<'_>,
) -> Result<(), ProgramCompileError> {
    match &node.kind {
        ProgramNodeKind::ContentApply(spec) => {
            let width = spec.weighted_content.len();
            if width == 0
                || width != spec.target_content.len()
                || width.checked_add(5) != Some(node.output_layout.slots().len())
                || spec.route_keys.is_empty()
            {
                return Err(LocalProgramError::InvalidNodeShape.into());
            }
            for &key in &spec.route_keys {
                work.step()?;
                if key as usize >= width {
                    return Err(LocalProgramError::InvalidNodeShape.into());
                }
            }
        }
        ProgramNodeKind::Filter { predicates, .. } => {
            let empty = predicates.is_empty();
            work.step()?;
            if empty {
                return Err(LocalProgramError::InvalidNodeShape.into());
            }
        }
        ProgramNodeKind::SystemRelation { batches } => {
            if !work.layouts_match(batches.layout(), &node.output_layout)? {
                return Err(LocalProgramError::LayoutMismatch.into());
            }
        }
        ProgramNodeKind::Values { values } => {
            if !work.layouts_match(values.layout(), &node.output_layout)? {
                return Err(LocalProgramError::LayoutMismatch.into());
            }
        }
        ProgramNodeKind::GenerateSeries {
            parameter_slots, ..
        } => {
            let bad =
                !matches!(parameter_slots.len(), 2 | 3) || node.output_layout.slots().len() != 1;
            work.step()?;
            if bad {
                return Err(LocalProgramError::InvalidNodeShape.into());
            }
        }
        ProgramNodeKind::Project {
            exprs,
            expr_slot_ids,
            expr_slot_schemas,
            output_indices,
            ..
        } => {
            let wrong_arity = exprs.len() != expr_slot_ids.len()
                || expr_slot_schemas
                    .as_ref()
                    .is_some_and(|slots| slots.len() != exprs.len());
            work.step()?;
            if wrong_arity {
                return Err(LocalProgramError::InvalidNodeShape.into());
            }
            if let Some(indices) = output_indices {
                for index in indices {
                    let valid = *index < exprs.len();
                    work.step()?;
                    if !valid {
                        return Err(LocalProgramError::InvalidNodeShape.into());
                    }
                }
            }
        }

        ProgramNodeKind::Repeat {
            null_slot_ids,
            grouping_slot_ids,
            grouping_list,
            repeat_times,
            ..
        } => {
            let bad = *repeat_times == 0
                || null_slot_ids.len() != *repeat_times
                || grouping_list.len() != grouping_slot_ids.len();
            work.step()?;
            if bad {
                return Err(LocalProgramError::InvalidNodeShape.into());
            }
            for values in grouping_list {
                let bad = values.len() != *repeat_times;
                work.step()?;
                if bad {
                    return Err(LocalProgramError::InvalidNodeShape.into());
                }
            }
        }
        ProgramNodeKind::SetOp { inputs, .. } if inputs.len() < 2 => {
            return Err(LocalProgramError::InvalidNodeShape.into());
        }
        ProgramNodeKind::Sort { order_by, mode, .. }
            if match mode {
                LocalSortMode::Full | LocalSortMode::Lanes => order_by.is_empty(),
                LocalSortMode::RowsTopN { limit, offset, .. } => {
                    order_by.is_empty() || offset.checked_add(*limit).is_none()
                }
                LocalSortMode::Partitioned {
                    partition_by,
                    known_prefix,
                } => {
                    (partition_by.is_empty() && *known_prefix == 0)
                        || *known_prefix >= partition_by.len() + order_by.len()
                }
                LocalSortMode::PartitionTopN { partition_by, .. } => partition_by.is_empty(),
            } =>
        {
            return Err(LocalProgramError::InvalidNodeShape.into());
        }
        ProgramNodeKind::TableFunction { function_name, .. } if function_name.is_empty() => {
            return Err(LocalProgramError::InvalidNodeShape.into());
        }
        ProgramNodeKind::GroupedTopN {
            group_by,
            order_by,
            rank_group_ordinals,
            functions,
            ..
        } => {
            let width = group_by.len().checked_add(functions.len());
            if group_by.is_empty()
                || order_by.len() != group_by.len()
                || rank_group_ordinals.len() != group_by.len()
                || width != Some(node.output_layout.slots().len())
            {
                return Err(LocalProgramError::InvalidNodeShape.into());
            }
            let mut permutation = std::collections::BTreeSet::new();
            for ordinal in rank_group_ordinals {
                work.step()?;
                if *ordinal >= group_by.len() || !permutation.insert(*ordinal) {
                    return Err(LocalProgramError::InvalidNodeShape.into());
                }
            }
            for function in functions {
                work.step()?;
                if function.name.is_empty()
                    || !function.input_is_intermediate
                    || function.filter_root.is_some()
                    || function.inputs.len() != 1
                    || function.order.is_distinct
                    || !function.order.is_asc_order.is_empty()
                    || !function.order.nulls_first.is_empty()
                {
                    return Err(LocalProgramError::InvalidNodeShape.into());
                }
            }
        }
        ProgramNodeKind::Aggregate {
            group_by,
            functions,
            topn_filters,
            ..
        } => {
            for function in functions {
                let bad = function.name.is_empty()
                    || (function.input_is_intermediate && function.filter_root.is_some())
                    || function.order.is_asc_order.len() != function.order.nulls_first.len();
                work.step()?;
                if bad {
                    return Err(LocalProgramError::InvalidNodeShape.into());
                }
            }
            for filter in topn_filters {
                let bad = group_by.get(filter.group_key_ordinal) != Some(&filter.group_key_expr);
                work.step()?;
                if bad {
                    return Err(LocalProgramError::InvalidNodeShape.into());
                }
            }
        }
        ProgramNodeKind::NestedLoopJoin {
            join_type, member, ..
        } if *join_type != NestedLoopJoinType::LeftMark
            && (*join_type == NestedLoopJoinType::NullAwareLeftAnti) != member.is_some() =>
        {
            return Err(LocalProgramError::InvalidNodeShape.into());
        }
        ProgramNodeKind::NestedLoopJoin {
            join_type: NestedLoopJoinType::LeftMark,
            member,
            left_layout,
            ..
        } => {
            let fields = node.output_layout.schema().fields();
            if left_layout.slots().len().checked_add(1) != Some(fields.len())
                || fields.last().is_none_or(|field| {
                    field.data_type() != &DataType::Boolean
                        || field.is_nullable() != member.is_some()
                })
            {
                return Err(LocalProgramError::InvalidNodeShape.into());
            }
            for (source, target) in left_layout.schema().fields().iter().zip(fields.iter()) {
                work.step()?;
                if source.data_type() != target.data_type()
                    || source.is_nullable() != target.is_nullable()
                {
                    return Err(LocalProgramError::InvalidNodeShape.into());
                }
            }
        }
        ProgramNodeKind::Join {
            join_type,
            condition,
            left_layout,
            output_sources,
            runtime_filters,
            runtime_filter_consumers,
            runtime_filter_build_presence,
            ..
        } => {
            let fields = node.output_layout.schema().fields();
            if output_sources.len() != fields.len() {
                return Err(LocalProgramError::LayoutMismatch.into());
            }
            if *join_type == JoinType::LeftMark {
                let bad = condition.is_null_aware()
                    && (condition.keys().len() != 1 || condition.keys()[0].null_safe);
                work.step()?;
                if bad {
                    return Err(LocalProgramError::InvalidNodeShape.into());
                }
                let mut marked = false;
                for (source, target) in output_sources.iter().zip(fields.iter()) {
                    work.step()?;
                    match *source {
                        JoinOutputSource::Probe(index)
                            if left_layout
                                .schema()
                                .fields()
                                .get(index)
                                .is_some_and(|input| {
                                    input.data_type() == target.data_type()
                                        && input.is_nullable() == target.is_nullable()
                                }) => {}
                        JoinOutputSource::Mark
                            if !marked
                                && target.data_type() == &DataType::Boolean
                                && target.is_nullable() == condition.is_null_aware() =>
                        {
                            marked = true
                        }
                        _ => return Err(LocalProgramError::InvalidNodeShape.into()),
                    }
                }
                if !marked || fields.len() <= left_layout.slots().len() {
                    return Err(LocalProgramError::InvalidNodeShape.into());
                }
            }
            let keys = condition.keys();
            let bad = (!runtime_filter_consumers.is_empty()
                && !join_type.drops_unmatched_probe_rows())
                || (*join_type != JoinType::LeftMark
                    && (*join_type == JoinType::NullAwareLeftAnti) != condition.is_null_aware())
                || (condition.is_null_aware() && keys.is_empty())
                || runtime_filter_build_presence
                    .as_ref()
                    .is_some_and(|presence| {
                        *join_type != JoinType::LeftSemi
                            || condition.is_null_aware()
                            || keys.is_empty()
                            || !presence.is_exact_true_build_input()
                    });
            work.step()?;
            if bad {
                return Err(LocalProgramError::InvalidNodeShape.into());
            }
            for filter in runtime_filter_consumers {
                let bad = keys.get(filter.key_ordinal).map(|key| key.probe) != Some(filter.expr_id);
                work.step()?;
                if bad {
                    return Err(LocalProgramError::InvalidNodeShape.into());
                }
            }
            for filter in runtime_filters {
                let bad = filter.producer.is_exact_true_build_input()
                    || keys.get(filter.key_ordinal).map(|key| key.build) != Some(filter.expr_id);
                work.step()?;
                if bad {
                    return Err(LocalProgramError::InvalidNodeShape.into());
                }
            }
        }
        ProgramNodeKind::LocalExchange {
            action: LocalExchangeAction::HashToLanes(keys),
            ..
        } if keys.is_empty() => {
            return Err(LocalProgramError::InvalidNodeShape.into());
        }
        ProgramNodeKind::LocalExchange {
            action: LocalExchangeAction::MergeLanes { keys, .. },
            ..
        } if keys.is_empty() => {
            return Err(LocalProgramError::InvalidNodeShape.into());
        }
        ProgramNodeKind::Analytic { .. } | ProgramNodeKind::RowNumber { .. } => {
            let WindowParts {
                functions,
                output_columns,
                ..
            } = node.kind.window_parts();
            let bad = output_columns.len() != node.output_layout.slots().len();
            work.step()?;
            if bad {
                return Err(LocalProgramError::InvalidNodeShape.into());
            }
            for column in output_columns {
                let bad = matches!(column, AnalyticOutputColumn::Window(index) if *index >= functions.len());
                work.step()?;
                if bad {
                    return Err(LocalProgramError::InvalidNodeShape.into());
                }
            }
            for function in functions {
                let prepared = matches!(function.kind, WindowFunctionKind::Prepared { .. });
                let bad = (function.ignore_nulls && !function.kind.admits_ignore_nulls())
                    || (prepared && function.frame.is_none());
                work.step()?;
                if bad {
                    return Err(LocalProgramError::InvalidNodeShape.into());
                }
            }
        }
        ProgramNodeKind::TableWriter { projection, .. } => {
            let bad = projection.storage_types.len() != projection.expressions.len()
                || projection.expressions.is_empty()
                || projection.expressions.len() != projection.layout.slots().len();
            work.step()?;
            if bad {
                return Err(LocalProgramError::InvalidNodeShape.into());
            }
        }
        ProgramNodeKind::TableFinish {
            inputs,
            count_mode,
            input_roles,
            summary_layouts,
            expected_targets,
            ..
        } => {
            let mut unique_targets = BTreeSet::new();
            for target in expected_targets {
                unique_targets.insert(*target);
                work.step()?;
            }
            let logical = *count_mode == novarocks_result_types::FinishCountMode::LogicalChanges;
            let roles_valid = input_roles.writer_results < inputs.len() as u32
                && input_roles.summaries.write_counts.is_some() == logical
                && inputs.len() == 1 + input_roles.summaries.iter().count()
                && (input_roles.summaries.write_counts.is_none()
                    || input_roles.summaries.write_counts
                        != input_roles.summaries.delete_verification)
                && crate::SummaryKind::ALL.into_iter().all(|kind| {
                    let port = input_roles.summaries.get(kind);
                    port.is_some() == summary_layouts.get(kind).is_some()
                        && port.is_none_or(|port| {
                            *port < inputs.len() as u32 && *port != input_roles.writer_results
                        })
                });
            for (kind, layout) in summary_layouts.iter() {
                crate::sink::validate_summary_layout_core(kind, layout, &mut || work.step())
                    .map_err(|error: ProgramCompileError| match error {
                        ProgramCompileError::Program(LocalProgramError::Sink(_)) => {
                            LocalProgramError::InvalidNodeShape.into()
                        }
                        error => error,
                    })?;
            }
            let bad = !roles_valid
                || expected_targets.is_empty()
                || unique_targets.len() != expected_targets.len();
            work.step()?;
            if bad {
                return Err(LocalProgramError::InvalidNodeShape.into());
            }
        }
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests;
