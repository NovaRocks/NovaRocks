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

use std::collections::{BTreeMap, BTreeSet};

use novarocks_scalar_types::SemanticParameters;

use novarocks_connector_types::{
    ConnectorEncodedPayload, ConnectorMutationContributionGroupId, ConnectorRowMutationEffect,
    ConnectorWriteFieldToken, ConnectorWriteRouteId, WriteTargetOrdinal,
};

use crate::{
    AggregateBinding, AggregateCallId, ConnectorColumnReference, EdgeId, FragmentId, NodeId,
    NullOrdering, PlanVersionId, Relation, RootOrdinal, RuntimeFilterId, SortDirection, SortExpr,
    ValueId, ValueType,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WriterDerivedKind {
    RelationKind,
    AffectedRows,
    CommitFragment,
    ChangeEvent,
    RelationAuxiliary,
    WriteTargetOrdinal,
    /// A writer-private value produced by one checked input projection.
    ProjectedInput,
}

pub const WRITER_MULTIPLEX_SCHEMA_REVISION: u32 = 1;
pub const ROOT_WRITE_RESULT_SCHEMA_REVISION: u32 = 3;

#[derive(Clone, Debug, PartialEq)]
pub enum ValueOrigin {
    /// Boolean produced by this mark join. Only membership can be unknown.
    JoinMark {
        node: NodeId,
    },
    /// One declared read of a row pattern. Only the conditions of that node
    /// use it; it is never a column of a relation.
    RowPatternRead {
        node: NodeId,
        ordinal: u32,
    },
    /// A Task summary output; never a row in the relational root node.
    Summary {
        field: crate::SummaryField,
    },
    ConnectorField {
        scan_node: NodeId,
        field: ConnectorColumnReference,
    },
    Expr {
        node: NodeId,
        root: RootOrdinal,
    },
    NullExtended {
        node: NodeId,
        of: ValueId,
    },
    AggregateState {
        call: AggregateCallId,
        phase: crate::AggregatePhase,
    },
    AggregateResult {
        call: AggregateCallId,
    },
    NodeOutput {
        node: NodeId,
        output_ordinal: u32,
    },
    ExchangeImport {
        edge: EdgeId,
        source_value: ValueId,
    },
    CteImport {
        edge: EdgeId,
        producer_fragment: FragmentId,
        producer_value: ValueId,
    },
    WriterDerived {
        writer_node: NodeId,
        kind: WriterDerivedKind,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct ValueDef {
    pub id: ValueId,
    pub ty: ValueType,
    pub origin: ValueOrigin,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OutputPort {
    pub node: NodeId,
    /// Ordered occurrences. Repeating the same value is legal and intentional.
    pub columns: Box<[ValueId]>,
}

/// Proven identity of one physically ambiguous result value. `Plain` says
/// that the result is the ordinary storage type, never an inferred JSON or
/// opaque value. SQL freezes this fact from the resolved value owner.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResultValueDomain {
    Plain,
    Json,
    Variant,
    Object,
    Percentile,
    HyperLogLog,
    QDigestBigint,
    QDigestReal,
    QDigestDouble,
    TDigest,
    SetDigest,
    Color,
}

// Design: ADR-0325 (docs/adr/ADR-0325-select-root-formats-by-consumer.md)
impl ResultValueDomain {
    pub fn matches_storage(self, data_type: &arrow_schema::DataType) -> bool {
        use arrow_schema::DataType as D;
        match self {
            Self::Plain => true,
            Self::Color => matches!(data_type, D::Int32),
            Self::Json => matches!(data_type, D::LargeBinary),
            Self::Variant => matches!(data_type, D::LargeBinary),
            Self::HyperLogLog
            | Self::QDigestBigint
            | Self::QDigestReal
            | Self::QDigestDouble
            | Self::TDigest
            | Self::SetDigest => {
                matches!(data_type, D::Binary)
            }
            Self::Object | Self::Percentile => {
                matches!(data_type, D::Binary | D::LargeBinary)
            }
        }
    }

    /// The top-level domain is independent of storage and nested child domains.
    pub fn from_logical_type(logical: novarocks_scalar_types::ValueLogicalType) -> Self {
        use novarocks_scalar_types::ValueLogicalType as V;
        match logical {
            V::Physical | V::LargeInt | V::Uuid | V::IpAddress | V::Number | V::JsonPath => {
                Self::Plain
            }
            V::Json => Self::Json,
            V::Variant => Self::Variant,
            V::Object => Self::Object,
            V::Percentile => Self::Percentile,
            V::HyperLogLog => Self::HyperLogLog,
            V::QDigestBigint => Self::QDigestBigint,
            V::QDigestReal => Self::QDigestReal,
            V::QDigestDouble => Self::QDigestDouble,
            V::TDigest => Self::TDigest,
            V::SetDigest => Self::SetDigest,
            V::Color => Self::Color,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ResultField {
    pub domain: ResultValueDomain,
    pub name: Box<str>,
    pub alias: Option<Box<str>>,
    pub value: ValueId,
    pub ty: ValueType,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ResultPort {
    pub fragment: FragmentId,
    pub output: OutputPort,
    pub fields: Box<[ResultField]>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HashDefinition {
    pub algorithm: novarocks_scalar_types::PartitionHashAlgorithm,
}

impl HashDefinition {
    pub const fn exchange() -> Self {
        Self {
            algorithm: novarocks_scalar_types::PartitionHashAlgorithm::ExchangeV1,
        }
    }
}

/// Complete identity and definition of one ordinary hash-partition space.
///
/// The count parameter is independent from a fragment's pipeline DOP. Task
/// assignment instantiates it once from live topology within its admissible
/// domain; the final plan carries no topology-derived count or route.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HashPartitionScheme {
    pub space: novarocks_scalar_types::PartitionSpaceId,
    pub count: PartitionCountParameter,
    pub definition: HashDefinition,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PartitionCountParameter {
    pub id: novarocks_scalar_types::PartitionCountParameterId,
    pub admissible: PartitionCountDomain,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PartitionCountDomain {
    pub min: u32,
    pub max: u32,
    pub requires_power_of_two: bool,
}

impl PartitionCountDomain {
    /// Whether one deployed Task count is a member of this domain.
    pub const fn admits(self, actual_count: u32) -> bool {
        actual_count >= self.min
            && actual_count <= self.max
            && (!self.requires_power_of_two || actual_count.is_power_of_two())
    }
}

/// Exact evidence for the ordinal domain of a bucket layout.
///
/// The digest binds the complete ordered bucket-ordinal domain supplied by the
/// planner, including ordinals whose current scan selection has no work. This
/// preserves the bucket-to-destination alignment required by bucket shuffle.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BucketOrdinalDomainProof {
    pub first_ordinal: u32,
    pub ordinal_count: u32,
    pub evidence_digest: [u8; 32],
}

/// Complete identity and definition of one bucket partition space.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BucketPartitionScheme {
    pub space: novarocks_scalar_types::PartitionSpaceId,
    pub bucket_count: u32,
    pub hash: novarocks_scalar_types::PartitionHashAlgorithm,
    pub layout: novarocks_scalar_types::BucketLayoutAlgorithm,
    pub ordinal_domain: BucketOrdinalDomainProof,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Distribution {
    Unconstrained,
    Singleton,
    RoundRobin,
    Broadcast,
    Hash {
        keys: Box<[ValueId]>,
        scheme: HashPartitionScheme,
    },
    /// TRUE rows are colocated by the exact key tuple; FALSE and NULL rows
    /// bypass key hashing and are distributed round-robin per row. This is
    /// never evidence that all input rows are colocated by `keys`.
    ConditionalKey {
        applies: ValueId,
        keys: Box<[ValueId]>,
        scheme: HashPartitionScheme,
    },
    BucketShuffle {
        keys: Box<[ValueId]>,
        scheme: BucketPartitionScheme,
    },
}

impl Distribution {
    /// Every value required to interpret this contract. The applicability
    /// mask is a reference, but is not part of the canonical hash key tuple.
    pub fn value_references(&self) -> impl Iterator<Item = ValueId> + '_ {
        let (applies, keys): (Option<ValueId>, &[ValueId]) = match self {
            Self::ConditionalKey { applies, keys, .. } => (Some(*applies), keys),
            Self::Hash { keys, .. } | Self::BucketShuffle { keys, .. } => (None, keys),
            _ => (None, &[]),
        };
        applies.into_iter().chain(keys.iter().copied())
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct OrderingKey {
    pub value: ValueId,
    pub direction: SortDirection,
    pub null_ordering: NullOrdering,
}

/// Whether one logical row occurrence exists on one execution lane or may
/// have been copied onto multiple lanes.
///
/// This is independent from distribution layout. A repartition can change the
/// layout but cannot erase copies that already exist.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RowMultiplicity {
    SingleCopy,
    Replicated,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LocalLayout {
    Unknown,
    Single,
    /// Ordered hash inputs, using the Task DOP and the DriverV1 mapping.
    Hash(Box<[ValueId]>),
}

impl LocalLayout {
    pub fn keys(&self) -> &[ValueId] {
        match self {
            Self::Hash(keys) => keys,
            Self::Unknown | Self::Single => &[],
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OrderScope {
    InstanceStream,
    /// Every lane is ordered and owns whole hash partitions.
    PartitionLanes,
    /// Every lane is ordered on its own. Equal keys can sit on several lanes.
    Lanes,
}

impl PhysicalProperties {
    /// Losing a hash key may leave a useful per-lane ordering prefix.
    pub fn order_scope(&self) -> Option<OrderScope> {
        if self.ordering.is_empty() {
            None
        } else {
            Some(match self.local {
                LocalLayout::Single => OrderScope::InstanceStream,
                LocalLayout::Hash(_) => OrderScope::PartitionLanes,
                LocalLayout::Unknown => OrderScope::Lanes,
            })
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PhysicalProperties {
    pub local: LocalLayout,
    pub distribution: Distribution,
    pub row_multiplicity: RowMultiplicity,
    pub ordering: Box<[OrderingKey]>,
}

/// A partial reduction keeps candidates on the lanes that supplied them. It
/// does not advertise their hash layout.
pub(crate) fn partial_top_n_layout(input: &LocalLayout) -> LocalLayout {
    match input {
        LocalLayout::Single => LocalLayout::Single,
        LocalLayout::Unknown | LocalLayout::Hash(_) => LocalLayout::Unknown,
    }
}

/// What an operator requires of an input whose rows it passes through.
///
/// Passing rows through constrains neither layout nor order, but it cannot
/// erase copies that already exist: a replicated input stays replicated on the
/// other side. This is contract knowledge rather than planner knowledge, so it
/// lives next to the properties it derives.
pub fn passthrough_requirement(input: &PhysicalProperties) -> PhysicalProperties {
    PhysicalProperties {
        local: crate::LocalLayout::Unknown,
        distribution: Distribution::Unconstrained,
        row_multiplicity: input.row_multiplicity,
        ordering: Box::default(),
    }
}

/// Properties a filter preserves.
///
/// A broadcast input stays replica-equivalent only when every replica
/// evaluates the predicate identically.
pub fn derive_filter_output_properties(
    input: &PhysicalProperties,
    predicate_replica_deterministic: bool,
) -> PhysicalProperties {
    let distribution =
        if input.distribution == Distribution::Broadcast && !predicate_replica_deterministic {
            Distribution::Unconstrained
        } else {
            input.distribution.clone()
        };
    PhysicalProperties {
        local: input.local.clone(),
        distribution,
        row_multiplicity: input.row_multiplicity,
        ordering: input.ordering.clone(),
    }
}

/// Derive the exact properties preserved by a projection.
///
/// Partitioning survives only when every partition key is still materialized.
/// Ordering survives as its longest consecutive output prefix. Broadcast
/// replica equivalence additionally requires deterministic expressions.
/// Properties that survive an operator which renames the values it passes on.
///
/// A layout or ordering stated over values the operator no longer produces
/// says nothing about its output, so any key that does not survive the mapping
/// drops the fact that depended on it rather than being carried forward under
/// a stale name.
pub fn remap_properties_through_values(
    input: &crate::PhysicalProperties,
    values: &BTreeMap<ValueId, ValueId>,
) -> crate::PhysicalProperties {
    let remap_keys = |keys: &[ValueId]| {
        keys.iter()
            .map(|key| values.get(key).copied())
            .collect::<Option<Vec<_>>>()
            .map(Vec::into_boxed_slice)
    };
    let distribution = match &input.distribution {
        Distribution::Singleton => Distribution::Singleton,
        Distribution::Broadcast => Distribution::Broadcast,
        Distribution::Hash { keys, scheme } => remap_keys(keys)
            .map(|keys| Distribution::Hash {
                keys,
                scheme: scheme.clone(),
            })
            .unwrap_or(Distribution::Unconstrained),
        Distribution::ConditionalKey {
            applies,
            keys,
            scheme,
        } => values
            .get(applies)
            .copied()
            .zip(remap_keys(keys))
            .map(|(applies, keys)| Distribution::ConditionalKey {
                applies,
                keys,
                scheme: scheme.clone(),
            })
            .unwrap_or(Distribution::Unconstrained),
        Distribution::BucketShuffle { keys, scheme } => remap_keys(keys)
            .map(|keys| Distribution::BucketShuffle {
                keys,
                scheme: scheme.clone(),
            })
            .unwrap_or(Distribution::Unconstrained),
        Distribution::Unconstrained | Distribution::RoundRobin => Distribution::Unconstrained,
    };
    let ordering = input
        .ordering
        .iter()
        .map_while(|key| {
            Some(crate::OrderingKey {
                value: values.get(&key.value).copied()?,
                direction: key.direction,
                null_ordering: key.null_ordering,
            })
        })
        .collect::<Vec<_>>()
        .into_boxed_slice();
    crate::PhysicalProperties {
        local: match &input.local {
            LocalLayout::Hash(keys) => remap_keys(keys)
                .map(LocalLayout::Hash)
                .unwrap_or(LocalLayout::Unknown),
            layout => layout.clone(),
        },
        distribution,
        row_multiplicity: input.row_multiplicity,
        ordering,
    }
}

pub fn derive_project_output_properties(
    input: &PhysicalProperties,
    output_values: &[ValueId],
    expressions_replica_deterministic: bool,
) -> PhysicalProperties {
    let output_values = output_values.iter().copied().collect::<BTreeSet<_>>();
    let distribution = match &input.distribution {
        Distribution::Hash { keys, .. } | Distribution::BucketShuffle { keys, .. }
            if keys.iter().all(|key| output_values.contains(key)) =>
        {
            input.distribution.clone()
        }
        Distribution::ConditionalKey { applies, keys, .. }
            if output_values.contains(applies)
                && keys.iter().all(|key| output_values.contains(key)) =>
        {
            input.distribution.clone()
        }
        Distribution::Hash { .. }
        | Distribution::ConditionalKey { .. }
        | Distribution::BucketShuffle { .. } => Distribution::Unconstrained,
        Distribution::Broadcast if !expressions_replica_deterministic => {
            Distribution::Unconstrained
        }
        distribution => distribution.clone(),
    };
    let ordering = input
        .ordering
        .iter()
        .take_while(|key| output_values.contains(&key.value))
        .copied()
        .collect::<Vec<_>>()
        .into_boxed_slice();
    PhysicalProperties {
        local: match &input.local {
            LocalLayout::Hash(keys) if !keys.iter().all(|key| output_values.contains(key)) => {
                LocalLayout::Unknown
            }
            layout => layout.clone(),
        },
        distribution,
        row_multiplicity: input.row_multiplicity,
        ordering,
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JoinKind {
    Cross,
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

// Design: ADR-0471 (docs/adr/ADR-0471-build-either-side-of-preserving-joins.md)
impl JoinKind {
    /// Whether a filter on this join's equality key may be pushed into that
    /// side.
    ///
    /// Such a filter removes rows that have no match, so it may be pushed
    /// into a side whose unmatched rows the join drops anyway. An outer join
    /// keeps its preserved side's unmatched rows, and an anti join keeps
    /// exactly the unmatched ones, so pushing into those sides would delete
    /// rows the statement asked for. The other side of an anti join only
    /// supplies matches, so its unmatched rows are free to go.
    ///
    /// A hash join that builds one side may therefore filter the opposite
    /// side exactly when this holds for that opposite side.
    pub const fn key_filter_reaches_side(self, side: JoinSide) -> bool {
        matches!(
            (self, side),
            (Self::Inner | Self::LeftSemi | Self::RightSemi, _)
                | (Self::LeftOuter | Self::LeftAnti, JoinSide::Right)
                | (Self::RightOuter | Self::RightAnti, JoinSide::Left)
        )
    }

    /// Whether every instance of a hash join may hold a full copy of this
    /// build side.
    ///
    /// It may when no build row is itself an output row. Each copy would
    /// otherwise publish its preserved rows once more, and could not know
    /// which of them matched in another instance.
    pub const fn build_side_can_be_broadcast(self, build_side: JoinSide) -> bool {
        match self {
            Self::Inner => true,
            Self::LeftOuter
            | Self::LeftSemi
            | Self::LeftAnti
            | Self::NullAwareLeftAnti
            | Self::LeftMark => matches!(build_side, JoinSide::Right),
            Self::RightOuter | Self::RightSemi | Self::RightAnti => {
                matches!(build_side, JoinSide::Left)
            }
            Self::FullOuter | Self::Cross => false,
        }
    }

    /// Whether removing rows from this side of the join can only remove rows
    /// from its output.
    ///
    /// It can for every kind but an anti join's non-preserved side: there,
    /// removing a row makes more of the preserved side qualify, so the output
    /// grows rather than shrinks.
    pub const fn side_only_loses_rows(self, side: JoinSide) -> bool {
        !matches!(
            (self, side),
            (Self::LeftAnti | Self::NullAwareLeftAnti, JoinSide::Right)
                | (Self::LeftMark, _)
                | (Self::RightAnti, JoinSide::Left)
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JoinDistribution {
    Colocated,
    Partitioned,
    BroadcastBuild,
    Singleton,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum JoinSide {
    Left,
    Right,
}

impl JoinSide {
    pub const fn input_ordinal(self) -> u32 {
        match self {
            Self::Left => 0,
            Self::Right => 1,
        }
    }

    pub const fn opposite(self) -> Self {
        match self {
            Self::Left => Self::Right,
            Self::Right => Self::Left,
        }
    }
}

/// Closed execution placement modes for a nested-loop join.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NestLoopJoinDistribution {
    /// Both inputs are globally gathered before evaluation.
    Singleton,
    /// The right input is replicated to every partition of the left input.
    BroadcastRight,
}

#[derive(Clone, Debug, PartialEq)]
pub struct AggregateCall {
    pub filter_root: Option<RootOrdinal>,
    pub id: AggregateCallId,
    pub binding: AggregateBinding,
    pub arguments: Box<[RootOrdinal]>,
    pub distinct: bool,
    pub order_by: Box<[SortExpr]>,
    pub output: ValueId,
}

/// The node's expression unit owns arguments, internal ORDER BY and frame
/// roots in that order. Only the first two contribute to the call signature.
#[derive(Clone, Debug, PartialEq)]
pub struct WindowCallSpec {
    pub binding: novarocks_expression_types::BoundFunction,
    pub distinct: bool,
    pub arguments: Box<[RootOrdinal]>,
    pub order_by: Box<[SortExpr]>,
    pub frame: Option<crate::WindowFrame>,
    pub ignore_nulls: bool,
    pub aggregate_binding: Option<Box<AggregateBinding>>,
    pub output: ValueId,
}
#[derive(Clone, Debug, PartialEq)]
pub struct WindowSpec {
    pub partition_by: Box<[SortExpr]>,
    pub order_by: Box<[SortExpr]>,
    pub calls: Box<[WindowCallSpec]>,
}

/// One ordered output occurrence of a table-function node.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TableFunctionOutput {
    /// An outer-input value retained with the same value identity.
    PassThrough(ValueId),
    /// A value produced by one column of the bound relation result.
    FunctionResult { result_ordinal: u32, value: ValueId },
    /// Parent-relative position supplied by the expansion host.
    Ordinality(ValueId),
}

impl TableFunctionOutput {
    pub const fn value(self) -> ValueId {
        match self {
            Self::PassThrough(value)
            | Self::FunctionResult { value, .. }
            | Self::Ordinality(value) => value,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SetOperationKind {
    UnionAll,
    Intersect,
    /// Keeps as many left rows of each key as the smallest input has.
    IntersectAll,
    Except,
    /// Keeps the left rows of each key that no right row removes.
    ExceptAll,
}

#[derive(Clone, Debug, PartialEq)]
pub struct WriterTarget {
    /// Connector-private write handle with an exact public binding header.
    pub handle: std::sync::Arc<ConnectorEncodedPayload>,
    pub write_target_ordinal: WriteTargetOrdinal,
    pub input: Box<[ValueId]>,
    pub required_distribution: Distribution,
    pub target_fields: Box<[WriterTargetField]>,
    pub output_schema: WriterRelationSchema,
    pub partial_aggregates: Box<[WriterAggregateCall]>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct WriterTargetField {
    pub token: ConnectorWriteFieldToken,
    /// Exact connector name frozen alongside this token. It is validated
    /// against the same private target before a runtime writer is created.
    pub provider_name: Box<str>,
    pub input: ValueId,
    /// Exact output of this field's writer-private projection.
    pub projected: ValueId,
    pub ty: ValueType,
    /// Independent Connector storage target; absence permits only exact leaves.
    pub storage_type: Option<ValueType>,
    pub hidden: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WriterRelationFieldRole {
    Kind,
    TargetOrdinal,
    RowCount,
    CommitFragment,
    Auxiliary,
}

#[derive(Clone, Debug, PartialEq)]
pub struct WriterRelationField {
    pub value: ValueId,
    pub name: Box<str>,
    pub ty: ValueType,
    pub role: WriterRelationFieldRole,
}

#[derive(Clone, Debug, PartialEq)]
pub struct WriterRelationSchema {
    pub revision: u32,
    pub fields: Box<[WriterRelationField]>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct WriterAggregateCall {
    pub input: ValueId,
    pub binding: AggregateBinding,
    pub output: ValueId,
}

/// Final aggregate outputs in this target's original manifest order.
#[derive(Clone, Debug, PartialEq)]
pub struct WriterStatisticsTarget {
    pub write_target_ordinal: WriteTargetOrdinal,
    pub final_outputs: Box<[ValueId]>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct WriterFinishSpec {
    pub count_mode: crate::FinishCountMode,
    pub inputs: crate::FinishInputs,
    pub summaries: crate::PerKind<crate::SummaryColumns>,
    pub expected_target_ordinals: Box<[WriteTargetOrdinal]>,
    pub input_schema: WriterRelationSchema,
    pub output_schema: WriterRelationSchema,
    pub final_aggregates: Box<[WriterAggregateCall]>,
    pub statistics_targets: Box<[WriterStatisticsTarget]>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct JoinKey {
    pub left: RootOrdinal,
    pub right: RootOrdinal,
    pub null_safe: bool,
    pub match_relation: novarocks_scalar_types::JoinKeyMatch,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PartitionTopNType {
    RowNumber,
    Rank,
    DenseRank,
}

#[derive(Clone, Debug, PartialEq)]
pub enum LocalExchange {
    Gather,
    HashToLanes(Box<[ValueId]>),
    /// Widen one stream to the Task width by handing whole batches to idle
    /// lanes. An input that already has several lanes passes through, as does
    /// every input of a Task of width one.
    BatchesToLanes,
    /// Merge individually ordered lanes into one ordered stream. A single lane
    /// passes through. The bound counts rows of the merged stream.
    MergeLanes {
        keys: Box<[OrderingKey]>,
        limit: Option<std::num::NonZeroU64>,
    },
}

impl LocalExchange {
    pub fn keys(&self) -> &[ValueId] {
        match self {
            Self::Gather | Self::BatchesToLanes | Self::MergeLanes { .. } => &[],
            Self::HashToLanes(keys) => keys,
        }
    }

    pub fn merge_keys(&self) -> &[OrderingKey] {
        match self {
            Self::MergeLanes { keys, .. } => keys,
            Self::Gather | Self::HashToLanes(_) | Self::BatchesToLanes => &[],
        }
    }

    /// A single producer appends to each destination in input order. With
    /// competing producers neither a gather nor hashing preserves order.
    /// Idle lanes take batches in no fixed order.
    pub fn output_properties(&self, input: &PhysicalProperties) -> PhysicalProperties {
        PhysicalProperties {
            local: match self {
                Self::Gather | Self::MergeLanes { .. } => LocalLayout::Single,
                Self::HashToLanes(keys) => LocalLayout::Hash(keys.clone()),
                Self::BatchesToLanes => LocalLayout::Unknown,
            },
            distribution: input.distribution.clone(),
            row_multiplicity: input.row_multiplicity,
            ordering: match self {
                Self::MergeLanes { keys, .. } => keys.clone(),
                Self::Gather | Self::HashToLanes(_) if input.local == LocalLayout::Single => {
                    input.ordering.clone()
                }
                Self::Gather | Self::HashToLanes(_) | Self::BatchesToLanes => Box::default(),
            },
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct RowNumberSpec {
    /// One bound unordered row_number call, kept in the normal call namespace.
    pub window: WindowSpec,
    pub limit: Option<std::num::NonZeroU64>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum SortMode {
    Global,
    /// Each lane drains and orders its own rows. Where the rows are and which
    /// lane holds them stay as the input delivered them.
    Lanes,
    Analytic {
        known_prefix: u32,
        partition_by: Box<[SortExpr]>,
    },
    PartitionTopN {
        partition_by: Box<[SortExpr]>,
        limit: u64,
        kind: PartitionTopNType,
    },
}

/// Whether an aggregate's groups are complete when it emits them.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum AggregateGrouping {
    /// Later exact state consumers combine these groups. One key may be
    /// emitted repeatedly within a lane, across drivers or across batches.
    Partial,
    /// The required grouping domain is complete and each full key is emitted
    /// at most once by the entire task under its actual CompileProfile.
    /// This covers every driver and does not imply SQL-value finalization.
    Complete,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TopNPhase {
    Single,
    Partial,
    Final,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LimitPhase {
    Single,
    /// The direct consumer of one demand-driven merging exchange.
    OrderedFinal,
    Partial {
        sequence: crate::LimitSequenceId,
    },
    Final {
        sequence: crate::LimitSequenceId,
    },
}

impl LimitPhase {
    pub(crate) fn admits_counts(self, limit: Option<u64>, offset: u64) -> bool {
        match self {
            Self::Single => limit.is_some() || offset != 0,
            Self::Partial { .. } => limit.is_some_and(|limit| limit > 0) && offset == 0,
            Self::Final { .. } | Self::OrderedFinal => {
                limit.is_some_and(|limit| limit > 0 && limit.checked_add(offset).is_some())
            }
        }
    }

    pub(crate) fn input_requirement(self) -> PhysicalProperties {
        PhysicalProperties {
            local: crate::LocalLayout::Unknown,
            distribution: match self {
                Self::Partial { .. } => Distribution::Unconstrained,
                Self::Single | Self::Final { .. } | Self::OrderedFinal => Distribution::Singleton,
            },
            row_multiplicity: RowMultiplicity::SingleCopy,
            ordering: Box::default(),
        }
    }

    pub(crate) fn output_properties(self, input: &PhysicalProperties) -> PhysicalProperties {
        match self {
            Self::Partial { .. } => PhysicalProperties {
                local: input.local.clone(),
                distribution: input.distribution.clone(),
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            Self::Single | Self::Final { .. } | Self::OrderedFinal => PhysicalProperties {
                local: LocalLayout::Single,
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: if input.local == LocalLayout::Single {
                    input.ordering.clone()
                } else {
                    Box::default()
                },
            },
        }
    }
}

/// Exact unit counted and state responsibility of a TopN reduction.
#[derive(Clone, Debug, PartialEq)]
pub enum TopNReduction {
    Rows,
    /// Limit counts rows, then every row equal to the last counted row under
    /// the complete ordering is kept too. A partial phase keeps the rows whose
    /// local rank is within its limit, a superset of what the final phase keeps.
    RowsWithTies,
    /// Limit counts distinct complete grouping keys. Every contribution for
    /// each retained key is merged through these exact Intermediate calls.
    /// Output states have new identities; no contribution is a passthrough.
    /// This guarantees task-local uniqueness, not global group completion.
    GroupedStates {
        group_by: Box<[(RootOrdinal, ValueId)]>,
        calls: Box<[AggregateCall]>,
        comparator: novarocks_scalar_types::OrderedComparisonAlgorithm,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RowCountAssertion {
    /// A scalar subquery permits at most one row and owns a distinct SQL error.
    ScalarSubquery,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Clone, Debug, PartialEq)]
pub enum RowCountAssertionSpec {
    Global {
        subject: Box<str>,
        desired_rows: u64,
        comparison: RowCountAssertion,
    },
    /// Consume the next recursive round globally. A row is a depth violation;
    /// successful exhaustion yields no rows.
    RecursionProbe { max_depth: std::num::NonZeroU32 },
    PerKeyAtMostOne {
        applicability: crate::AssertionApplicability,
        declared_violation: Option<novarocks_failure_types::FailureReason>,
        keys: Box<[ValueId]>,
        labels: Box<[Box<str>]>,
        message: Box<str>,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct GroupingOutput {
    pub output: ValueId,
    /// Ordered arguments of GROUPING. Without arguments, the output is the
    /// ordinal of the grouping set, starting from zero.
    pub arguments: Box<[ValueId]>,
}

/// One selected event assignment. The global output may include nullable
/// placeholders; write_input retains this assignment's actual required W.
#[derive(Clone, Debug, PartialEq)]
pub struct ChangeAssignment {
    pub output: ValueId,
    pub expression: Option<RootOrdinal>,
    pub write_input: Option<novarocks_scalar_types::WriteInputDeclaration>,
}

impl ChangeAssignment {
    pub fn exact(output: ValueId, expression: Option<RootOrdinal>) -> Self {
        Self {
            output,
            expression,
            write_input: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ChangeEventSpec {
    pub predicate: Option<RootOrdinal>,
    pub effect: ConnectorRowMutationEffect,
    pub assignments: Box<[ChangeAssignment]>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ChangeStreamRoute {
    /// Optional output selecting physical deliveries after logical accounting.
    pub when_true: Option<ValueId>,
    pub route_id: ConnectorWriteRouteId,
    pub write_target_ordinal: WriteTargetOrdinal,
    pub accepted_effects: Box<[ConnectorRowMutationEffect]>,
    pub input_mapping: Box<[(ConnectorWriteFieldToken, ValueId)]>,
    pub requirements: crate::WriteRouteRequirements,
    pub edge: EdgeId,
}

/// Exact imported values for one position route in a contribution group.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PositionShardInput {
    pub route: ConnectorWriteRouteId,
    pub file: ValueId,
    pub position: ValueId,
    pub spec_id: ValueId,
    pub partition: ValueId,
}

impl PositionShardInput {
    pub const fn columns(self) -> [ValueId; 4] {
        [self.file, self.position, self.spec_id, self.partition]
    }
}

/// The authenticated Task is supplied by the receiving edge. Only the local
/// author ordinal is emitted by the aggregation driver.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PositionShardOutput {
    pub file: ValueId,
    pub spec_id: ValueId,
    pub partition: ValueId,
    pub driver_ordinal: ValueId,
    pub high32: ValueId,
    pub container_key: ValueId,
    pub index: ValueId,
    pub count: ValueId,
    pub bitmap: ValueId,
}

impl PositionShardOutput {
    pub const fn columns(self) -> [ValueId; 9] {
        [
            self.file,
            self.spec_id,
            self.partition,
            self.driver_ordinal,
            self.high32,
            self.container_key,
            self.index,
            self.count,
            self.bitmap,
        ]
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PositionShardAggregation {
    pub group: ConnectorMutationContributionGroupId,
    pub target: WriteTargetOrdinal,
    pub inputs: Box<[PositionShardInput]>,
    pub output: PositionShardOutput,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ContentApplyTarget {
    pub file: ValueId,
    pub position: ValueId,
    pub spec_id: ValueId,
    pub partition: ValueId,
}

impl ContentApplyTarget {
    pub const fn columns(self) -> [ValueId; 4] {
        [self.file, self.position, self.spec_id, self.partition]
    }
}

/// Weighted content is input zero. Live target rows are input one.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ContentApplySpec {
    /// The prefix must end in a proof, without emitting any write effects.
    pub verify_only: bool,
    pub weighted_content: Box<[ValueId]>,
    pub target_content: Box<[ValueId]>,
    /// Ordered ordinals in the two corresponding content tuples.
    pub route_keys: Box<[u32]>,
    pub weight: ValueId,
    pub target: ContentApplyTarget,
}

#[derive(Clone, Debug, PartialEq)]
pub enum NodeKind {
    Scan {
        /// Query-local identity of this exact connector-read occurrence.
        ///
        /// Two scans may intentionally share one frozen connector relation and
        /// input version. The occurrence keeps their runtime-private
        /// capabilities distinct without changing connector relation identity.
        occurrence: crate::ConnectorReadOccurrenceId,
        relation: Box<Relation>,
        connector_outputs: Box<[(ConnectorColumnReference, ValueId)]>,
        /// Ordered SQL predicates still evaluated at the scan.
        residuals: Box<[RootOrdinal]>,
    },
    /// Retains rows for which every predicate holds.
    ///
    /// The conjunct list is held here rather than folded into one expression so
    /// that predicate count never becomes expression depth, and so that
    /// consumers that reason per conjunct - pushdown, residual responsibility,
    /// runtime-filter placement - read the conjuncts directly instead of
    /// re-splitting a tree. Each predicate is a TruthOnly use; FALSE or NULL
    /// decides rejection. Scheduling must preserve the exact effect and
    /// conditional-domain responsibilities of each occurrence.
    Filter {
        predicates: Box<[RootOrdinal]>,
    },
    Project {
        expressions: Box<[(RootOrdinal, ValueId)]>,
    },
    Aggregate {
        group_by: Box<[(RootOrdinal, ValueId)]>,
        calls: Box<[AggregateCall]>,
        /// Required grouping completion and task-wide output uniqueness.
        /// Call finalization is independent: Complete may emit intermediate
        /// states, while a finalizing call requires Complete. The compiler
        /// must meet this requirement across the selected local DOP.
        grouping: AggregateGrouping,
        /// The groups that exist even without input rows, one per empty
        /// grouping set. Each has a value for every key: NULL, or the Int64
        /// constant that Repeat writes for that set. A row whose keys equal
        /// one of them joins that group.
        empty_groups: Box<[Box<[Option<i64>]>]>,
    },
    HashJoin {
        kind: JoinKind,
        condition: crate::HashJoinCondition<Box<[JoinKey]>, RootOrdinal>,
        build_side: JoinSide,
        distribution: JoinDistribution,
        null_extended: Box<[ValueId]>,
    },
    NestLoopJoin {
        kind: JoinKind,
        distribution: NestLoopJoinDistribution,
        member: Option<crate::NestLoopMember<RootOrdinal>>,
        predicate: Option<RootOrdinal>,
        null_extended: Box<[ValueId]>,
    },
    Sort {
        order_by: Box<[SortExpr]>,
        mode: SortMode,
    },
    TopN {
        order_by: Box<[SortExpr]>,
        limit: u64,
        offset: u64,
        phase: TopNPhase,
        reduction: TopNReduction,
    },
    Limit {
        limit: Option<u64>,
        offset: u64,
        phase: LimitPhase,
    },
    LocalExchange(LocalExchange),
    RowNumber(RowNumberSpec),
    Window(WindowSpec),
    /// Selects rows of successful matches and appends the measure reads.
    RowPattern(crate::RowPatternSpec),
    SetOp {
        kind: SetOperationKind,
        input_mappings: Box<[Box<[ValueId]>]>,
    },
    Values {
        rows: Box<[Box<[RootOrdinal]>]>,
    },
    SystemRelation {
        output_fields: std::sync::Arc<[arrow_schema::FieldRef]>,
        data: crate::SystemRelationData,
    },
    Repeat {
        /// Every key any grouping set may group by, in the order their
        /// presence is written into a grouping id. A key that no set keeps and
        /// a key every set keeps both stand here: the first is not a
        /// `grouping_values` entry only by accident, and the second is not one
        /// at all, so neither list recovers this one.
        rollup_keys: Box<[ValueId]>,
        grouping_sets: Box<[Box<[ValueId]>]>,
        /// Exact replacement for grouping values that can become NULL in at
        /// least one grouping set: `(input, nullable output)`.
        grouping_values: Box<[(ValueId, ValueId)]>,
        grouping_outputs: Box<[GroupingOutput]>,
    },

    GenerateSeries {
        start: RootOrdinal,
        stop: RootOrdinal,
        step: Option<RootOrdinal>,
    },
    TableFunction {
        function: crate::BoundTableFunction,
        arguments: Box<[RootOrdinal]>,
        outputs: Box<[TableFunctionOutput]>,
        left_outer: bool,
    },
    AssertOneRow(RowCountAssertionSpec),
    ChangeEventExpand {
        events: Box<[ChangeEventSpec]>,
        effect_output: ValueId,
    },
    /// Emit the complete file's position shards after all input routes end.
    PositionShard(PositionShardAggregation),
    /// Apply weighted result content and author the Task's delete verification.
    ContentApply(ContentApplySpec),
    /// Appends the connector's partition key with the task's layout spread.
    WriteLayoutKey {
        key_inputs: Box<[ValueId]>,
        output_key: ValueId,
    },
    /// Append the full stored hash of the original grouping tuple.
    PersistentGroupingHash {
        key_inputs: Box<[ValueId]>,
        output_key: ValueId,
        algorithm: novarocks_scalar_types::PartitionHashAlgorithm,
    },
    ExchangeSource {
        edge: EdgeId,
        imports: Box<[(ValueId, ValueId)]>,
    },
    TableWriter {
        target: WriterTarget,
    },
    TableFinish(WriterFinishSpec),
}

/// Borrow of the common grouping and exact aggregate-call contract.
pub type AggregateContractRef<'a> = (&'a [(RootOrdinal, ValueId)], &'a [AggregateCall]);

impl NodeKind {
    /// Authorship is a closed node-family fact, never inferred from values.
    pub const fn summary_authorship(&self) -> Option<crate::SummaryKind> {
        match self {
            Self::ContentApply(_) => Some(crate::SummaryKind::DeleteVerification),
            _ => None,
        }
    }

    /// The one aggregate state contract, shared by ordinary aggregation and
    /// key-budgeted reduction. No separate grouped-TopN binding vocabulary.
    pub fn aggregate_contract(&self) -> Option<AggregateContractRef<'_>> {
        match self {
            Self::Aggregate {
                group_by, calls, ..
            }
            | Self::TopN {
                reduction:
                    TopNReduction::GroupedStates {
                        group_by, calls, ..
                    },
                ..
            } => Some((group_by, calls)),
            // The rows of one call are one group without a key.
            Self::RowPattern(spec) => Some((&[], &spec.calls)),
            _ => None,
        }
    }
    /// Ordered root references stored directly in this node kind.
    pub fn root_references(&self, output: &mut Vec<RootOrdinal>) {
        match self {
            Self::Scan { residuals, .. } => output.extend(residuals.iter().copied()),
            Self::Filter { predicates } => output.extend(predicates.iter().copied()),
            Self::Project { expressions } => {
                output.extend(expressions.iter().map(|(expr, _)| *expr));
            }
            Self::Aggregate {
                group_by, calls, ..
            } => {
                output.extend(group_by.iter().map(|(expression, _)| *expression));
                for call in calls {
                    output.extend(call.arguments.iter().copied());
                    output.extend(call.order_by.iter().map(|item| item.expr));
                }
            }
            Self::HashJoin { condition, .. } => {
                for key in condition
                    .keys()
                    .iter()
                    .chain(condition.scope_keys().into_iter().flatten())
                {
                    output.extend([key.left, key.right]);
                }
                output.extend(*condition.residual());
            }
            Self::NestLoopJoin {
                member, predicate, ..
            } => {
                if let Some(member) = member {
                    output.extend([member.probe, member.build]);
                }
                output.extend(*predicate);
            }
            Self::Sort { order_by, mode } => {
                output.extend(order_by.iter().map(|item| item.expr));
                match mode {
                    SortMode::Global | SortMode::Lanes => {}
                    SortMode::Analytic { partition_by, .. }
                    | SortMode::PartitionTopN { partition_by, .. } => {
                        output.extend(partition_by.iter().map(|item| item.expr));
                    }
                }
            }
            Self::TopN {
                order_by,
                reduction,
                ..
            } => {
                output.extend(order_by.iter().map(|item| item.expr));
                if let TopNReduction::GroupedStates {
                    group_by, calls, ..
                } = reduction
                {
                    output.extend(group_by.iter().map(|(expr, _)| *expr));
                    for call in calls {
                        output.extend(call.arguments.iter().copied());
                        output.extend(call.order_by.iter().map(|item| item.expr));
                    }
                }
            }
            Self::Window(spec) | Self::RowNumber(crate::RowNumberSpec { window: spec, .. }) => {
                output.extend(spec.partition_by.iter().map(|item| item.expr));
                output.extend(spec.order_by.iter().map(|item| item.expr));
                for call in &spec.calls {
                    output.extend(call.arguments.iter().copied());
                    output.extend(call.order_by.iter().map(|item| item.expr));
                    if let Some(frame) = &call.frame {
                        output.extend(crate::window_frame_roots(frame));
                    }
                }
            }
            Self::RowPattern(spec) => {
                for call in &spec.calls {
                    output.extend(call.arguments.iter().copied());
                }
                output.extend(spec.definitions.iter().map(|(_, root)| *root));
            }
            Self::Values { rows } => {
                for row in rows {
                    output.extend(row.iter().copied());
                }
            }
            Self::GenerateSeries { start, stop, step } => {
                output.extend([*start, *stop]);
                output.extend(*step);
            }
            Self::TableFunction { arguments, .. } => output.extend(arguments.iter().copied()),

            Self::ChangeEventExpand { events, .. } => {
                for event in events {
                    output.extend(event.predicate);
                    output.extend(
                        event
                            .assignments
                            .iter()
                            .filter_map(|assignment| assignment.expression),
                    );
                }
            }
            Self::TableFinish(_)
            | Self::SystemRelation { .. }
            | Self::Limit { .. }
            | Self::SetOp { .. }
            | Self::Repeat { .. }
            | Self::AssertOneRow(_)
            | Self::LocalExchange(_)
            | Self::ExchangeSource { .. }
            | Self::PositionShard(_)
            | Self::ContentApply(_)
            | Self::WriteLayoutKey { .. }
            | Self::PersistentGroupingHash { .. }
            | Self::TableWriter { .. } => {}
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct PhysicalNode {
    pub id: NodeId,
    pub inputs: Box<[NodeId]>,
    pub required_inputs: Box<[PhysicalProperties]>,
    pub output_properties: PhysicalProperties,
    pub output: OutputPort,
    pub kind: NodeKind,
    pub expressions: Option<std::sync::Arc<novarocks_expression_types::BoundExprSet>>,
}

impl PhysicalNode {
    /// Ordered outputs on the data port. A summary author also declares its
    /// independent fields in the frozen output, after its data fields.
    pub fn data_output_columns(&self) -> &[ValueId] {
        let width = match &self.kind {
            NodeKind::ContentApply(spec) => spec.weighted_content.len().saturating_add(5),
            _ => self.output.columns.len(),
        };
        // Validation separately rejects an incomplete or oversized declaration.
        &self.output.columns[..width.min(self.output.columns.len())]
    }
}

/// The statement's resolved request and its admissible domain have distinct
/// meanings even when a deployment sets the domain ceiling to the request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PipelineDopRequest {
    pub requested: u32,
    pub domain: PipelineDopDomain,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PipelineDopDomain {
    pub min: u32,
    pub max: u32,
    pub requires_power_of_two: bool,
}

/// Only the number of parallel consumers, never the number of placed workers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PipelineWidth {
    One,
    Many,
}

impl PipelineDopDomain {
    /// Shared by physical planning and submission. A fragment may have a lower
    /// upper bound than the query, or require a power-of-two parallelism.
    pub fn select(self, requested: u32) -> Result<u32, String> {
        if requested == 0 {
            return Err("query pipeline DOP must be positive".to_owned());
        }
        if self.min == 0 || self.max < self.min {
            return Err("fragment pipeline DOP domain is invalid".to_owned());
        }
        let capped = requested.min(self.max);
        let selected = if self.requires_power_of_two {
            1_u32 << capped.ilog2()
        } else {
            capped
        };
        if selected < self.min {
            return Err(format!(
                "fragment pipeline DOP domain {}..={} cannot satisfy requested DOP {requested}",
                self.min, self.max
            ));
        }
        Ok(selected)
    }

    /// Freeze the choice that affects ordering and backpressure, leaving the
    /// numeric width within that class to submission. Call only for a fragment
    /// whose local plan depends on this choice, never for remote routing.
    pub fn freeze_width(self, requested: u32) -> Result<(PipelineWidth, Self), String> {
        Ok(if self.select(requested)? == 1 {
            (PipelineWidth::One, Self { max: 1, ..self })
        } else {
            (
                PipelineWidth::Many,
                Self {
                    min: self.min.max(2),
                    ..self
                },
            )
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum FragmentSink {
    Result,
    RootResult(Box<novarocks_result_types::RootOutputContract>),
    Stream {
        edge: EdgeId,
    },
    Multicast {
        edges: Box<[EdgeId]>,
    },
    Router {
        effect: ValueId,
        routes: Box<[ChangeStreamRoute]>,
    },
    Noop,
}

/// Whether local operators may stop reading inputs after their result is known.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FragmentInputCompletion {
    MayShortCircuit,
    MustDrain,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Fragment {
    id: FragmentId,
    root: NodeId,
    values: BTreeMap<ValueId, ValueDef>,
    nodes: BTreeMap<NodeId, PhysicalNode>,
    sink: FragmentSink,
    summaries: Box<[crate::SummaryOutput]>,
    dop_domain: PipelineDopDomain,
    stage_placement: crate::StagePlacementPolicy,
    input_completion: FragmentInputCompletion,
    runtime_filters: Box<[RuntimeFilterId]>,
    pub(crate) call_requests: crate::FragmentCallRequests,
    pub(crate) calls: crate::FrozenFragmentCalls,
}

impl Fragment {
    pub(crate) fn into_parts(self) -> FragmentParts {
        FragmentParts {
            id: self.id,
            root: self.root,
            values: self.values,
            nodes: self.nodes,
            sink: self.sink,
            summaries: self.summaries,
            dop_domain: self.dop_domain,
            stage_placement: self.stage_placement,
            input_completion: self.input_completion,
            runtime_filters: self.runtime_filters,
            call_requests: self.call_requests,
            calls: self.calls,
        }
    }

    pub const fn id(&self) -> FragmentId {
        self.id
    }

    pub const fn root(&self) -> NodeId {
        self.root
    }

    pub fn values(&self) -> &BTreeMap<ValueId, ValueDef> {
        &self.values
    }

    pub fn unit(&self, node: NodeId) -> Option<&novarocks_expression_types::BoundExprSet> {
        self.nodes.get(&node)?.expressions.as_deref()
    }
    pub fn root_expression(
        &self,
        node: NodeId,
        root: RootOrdinal,
    ) -> Option<&novarocks_expression_types::ExprNode> {
        let unit = self.unit(node)?;
        unit.definition(unit.root(root)?.definition)
    }

    pub fn nodes(&self) -> &BTreeMap<NodeId, PhysicalNode> {
        &self.nodes
    }

    pub const fn sink(&self) -> &FragmentSink {
        &self.sink
    }

    pub const fn input_completion(&self) -> FragmentInputCompletion {
        self.input_completion
    }

    pub fn summaries(&self) -> &[crate::SummaryOutput] {
        &self.summaries
    }

    pub const fn stage_placement(&self) -> &crate::StagePlacementPolicy {
        &self.stage_placement
    }

    pub const fn dop_domain(&self) -> PipelineDopDomain {
        self.dop_domain
    }

    pub const fn call_requests(&self) -> &crate::FragmentCallRequests {
        &self.call_requests
    }

    pub const fn calls(&self) -> &crate::FrozenFragmentCalls {
        &self.calls
    }

    pub fn runtime_filters(&self) -> &[RuntimeFilterId] {
        &self.runtime_filters
    }
}

/// Producer-side delivery of one exact relational CTE output.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CteDeliveryMode {
    Coupled,
    Retained,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EdgeKind {
    Stream,
    CteMulticast(CteDeliveryMode),
    ChangeStreamRouter,
}

impl EdgeKind {
    pub const fn cte_delivery_mode(self) -> Option<CteDeliveryMode> {
        match self {
            Self::CteMulticast(mode) => Some(mode),
            Self::Stream | Self::ChangeStreamRouter => None,
        }
    }
}

/// The original root occurrence positions of one CTE producer. A repeated
/// projection uses the next original occurrence, then aliases the first one.
/// Partition references always use that first occurrence.
pub struct CteRootOccurrences {
    root_width: usize,
    positions: BTreeMap<ValueId, Vec<usize>>,
}

impl CteRootOccurrences {
    pub fn build_observed(
        root_values: &[ValueId],
        work: &mut novarocks_scalar_types::CompileCheckpoints<'_>,
    ) -> Result<Self, novarocks_scalar_types::CompileControlError> {
        let mut positions = BTreeMap::<ValueId, Vec<usize>>::new();
        for (ordinal, &value) in root_values.iter().enumerate() {
            work.step()?;
            positions.entry(value).or_default().push(ordinal);
        }
        Ok(Self {
            positions,
            root_width: root_values.len(),
        })
    }

    /// Resolve the backing for one output occurrence. The local compiler's
    /// index can already include synthesized aliases beyond the original root.
    pub fn input_ordinal(
        positions: &[usize],
        occurrence: usize,
        root_width: usize,
    ) -> Option<usize> {
        positions
            .get(occurrence)
            .filter(|&&ordinal| ordinal < root_width)
            .or_else(|| positions.first())
            .copied()
    }

    /// Return the exact original input union of one projected edge. An empty
    /// set is a row-cardinality-only output. A missing input is an invalid edge.
    pub fn dependency_ordinals_observed(
        &self,
        projection: &[ValueId],
        partitioning: &EdgePartitioning,
        work: &mut novarocks_scalar_types::CompileCheckpoints<'_>,
    ) -> Result<Option<BTreeSet<usize>>, novarocks_scalar_types::CompileControlError> {
        let mut dependencies = BTreeSet::new();
        let mut used = BTreeMap::<ValueId, usize>::new();
        for &value in projection {
            work.step()?;
            let occurrence = used.entry(value).or_default();
            let Some(position) = self.input(value, *occurrence) else {
                return Ok(None);
            };
            dependencies.insert(position);
            *occurrence += 1;
        }
        for value in partitioning
            .source
            .value_references()
            .chain(partitioning.routing_only.iter().map(|(source, _)| *source))
        {
            work.step()?;
            let Some(position) = self.input(value, 0) else {
                return Ok(None);
            };
            dependencies.insert(position);
        }
        Ok(Some(dependencies))
    }

    fn input(&self, value: ValueId, occurrence: usize) -> Option<usize> {
        Self::input_ordinal(self.positions.get(&value)?, occurrence, self.root_width)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EdgeSource {
    pub fragment: FragmentId,
    pub port: crate::FragmentOutputPort,
    pub projection: Box<[ValueId]>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EdgeDestination {
    pub fragment: FragmentId,
    pub node: NodeId,
    /// Ordered `(source value, destination import value)` mapping.
    pub receive_mapping: Box<[(ValueId, ValueId)]>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Edge {
    pub merge_keys: Option<MergeKeys>,
    pub id: EdgeId,
    pub role: crate::OutputRole,
    pub delivery: crate::DeliveryRequirement,
    pub kind: EdgeKind,
    pub source: EdgeSource,
    pub destination: EdgeDestination,
    pub partitioning: EdgePartitioning,
}

/// The same lexicographic order in the sending and receiving value domains.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MergeKeys {
    pub source: Box<[OrderingKey]>,
    pub destination: Box<[OrderingKey]>,
}

impl Edge {
    pub fn input_order(&self) -> ExchangeInputOrder {
        if self.merge_keys.is_some() {
            ExchangeInputOrder::MergeSorted
        } else {
            ExchangeInputOrder::for_output_role(self.role)
        }
    }
}

/// One exchange distribution expressed in both adjacent value domains.
///
/// The sender side names values in the source fragment. The receiver side
/// names the corresponding imported values in the destination fragment.
/// Keeping both forms avoids treating fragment-local `ValueId`s as global.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EdgePartitioning {
    pub source: Distribution,
    /// Multiplicity before this exchange distributes its source rows.
    pub source_multiplicity: RowMultiplicity,
    pub destination: Distribution,
    /// Multiplicity observed by the receiving fragment.
    pub destination_multiplicity: RowMultiplicity,
    /// Ordered (source, destination) values carried after the logical columns.
    /// These values are consumed by exchange routing and never become node inputs.
    pub routing_only: Box<[(ValueId, ValueId)]>,
}

impl EdgePartitioning {
    /// The frozen, routable subset admitted for a demand-driven CTE edge.
    pub fn supports_cte_multicast(&self) -> bool {
        use novarocks_scalar_types::PartitionHashAlgorithm as Hash;
        self.source_multiplicity == RowMultiplicity::SingleCopy
            && self.routing_only.is_empty()
            && (matches!(
                self.source,
                Distribution::Singleton | Distribution::RoundRobin | Distribution::Broadcast
            ) || matches!(&self.source, Distribution::Hash { keys, scheme }
                    if !keys.is_empty()
                        && (scheme.definition.algorithm.is_ordinary_exchange()
                            || scheme.definition.algorithm == Hash::HierarchicalV1)))
    }

    pub fn destination_output_distribution(&self) -> Distribution {
        if self.routing_only.is_empty() {
            self.destination.clone()
        } else {
            Distribution::Unconstrained
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct CutValue {
    pub value: ValueId,
    pub ty: ValueType,
}

#[derive(Clone, Debug, PartialEq)]
pub struct CutImport {
    pub source: CutValue,
    pub destination: ValueId,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ChangeStreamWriterCutField {
    pub token: ConnectorWriteFieldToken,
    pub source: ValueId,
    pub destination: ValueId,
}

/// Symmetric proof carried on both sides of a change-stream edge.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ChangeStreamWriterCut {
    pub route_id: ConnectorWriteRouteId,
    pub write_target_ordinal: WriteTargetOrdinal,
    pub fields: Box<[ChangeStreamWriterCutField]>,
}

/// One writer relation field expressed in both adjacent fragment domains.
#[derive(Clone, Debug, PartialEq)]
pub struct WriterResultCutField {
    pub source: ValueId,
    pub destination: ValueId,
    pub name: Box<str>,
    pub ty: ValueType,
    pub role: WriterRelationFieldRole,
}

/// Symmetric proof that one stream edge carries one complete writer relation.
#[derive(Clone, Debug, PartialEq)]
pub struct WriterResultCut {
    pub write_target_ordinal: WriteTargetOrdinal,
    pub schema_revision: u32,
    pub fields: Box<[WriterResultCutField]>,
}

/// Complete inbound cut supplied with one independently validated fragment.
#[derive(Clone, Debug, PartialEq)]
pub struct InboundFragmentCut {
    pub merge_keys: Box<[OrderingKey]>,
    pub edge: EdgeId,
    pub kind: EdgeKind,
    pub source_fragment: FragmentId,
    pub destination_node: NodeId,
    pub imports: Box<[CutImport]>,
    pub partitioning: EdgePartitioning,
    pub source_port: crate::FragmentOutputPort,
    pub payload: crate::ExchangePayloadContract,
    pub delivery: crate::DeliveryRequirement,
    pub order: ExchangeInputOrder,
}

/// Handoff order required by the exchange consumer, independent of row sort properties.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExchangeInputOrder {
    Unordered,
    OrderedPerStream,
    /// One consumer merges individually ordered sender streams.
    MergeSorted,
}

impl ExchangeInputOrder {
    pub const fn for_output_role(role: crate::OutputRole) -> Self {
        match role {
            crate::OutputRole::PositionShards { .. } => Self::OrderedPerStream,
            crate::OutputRole::Relational
            | crate::OutputRole::ConnectorRoute { .. }
            | crate::OutputRole::WriterResults
            | crate::OutputRole::Summary(_) => Self::Unordered,
        }
    }
}

/// Complete outbound cut supplied with one independently validated fragment.
#[derive(Clone, Debug, PartialEq)]
pub struct OutboundFragmentCut {
    pub order: ExchangeInputOrder,
    pub merge_keys: Box<[OrderingKey]>,
    pub edge: EdgeId,
    pub kind: EdgeKind,
    pub destination_fragment: FragmentId,
    /// The edge's destination ExchangeSource in the destination fragment: the
    /// sender's routing address. FE derives it from the plan edge.
    pub destination_node: NodeId,
    pub projection: Box<[CutValue]>,
    /// Exact source-to-destination value mapping at the peer boundary.
    pub destination_imports: Box<[CutImport]>,
    pub partitioning: EdgePartitioning,
    pub source_port: crate::FragmentOutputPort,
    pub payload: crate::ExchangePayloadContract,
    pub delivery: crate::DeliveryRequirement,
}

/// Which endpoint of one runtime filter a binding identity names.
///
/// A filter has one producer. The consumer index is into that filter's own
/// `consumers`, so a binding identity resolves back to the exact endpoint it
/// was minted for without a second lookup key.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum RuntimeFilterBindingRole {
    Producer,
    Consumer(usize),
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct FragmentCuts {
    pub inbound: Box<[InboundFragmentCut]>,
    pub outbound: Box<[OutboundFragmentCut]>,
    /// Runtime filters projected onto their local endpoints.
    pub runtime_filters: Box<[FragmentRuntimeFilter]>,
}

/// Only endpoints owned by this fragment cross the package boundary.
// Design: ADR-0371 (docs/adr/ADR-0371-bind-runtime-filters-on-fragment-endpoints.md)
#[derive(Clone, Debug, PartialEq)]
pub struct FragmentRuntimeFilter {
    pub id: RuntimeFilterId,
    pub domain: RuntimeFilterDomain,
    /// Absent when the filter is only consumed here.
    pub producer: Option<FragmentRuntimeFilterProducer>,
    pub consumers: Box<[FragmentRuntimeFilterConsumer]>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct FragmentRuntimeFilterProducer {
    pub binding_id: std::num::NonZeroU32,
    pub endpoint: RuntimeFilterEndpoint,
    pub apply_point: RuntimeFilterApplyPoint,
    pub target: RuntimeFilterProducerTarget,
}

#[derive(Clone, Debug, PartialEq)]
pub struct FragmentRuntimeFilterConsumer {
    pub binding_id: std::num::NonZeroU32,
    pub consumer: RuntimeFilterConsumer,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RuntimeFilterNullSemantics {
    NeverMatches,
    NullSafeEqual,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RuntimeFilterOrderKey {
    pub ty: ValueType,
    pub direction: SortDirection,
    pub null_ordering: NullOrdering,
}

#[derive(Clone, Debug, PartialEq)]
pub enum RuntimeFilterDomain {
    Membership {
        ty: ValueType,
        null_semantics: RuntimeFilterNullSemantics,
    },
    Ordered {
        key: RuntimeFilterOrderKey,
        inclusive: bool,
        comparator: novarocks_scalar_types::OrderedComparisonAlgorithm,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RuntimeFilterApplyPoint {
    NodeInput { input_ordinal: u32 },
    NodeOutput,
    ScanSource,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RuntimeFilterProducerTarget {
    /// Complete right-build existence at the exact singleton LeftSemi join.
    /// The Boolean artifact has no value slot on the build input.
    JoinBuildPresence,
    /// The build side of one equality key of the producer's own hash join.
    JoinBuildKey {
        key_ordinal: u32,
    },
    ContentDemand {
        content_ordinal: u32,
    },
    AggregateTopNKey {
        group_key_ordinal: u32,
        /// Exact TopN whose monotonic bound is contributed by this
        /// aggregate. The validator replays the parent/key/order proof rather
        /// than trusting planner placement.
        topn: NodeId,
        phase: TopNPhase,
        order_key_ordinal: u32,
        limit: u64,
        offset: u64,
        direction: crate::SortDirection,
        null_ordering: crate::NullOrdering,
    },
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum RuntimeFilterArtifactCapability {
    Membership,
    OrderedRange,
    EmptyDomain,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LateApplyGranularity {
    Row,
    Batch,
    RowGroup,
    Split,
    File,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RuntimeFilterConsumerActivation {
    BlockingSnapshot,
    /// Start without the filter, then install its one final snapshot only for
    /// work that has not crossed the named scheduling boundary.
    StartUnfilteredThenApplyComplete {
        late_apply: LateApplyGranularity,
    },
    /// Remain runnable while installing every monotonic update at the named
    /// scheduling boundary. There is no complete snapshot admission barrier.
    NonBlockingLive {
        late_apply: LateApplyGranularity,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RuntimeFilterConsumerTarget {
    /// Gate an exclusive probe scan on the exact complete build's presence.
    /// No connector field is named. The FE owns this mandatory activation.
    RequiredScopeScan,
    /// The probe side of the producer's equality key, at the same hash join.
    JoinProbeKey,
    /// One scan column that feeds the probe side of the producer's equality key.
    ScanField,
    /// Skip scan units by the group key's current ordered bound.
    AggregateTopNScan,
    /// Read only target rows whose content the refresh changes.
    ContentDemandScan,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RuntimeFilterProducer {
    pub endpoint: RuntimeFilterEndpoint,
    pub apply_point: RuntimeFilterApplyPoint,
    pub target: RuntimeFilterProducerTarget,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RuntimeFilterEndpoint {
    pub fragment: FragmentId,
    pub node: NodeId,
    pub values: Box<[ValueId]>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RuntimeFilterConsumer {
    pub endpoint: RuntimeFilterEndpoint,
    pub apply_point: RuntimeFilterApplyPoint,
    pub capabilities: Box<[RuntimeFilterArtifactCapability]>,
    pub activation: RuntimeFilterConsumerActivation,
    pub target: RuntimeFilterConsumerTarget,
}

impl RuntimeFilterConsumer {
    /// This scan waits for coordinator authorization before opening its split source.
    /// Its original cut names the scan, with no connector column or task-local
    /// consumer binding.
    pub const fn is_required_scope_scan(&self) -> bool {
        matches!(self.target, RuntimeFilterConsumerTarget::RequiredScopeScan)
    }

    /// Exclude source activation gates from the connector's column projection.
    /// The ordinary filter's exact endpoint width is checked by its consumers.
    pub const fn constrains_connector_scan_value(&self) -> bool {
        matches!(self.apply_point, RuntimeFilterApplyPoint::ScanSource)
            && !self.is_required_scope_scan()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RuntimeFilterPolicy {
    /// Maximum encoded size of one producer handoff. A JoinBuildKey contributes
    /// one complete task result. Other sources contribute individual batches.
    pub max_contribution_bytes: u64,
    /// Maximum materialized BE artifact bytes, independent of logical feedback.
    /// A RequiredScopeScan projects unavailability through its original failure port.
    pub max_artifact_bytes: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RuntimeFilter {
    pub id: RuntimeFilterId,
    pub domain: RuntimeFilterDomain,
    pub producer: RuntimeFilterProducer,
    pub consumers: Box<[RuntimeFilterConsumer]>,
    pub policy: RuntimeFilterPolicy,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PlanAnnotation {
    pub subject: AnnotationSubject,
    pub key: Box<str>,
    pub value: Box<str>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AnnotationSubject {
    Plan,
    Fragment(FragmentId),
    Node(FragmentId, NodeId),
    Value(FragmentId, ValueId),
}

/// Complete immutable final physical plan.
#[derive(Clone, Debug)]
pub struct PhysicalPlan {
    constants: crate::ConstantPools,
    parameters: SemanticParameters,
    version: PlanVersionId,
    fragments: BTreeMap<FragmentId, Fragment>,
    edges: BTreeMap<EdgeId, Edge>,
    write_layouts:
        BTreeMap<(FragmentId, NodeId), novarocks_connector_types::ConnectorWriteLayoutRecipeDraft>,
    runtime_filters: BTreeMap<RuntimeFilterId, RuntimeFilter>,
    result_port: Option<ResultPort>,
    annotations: Box<[PlanAnnotation]>,
}

impl PhysicalPlan {
    pub fn constants(&self) -> &crate::ConstantPools {
        &self.constants
    }

    /// The sole immutable parameter-value authority for this plan.
    pub const fn parameters(&self) -> &SemanticParameters {
        &self.parameters
    }

    /// Freeze the final root purpose once the application has resolved the
    /// ordered render or domain facts. The complete plan is revalidated.
    pub fn with_root_output(
        mut self,
        contract: novarocks_result_types::RootOutputContract,
    ) -> Result<Self, crate::ValidationErrors> {
        let mut errors = crate::validation::ValidationContext::new();
        let fragment = self
            .result_port
            .as_ref()
            .and_then(|port| self.fragments.get_mut(&port.fragment));
        match fragment {
            Some(fragment) if matches!(fragment.sink, FragmentSink::Result) => {
                fragment.sink = FragmentSink::RootResult(Box::new(contract));
            }
            _ => errors.push(crate::ValidationError::new(
                "result_port",
                "root purpose requires exactly one unfrozen result sink",
            )),
        }
        if !errors.is_empty() {
            return Err(crate::ValidationErrors::from_collector(errors));
        }
        crate::validate_plan(&self)?;
        Ok(self)
    }

    pub const fn version(&self) -> PlanVersionId {
        self.version
    }

    pub fn fragments(&self) -> &BTreeMap<FragmentId, Fragment> {
        &self.fragments
    }

    pub fn edges(&self) -> &BTreeMap<EdgeId, Edge> {
        &self.edges
    }

    pub fn write_layouts(
        &self,
    ) -> &BTreeMap<(FragmentId, NodeId), novarocks_connector_types::ConnectorWriteLayoutRecipeDraft>
    {
        &self.write_layouts
    }

    pub fn runtime_filters(&self) -> &BTreeMap<RuntimeFilterId, RuntimeFilter> {
        &self.runtime_filters
    }

    pub const fn result_port(&self) -> Option<&ResultPort> {
        self.result_port.as_ref()
    }

    pub fn annotations(&self) -> &[PlanAnnotation] {
        &self.annotations
    }
}

pub(crate) struct PhysicalPlanParts {
    pub constants: crate::ConstantPools,
    pub parameters: SemanticParameters,

    pub version: PlanVersionId,
    pub fragments: BTreeMap<FragmentId, Fragment>,
    pub edges: BTreeMap<EdgeId, Edge>,
    pub write_layouts:
        BTreeMap<(FragmentId, NodeId), novarocks_connector_types::ConnectorWriteLayoutRecipeDraft>,
    pub runtime_filters: BTreeMap<RuntimeFilterId, RuntimeFilter>,
    pub result_port: Option<ResultPort>,
    pub annotations: Box<[PlanAnnotation]>,
}

impl From<PhysicalPlanParts> for PhysicalPlan {
    fn from(parts: PhysicalPlanParts) -> Self {
        Self {
            constants: parts.constants,
            parameters: parts.parameters,

            version: parts.version,
            fragments: parts.fragments,
            edges: parts.edges,
            write_layouts: parts.write_layouts,
            runtime_filters: parts.runtime_filters,
            result_port: parts.result_port,
            annotations: parts.annotations,
        }
    }
}

pub(crate) struct FragmentParts {
    pub id: FragmentId,
    pub root: NodeId,
    pub values: BTreeMap<ValueId, ValueDef>,
    pub nodes: BTreeMap<NodeId, PhysicalNode>,
    pub sink: FragmentSink,
    pub summaries: Box<[crate::SummaryOutput]>,
    pub dop_domain: PipelineDopDomain,
    pub stage_placement: crate::StagePlacementPolicy,
    pub input_completion: FragmentInputCompletion,
    pub runtime_filters: Box<[RuntimeFilterId]>,
    pub call_requests: crate::FragmentCallRequests,
    pub calls: crate::FrozenFragmentCalls,
}

impl From<FragmentParts> for Fragment {
    fn from(parts: FragmentParts) -> Self {
        Self {
            id: parts.id,
            root: parts.root,
            values: parts.values,
            nodes: parts.nodes,
            sink: parts.sink,
            summaries: parts.summaries,
            dop_domain: parts.dop_domain,
            stage_placement: parts.stage_placement,
            input_completion: parts.input_completion,
            runtime_filters: parts.runtime_filters,
            call_requests: parts.call_requests,
            calls: parts.calls,
        }
    }
}
