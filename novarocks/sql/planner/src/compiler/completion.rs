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

//! Pure completion boundary for one immutable physical plan.
//!
//! The compiler publishes closed, typed value requests. The application
//! answers one exact batch with frozen values and returns the opaque
//! [`SqlCompilation`] to [`SqlCompiler::finish`]. Runtime handles, connector
//! instances, leases, encoders, schedulers and I/O callbacks cannot cross this
//! module's public boundary.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt;

use novarocks_catalog_types::naming::TableIdentity;
use novarocks_connector_api::connector::read_stack::negotiation::ReadPushdownDisposition;
use novarocks_connector_types::StatisticsMetric;
use novarocks_connector_types::{ConnectorCodecCategory, ConnectorEncodedPayload};
use novarocks_connector_types::{
    ConnectorExpression, ConnectorFunctionName, ConnectorValueType, Constraint, TupleDomain,
};
use novarocks_connector_types::{ConnectorReadBinding, ConnectorReadRelationKind};
use novarocks_physical_plan::{
    ConnectorColumnReference, ConnectorReadOccurrenceId, ConnectorReadReference, NullOrdering,
    PlanVersionId, SortDirection, ValueType,
};
use novarocks_scalar_types::{BucketLayoutAlgorithm, PartitionHashAlgorithm};

#[cfg(test)]
use novarocks_physical_plan::PlanBuilder;

use super::{SqlAuthoredPhysicalPlan, SqlCompileError, SqlCompiler};
use crate::binding::SqlTableBindingId;
use crate::catalog::{ResolvedAnalyzerTable, SqlViewDefinition, TableLookupMode};
use crate::compiler::mv_rewrite::SqlMvRewriteDefinitionFacts;
use crate::explain::ExplainLevel;
use crate::planner::distributed::build::LoweredSqlPhysicalDraft;
use crate::planner::table::{SqlScanKind, SqlTableVersionSelector};
use crate::planning::catalog::MetadataTableKind;
use crate::planning::dml::DmlStatisticsEvidence;

// Design: ADR-0374 (docs/adr/ADR-0374-keep-sql-completion-independent-of-estimated-batch-bytes.md)
/// UEA-4 completion limits shared by every physical-plan producer.
pub const DEFAULT_COMPLETION_LIMITS: CompletionLimits = CompletionLimits {
    // Ten fixed phases: initial catalog, relation policies, read authorization,
    // table changes, sequence arguments, MV discovery, statistics,
    // unary relations, selected joins and final connector inputs.
    // Catalog follow-ups that discover new dependencies are counted separately.
    max_rounds: 10,
    max_distinct_needs: 4096,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CompletionLimits {
    /// Fixed compiler phases; proven new catalog-discovery rounds are separate.
    pub max_rounds: u32,
    pub max_distinct_needs: u32,
}

impl CompletionLimits {
    pub fn try_new(
        max_rounds: u32,
        max_distinct_needs: u32,
    ) -> Result<Self, CompletionProtocolError> {
        if max_rounds == 0 {
            return Err(CompletionProtocolError::InvalidLimit("rounds"));
        }
        if max_distinct_needs == 0 {
            return Err(CompletionProtocolError::InvalidLimit("distinct needs"));
        }
        Ok(Self {
            max_rounds,
            max_distinct_needs,
        })
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CompletionUsage {
    pub rounds: u32,
    pub distinct_needs: u32,
}

/// Compiler-minted identity of one need occurrence.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct CompileNeedId(u32);

impl CompileNeedId {
    pub const fn get(self) -> u32 {
        self.0
    }

    pub(super) const fn new(value: u32) -> Self {
        Self(value)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NeedKind {
    RelationArgument,
    RelationAccess,
    TableChanges,
    CatalogRelation,
    Statistics,
    MaterializedView,
    ConnectorRelation,
    ConnectorRead,
    ConnectorInputs,
}

/// Exact analyzer lookup surface. Metadata-table lookup is a distinct owner
/// call and never hides in a table-name suffix convention.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CatalogLookupTarget {
    SystemTable,
    Table { mode: TableLookupMode },
    IcebergMetadata { kind: MetadataTableKind },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogRelationNeed {
    origin: Option<std::sync::Arc<CatalogRelationNeed>>,
    pub(super) policy: Option<Box<super::RelationPolicyRequest>>,
    id: CompileNeedId,
    relation: TableIdentity,
    target: CatalogLookupTarget,
    local_view_shadow: bool,
    definition_context: bool,
    subject: super::CheckSubject,
    allow_fresh_mv_storage: bool,
    selection: Option<Box<CatalogTableSelection>>,
    quoted_metadata_binding: Option<Box<novarocks_connector_types::LocalConnectorBindingKey>>,
}

mod period;
pub(super) use period::{CatalogTableSelection, PeriodKey};

impl CatalogRelationNeed {
    /// Keep period expressions, their evaluated constants and the checking
    /// subject together. Only interpret the suffix in the terminal catalog.
    pub fn at_catalog(
        &self,
        binding: &novarocks_connector_types::LocalConnectorBindingKey,
        connector: &str,
    ) -> Result<Self, super::SqlCompileError> {
        let mut selected = self.clone();
        selected.origin = Some(std::sync::Arc::new(self.clone()));
        selected.relation.catalog = binding.catalog_name.as_str().to_owned();
        selected.local_view_shadow = false;
        selected.allow_fresh_mv_storage = false;
        if connector == "hive"
            && let Some(version) = self.version()
        {
            return Err(crate::analyze_error::AnalyzeError::unsupported_query_shape(
                "This connector does not support versioned tables",
                version.span,
            )
            .into());
        }
        if connector == "iceberg"
            && let Some((base, suffix)) = self.relation.table.rsplit_once('$')
            && !base.is_empty()
            && !base.contains(['$', '@'])
            && let Ok(kind) = MetadataTableKind::parse(suffix)
        {
            if let Some(version) = self.version() {
                return Err(crate::analyze_error::AnalyzeError::unsupported_query_shape(
                    "time travel is not supported on metadata relations",
                    version.span,
                )
                .into());
            }
            selected.relation.table = base.to_owned();
            selected.target = CatalogLookupTarget::IcebergMetadata {
                kind: kind.connector_kind(),
            };
            selected.quoted_metadata_binding = Some(Box::new(binding.clone()));
        }
        Ok(selected)
    }

    pub fn policy_request(&self) -> Option<&super::RelationPolicyRequest> {
        self.policy.as_deref()
    }

    pub fn try_new(
        id: CompileNeedId,
        relation: TableIdentity,
        target: CatalogLookupTarget,
    ) -> Result<Self, CompletionProtocolError> {
        validate_relation_identity(&relation)?;
        Ok(Self {
            id,
            relation,
            target,
            local_view_shadow: false,
            definition_context: false,
            subject: super::CheckSubject::Statement,
            allow_fresh_mv_storage: false,
            policy: None,
            selection: None,
            origin: None,
            quoted_metadata_binding: None,
        })
    }

    pub(super) fn with_fresh_mv_storage(mut self) -> Self {
        // Exact name resolution inside a saved definition does not change
        // whether the requested relation will be read by the user's query.
        self.allow_fresh_mv_storage =
            matches!(self.target, CatalogLookupTarget::Table { .. }) && self.version().is_none();
        self
    }

    pub const fn allows_fresh_mv_storage(&self) -> bool {
        self.allow_fresh_mv_storage
    }

    pub(super) fn with_subject(mut self, subject: super::CheckSubject) -> Self {
        self.subject = subject;
        self
    }

    pub(super) fn in_definition_context(mut self) -> Self {
        self.definition_context = matches!(self.target, CatalogLookupTarget::Table { .. });
        self
    }

    /// Origin of this lookup, independent of statement and publication ownership.
    pub const fn subject(&self) -> &super::CheckSubject {
        &self.subject
    }

    pub const fn is_definition_context(&self) -> bool {
        self.definition_context
    }

    pub(super) fn with_local_view_shadow(mut self) -> Self {
        assert!(matches!(self.target, CatalogLookupTarget::Table { .. }));
        self.local_view_shadow = true;
        self
    }

    pub(super) fn with_quoted_metadata_binding(
        mut self,
        binding: Option<novarocks_connector_types::LocalConnectorBindingKey>,
    ) -> Self {
        if let Some(binding) = binding {
            assert!(matches!(
                self.target,
                CatalogLookupTarget::IcebergMetadata { .. }
            ));
            assert_eq!(binding.catalog_name(), self.relation.catalog);
            self.quoted_metadata_binding = Some(Box::new(binding));
        }
        self
    }

    pub fn quoted_metadata_binding(
        &self,
    ) -> Option<&novarocks_connector_types::LocalConnectorBindingKey> {
        self.quoted_metadata_binding.as_deref()
    }

    pub(super) fn with_selection(mut self, selection: Option<CatalogTableSelection>) -> Self {
        self.selection = selection.map(Box::new);
        self
    }

    pub fn version(&self) -> Option<&novarocks_sql_parser::ast::QueryPeriod> {
        self.selection.as_ref().map(|selection| &selection.version)
    }

    /// Semantic reference selection is a fact even when it rejects the
    /// request. Defer that refusal to its real analysis boundary so a saved
    /// body retains INVALID_VIEW and its original inner cause. Connector I/O
    /// and control failures are not answers to this pure operation.
    pub fn resolve_time_travel(
        &self,
        metadata: &crate::planning::catalog::SqlTimeTravelReferenceMetadataFacts,
    ) -> Result<CatalogTimeTravelResolution, CompletionProtocolError> {
        let Some(version) = self.version() else {
            return Err(CompletionProtocolError::InvalidNeed {
                id: self.id,
                reason: "Current relation has no time travel request",
            });
        };
        let selection = self
            .selection_key()
            .ok_or(CompletionProtocolError::InvalidNeed {
                id: self.id,
                reason: "Timestamp request has not been evaluated",
            })?;
        self.selected_history(
            crate::planning::catalog::resolve_time_travel_snapshot_binding(
                version,
                selection,
                metadata,
                &self.relation.fqn(),
            ),
        )
    }

    /// Keep the original, evaluated request distinct from the exact snapshot
    /// selected by the connector. Storage failures are not selection facts.
    pub fn resolve_native_history(
        &self,
        id: Option<i64>,
    ) -> Result<CatalogTimeTravelResolution, CompletionProtocolError> {
        let (Some(version), Some(selection)) = (self.version(), self.selection_key()) else {
            return Err(CompletionProtocolError::InvalidNeed {
                id: self.id,
                reason: "historical request has no evaluated selector",
            });
        };
        self.selected_history(
            crate::planning::catalog::SqlTimeTravelSnapshotBindingFacts::native_history(
                version,
                selection,
                id,
                &self.relation.fqn(),
            ),
        )
    }

    fn selected_history(
        &self,
        answer: Result<
            crate::planning::catalog::SqlTimeTravelSnapshotBindingFacts,
            crate::analyze_error::AnalyzeError,
        >,
    ) -> Result<CatalogTimeTravelResolution, CompletionProtocolError> {
        match answer {
            Ok(binding) => Ok(CatalogTimeTravelResolution::Selected(binding)),
            Err(error) => Ok(CatalogTimeTravelResolution::Rejected(Box::new(
                CatalogRelationFact {
                    id: self.id,
                    relation: self.relation.clone(),
                    target: self.target,
                    local_view_shadow: self.local_view_shadow,
                    definition_context: self.definition_context,
                    subject: self.subject.clone(),
                    selection: self.selection.clone(),
                    quoted_metadata_binding: None,
                    origin: self.origin.clone(),
                    view_qualifications: None,
                    policy_caller: None,
                    view_owner: None,
                    selected_snapshot: None,
                    outcome: CatalogRelationOutcome::SelectionRefused(Box::new(error)),
                },
            ))),
        }
    }

    pub fn selection_key(&self) -> Option<&crate::planning::catalog::SqlTimeTravelSelection> {
        self.selection
            .as_ref()
            .and_then(|selection| selection.key.as_ref())
    }

    pub(super) fn period_key(&self) -> Option<PeriodKey> {
        self.selection
            .as_ref()
            .map(|selection| selection.request.clone())
    }

    /// Only an implicit root catalog lookup can select the local view snapshot.
    pub const fn allows_local_view_shadow(&self) -> bool {
        self.local_view_shadow
    }

    pub const fn id(&self) -> CompileNeedId {
        self.id
    }

    pub const fn relation(&self) -> &TableIdentity {
        &self.relation
    }

    pub const fn target(&self) -> CatalogLookupTarget {
        self.target
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StatisticsNeed {
    join_estimate: bool,
    id: CompileNeedId,
    binding: SqlTableBindingId,
    metrics: Box<[StatisticsMetric]>,
}

impl StatisticsNeed {
    pub(super) fn with_join_estimate(mut self, enabled: bool) -> Self {
        self.join_estimate = enabled;
        self
    }
    pub fn needs_join_estimate(&self) -> bool {
        self.join_estimate
    }

    pub(super) fn try_new(
        id: CompileNeedId,
        binding: SqlTableBindingId,
        metrics: impl Into<Box<[StatisticsMetric]>>,
    ) -> Result<Self, CompletionProtocolError> {
        let metrics = metrics.into();
        if metrics.is_empty() {
            return Err(CompletionProtocolError::InvalidNeed {
                id,
                reason: "statistics need has no metric",
            });
        }
        if metrics.iter().collect::<BTreeSet<_>>().len() != metrics.len() {
            return Err(CompletionProtocolError::InvalidNeed {
                id,
                reason: "statistics need repeats a metric",
            });
        }
        Ok(Self {
            join_estimate: false,
            id,
            binding,
            metrics,
        })
    }

    pub const fn id(&self) -> CompileNeedId {
        self.id
    }

    pub const fn binding(&self) -> SqlTableBindingId {
        self.binding
    }

    pub fn metrics(&self) -> &[StatisticsMetric] {
        &self.metrics
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MaterializedViewNeed {
    id: CompileNeedId,
    referenced_relations: Box<[TableIdentity]>,
}

impl MaterializedViewNeed {
    pub(super) fn try_new(
        id: CompileNeedId,
        referenced_relations: impl Into<Box<[TableIdentity]>>,
    ) -> Result<Self, CompletionProtocolError> {
        let referenced_relations = referenced_relations.into();
        for relation in referenced_relations.iter() {
            validate_relation_identity(relation)?;
        }
        if referenced_relations.is_empty() {
            return Err(CompletionProtocolError::InvalidNeed {
                id,
                reason: "materialized-view need has no referenced relation",
            });
        }
        if referenced_relations.iter().collect::<HashSet<_>>().len() != referenced_relations.len() {
            return Err(CompletionProtocolError::InvalidNeed {
                id,
                reason: "materialized-view need repeats a relation",
            });
        }
        Ok(Self {
            id,
            referenced_relations,
        })
    }

    pub const fn id(&self) -> CompileNeedId {
        self.id
    }

    pub fn referenced_relations(&self) -> &[TableIdentity] {
        &self.referenced_relations
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ConnectorPredicateOccurrenceId(u32);

impl ConnectorPredicateOccurrenceId {
    pub const fn get(self) -> u32 {
        self.0
    }

    pub(super) const fn new(value: u32) -> Self {
        Self(value)
    }
}

#[derive(Clone, PartialEq)]
pub struct ConnectorReadColumnNeed {
    pub(super) row_paths: Vec<Vec<usize>>,
    pub(super) row_count: bool,
    ordinal: u32,
    relation_column_index: Option<u32>,
    name: Box<str>,
    engine_type: ValueType,
    connector_type: ConnectorValueType,
}

impl ConnectorReadColumnNeed {
    pub(super) fn try_new(
        ordinal: u32,
        name: impl Into<Box<str>>,
        engine_type: ValueType,
        connector_type: ConnectorValueType,
    ) -> Result<Self, CompletionProtocolError> {
        let name = name.into();
        if name.trim().is_empty() {
            return Err(CompletionProtocolError::InvalidConnectorReadColumn { ordinal });
        }
        if !novarocks_connector_types::connector_type_accepts_value_type(
            connector_type,
            &engine_type,
        ) {
            return Err(CompletionProtocolError::ConnectorReadColumnTypeMismatch { ordinal });
        }
        Ok(Self {
            ordinal,
            row_paths: Vec::new(),
            row_count: false,
            relation_column_index: None,
            name,
            engine_type,
            connector_type,
        })
    }

    pub const fn ordinal(&self) -> u32 {
        self.ordinal
    }

    /// Observed ROW fields in root-relative ordinal order. Empty means the whole value.
    pub fn row_paths(&self) -> &[Vec<usize>] {
        &self.row_paths
    }

    pub fn is_row_count(&self) -> bool {
        self.row_count
    }

    /// Position in the original relation, before projection or output aliasing.
    pub const fn relation_column_index(&self) -> Option<u32> {
        self.relation_column_index
    }

    pub(super) const fn with_relation_column_index(mut self, index: u32) -> Self {
        self.relation_column_index = Some(index);
        self
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub const fn engine_type(&self) -> &ValueType {
        &self.engine_type
    }

    pub const fn connector_type(&self) -> ConnectorValueType {
        self.connector_type
    }

    #[cfg(test)]
    pub(crate) fn for_test(
        ordinal: u32,
        name: impl Into<Box<str>>,
        engine_type: ValueType,
        connector_type: ConnectorValueType,
    ) -> Self {
        Self::try_new(ordinal, name, engine_type, connector_type)
            .expect("test connector column need must be valid")
    }
}

pub(super) use novarocks_connector_types::connector_type_for_arrow as connector_type_for_engine;

impl fmt::Debug for ConnectorReadColumnNeed {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConnectorReadColumnNeed")
            .field("ordinal", &self.ordinal)
            .field("name_bytes", &self.name.len())
            .field("nullable", &self.engine_type.nullable())
            .field("connector_type", &self.connector_type)
            .finish()
    }
}

/// Exact value-only operation by which the application must freeze a relation.
///
/// Every variant maps to one connector metadata call. In particular, a change
/// window and a pinned file set cannot collapse into a generic table read.
#[derive(Clone, PartialEq)]
pub enum ConnectorReadRelationNeed {
    Data {
        relation: TableIdentity,
        version: ConnectorReadVersionNeed,
    },
    FrozenInputSet {
        relation: TableIdentity,
        version: ConnectorReadVersionNeed,
    },
    Metadata {
        relation: TableIdentity,
        kind: MetadataTableKind,
        version: ConnectorReadVersionNeed,
    },
    Delta {
        relation: TableIdentity,
        from_snapshot_id: i64,
        to_snapshot_id: i64,
    },
    TableFunction {
        relation: TableIdentity,
    },
    TableChanges {
        relation: TableIdentity,
        occurrence: novarocks_sql_parser::Span,
        start_snapshot_id: i64,
        end_snapshot_id: i64,
    },
    MvTarget {
        relation: TableIdentity,
        target_table_uuid: String,
        target_snapshot_id: Option<i64>,
        use_affected_partitions: bool,
    },
    MvContentTarget {
        relation: TableIdentity,
        target_table_uuid: String,
        target_snapshot_id: i64,
    },
    PinnedFileSet {
        relation: TableIdentity,
    },
}

/// Which admission-frozen input one connector read names.
///
/// Timestamp-based selectors are resolved by admission before a read is
/// requested, so the compiler receives only a current or exact snapshot input.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorReadVersionNeed {
    Current,
    Snapshot(i64),
    /// Rows of one snapshot, read through the given schema of the table.
    ///
    /// ANALYZE names both because a schema change creates no snapshot, so the
    /// snapshot's own schema can lack a column the statement measures.
    SnapshotInSchema {
        snapshot_id: i64,
        schema_id: i32,
    },
}

fn connector_version_need(value: SqlTableVersionSelector) -> ConnectorReadVersionNeed {
    match value {
        SqlTableVersionSelector::Current => ConnectorReadVersionNeed::Current,
        SqlTableVersionSelector::Snapshot(snapshot_id) => {
            ConnectorReadVersionNeed::Snapshot(snapshot_id)
        }
    }
}

impl ConnectorReadRelationNeed {
    pub const fn relation(&self) -> &TableIdentity {
        match self {
            Self::Data { relation, .. }
            | Self::FrozenInputSet { relation, .. }
            | Self::Metadata { relation, .. }
            | Self::Delta { relation, .. }
            | Self::TableFunction { relation }
            | Self::TableChanges { relation, .. }
            | Self::MvTarget { relation, .. }
            | Self::MvContentTarget { relation, .. }
            | Self::PinnedFileSet { relation } => relation,
        }
    }

    pub const fn relation_kind(&self) -> ConnectorReadRelationKind {
        match self {
            Self::Data { .. }
            | Self::FrozenInputSet { .. }
            | Self::PinnedFileSet { .. }
            | Self::MvTarget { .. }
            | Self::MvContentTarget { .. } => ConnectorReadRelationKind::Table,
            Self::Metadata { .. } => ConnectorReadRelationKind::SystemTable,
            Self::Delta { .. } => ConnectorReadRelationKind::ChangeWindow,
            Self::TableFunction { .. } | Self::TableChanges { .. } => {
                ConnectorReadRelationKind::TableFunction
            }
        }
    }
}

impl fmt::Debug for ConnectorReadRelationNeed {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let relation = self.relation();
        let mut debug = formatter.debug_struct("ConnectorReadRelationNeed");
        debug
            .field("kind", &self.relation_kind())
            .field("catalog_bytes", &relation.catalog.len())
            .field("namespace_bytes", &relation.namespace.len())
            .field("table_bytes", &relation.table.len());
        match self {
            Self::Data { version, .. } | Self::FrozenInputSet { version, .. } => {
                debug.field("version", version);
            }
            Self::Metadata { kind, version, .. } => {
                debug.field("metadata_kind", kind).field("version", version);
            }
            Self::Delta {
                from_snapshot_id,
                to_snapshot_id,
                ..
            } => {
                debug
                    .field("from_snapshot_id", from_snapshot_id)
                    .field("to_snapshot_id", to_snapshot_id);
            }
            Self::TableFunction { .. } => {}
            Self::TableChanges {
                occurrence,
                start_snapshot_id,
                end_snapshot_id,
                ..
            } => {
                debug
                    .field("occurrence", occurrence)
                    .field("start_snapshot_id", start_snapshot_id)
                    .field("end_snapshot_id", end_snapshot_id);
            }
            Self::MvTarget {
                target_snapshot_id,
                use_affected_partitions,
                ..
            } => {
                debug
                    .field("target_snapshot_id", target_snapshot_id)
                    .field("use_affected_partitions", use_affected_partitions);
            }
            Self::MvContentTarget {
                target_snapshot_id, ..
            } => {
                debug.field("content_target_snapshot_id", target_snapshot_id);
            }
            Self::PinnedFileSet { .. } => {}
        }
        debug.finish()
    }
}

#[derive(Clone, PartialEq)]
pub struct ConnectorReadPredicateNeed {
    occurrence: ConnectorPredicateOccurrenceId,
    constraint: Constraint<u32>,
    extraction_exact: bool,
    exact_eligible: bool,
}

impl ConnectorReadPredicateNeed {
    pub(super) const fn new(
        occurrence: ConnectorPredicateOccurrenceId,
        constraint: Constraint<u32>,
        extraction_exact: bool,
        exact_eligible: bool,
    ) -> Self {
        Self {
            occurrence,
            constraint,
            extraction_exact,
            exact_eligible,
        }
    }

    /// Whether the translated domain represents the original TRUE set.
    pub const fn extraction_exact(&self) -> bool {
        self.extraction_exact
    }

    pub const fn exact_eligible(&self) -> bool {
        self.exact_eligible
    }

    pub const fn occurrence(&self) -> ConnectorPredicateOccurrenceId {
        self.occurrence
    }

    pub const fn constraint(&self) -> &Constraint<u32> {
        &self.constraint
    }
}

impl fmt::Debug for ConnectorReadPredicateNeed {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConnectorReadPredicateNeed")
            .field("occurrence", &self.occurrence)
            .field("extraction_exact", &self.extraction_exact)
            .field("exact_eligible", &self.exact_eligible)
            .field(
                "summary_columns",
                &self.constraint.summary().columns().count(),
            )
            .field(
                "expression_nodes",
                &connector_expression_node_count(self.constraint.expression()),
            )
            .finish()
    }
}

/// One post-order proposal. Inputs can refer to an earlier accepted
/// relation in this batch or in the previous planning phase.
#[derive(Clone, Debug, PartialEq)]
pub enum RelationRequest {
    Base {
        /// Request complete fixed tuples for an eligible aggregation only.
        discrete_predicates: bool,
        read: Box<ConnectorReadNeed>,
        estimate: novarocks_connector_types::relation::RelationEstimate,
    },
    Apply {
        inputs: Vec<CompileNeedId>,
        proposal: novarocks_connector_types::relation::RelationProposal,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct ConnectorRelationNeed {
    pub id: CompileNeedId,
    pub request: RelationRequest,
}

#[derive(Clone, Debug)]
pub struct ConnectorRelationFact {
    pub statistics: novarocks_connector_types::SelectionStatistics,
    pub id: CompileNeedId,
    pub discrete_predicates: Option<novarocks_connector_types::relation::DiscretePredicates>,
    pub guarantee: Option<novarocks_connector_types::relation::RelationGuarantee>,
    pub estimate: novarocks_connector_types::relation::RelationEstimate,
}

impl ConnectorRelationFact {
    pub fn declined(need: &ConnectorRelationNeed) -> Self {
        Self {
            id: need.id,
            statistics: Default::default(),
            discrete_predicates: None,
            guarantee: None,
            estimate: Default::default(),
        }
    }
}

/// Static connector negotiation input. No runtime connector capability enters it.
#[derive(Clone, PartialEq)]
pub struct ConnectorReadNeed {
    pub(super) remote_operations: Vec<&'static str>,
    pub(super) estimate_origin: novarocks_connector_types::relation::EstimateOrigin,
    pub(super) selected_relation: Option<CompileNeedId>,
    pub(super) selection_statistics: bool,
    pub(super) partition_filter: Option<novarocks_connector_types::PartitionFilter>,
    allow_dynamic_filters: bool,
    pub(super) constraint_columns: Box<[u32]>,
    id: CompileNeedId,
    occurrence: ConnectorReadOccurrenceId,
    binding: SqlTableBindingId,
    relation: ConnectorReadRelationNeed,
    columns: Box<[ConnectorReadColumnNeed]>,
    filter: Constraint<u32>,
    predicates: Box<[ConnectorReadPredicateNeed]>,
    limit: Option<u64>,
    split_samples: Box<[f64]>,
}

impl ConnectorReadNeed {
    pub(super) fn try_new(
        id: CompileNeedId,
        occurrence: ConnectorReadOccurrenceId,
        binding: SqlTableBindingId,
        relation: ConnectorReadRelationNeed,
        columns: impl Into<Box<[ConnectorReadColumnNeed]>>,
        predicates: impl Into<Box<[ConnectorReadPredicateNeed]>>,
        limit: Option<u64>,
    ) -> Result<Self, CompletionProtocolError> {
        let columns = columns.into();
        let predicates = predicates.into();
        validate_connector_relation(id, &relation)?;
        if columns
            .iter()
            .enumerate()
            .any(|(ordinal, column)| column.ordinal as usize != ordinal)
        {
            return Err(CompletionProtocolError::InvalidNeed {
                id,
                reason: "connector read columns are not a dense ordered projection",
            });
        }
        if predicates
            .iter()
            .map(ConnectorReadPredicateNeed::occurrence)
            .collect::<BTreeSet<_>>()
            .len()
            != predicates.len()
        {
            return Err(CompletionProtocolError::InvalidNeed {
                id,
                reason: "connector read need repeats a predicate occurrence",
            });
        }
        let filter = combine_connector_predicates(id, &predicates)?;
        validate_connector_constraint(id, &filter, columns.len())?;
        for predicate in predicates.iter() {
            validate_connector_constraint(id, &predicate.constraint, columns.len())?;
        }
        Ok(Self {
            id,
            occurrence,
            binding,
            relation,
            columns,
            filter,
            predicates,
            limit,
            remote_operations: Vec::new(),
            estimate_origin: Default::default(),
            selected_relation: None,
            selection_statistics: false,
            partition_filter: None,
            allow_dynamic_filters: true,
            constraint_columns: Box::default(),
            split_samples: Box::default(),
        })
    }

    pub fn requests_selection_statistics(&self) -> bool {
        self.selection_statistics
    }

    pub fn partition_filter(&self) -> Option<&novarocks_connector_types::PartitionFilter> {
        self.partition_filter.as_ref()
    }
    pub fn selected_relation(&self) -> Option<CompileNeedId> {
        self.selected_relation
    }
    /// Static predicates of this occurrence, including engine-only residuals.
    pub fn constraint_columns(&self) -> &[u32] {
        &self.constraint_columns
    }

    pub fn allows_dynamic_filters(&self) -> bool {
        self.allow_dynamic_filters
    }
    pub(super) fn with_dynamic_filters(mut self, enabled: bool) -> Self {
        self.allow_dynamic_filters = enabled;
        self
    }

    pub(super) fn with_split_samples(mut self, ratios: &[f64]) -> Self {
        self.split_samples = ratios.into();
        self
    }

    /// The share of the data splits that each TABLESAMPLE SYSTEM clause keeps.
    pub const fn split_samples(&self) -> &[f64] {
        &self.split_samples
    }

    pub const fn id(&self) -> CompileNeedId {
        self.id
    }

    pub const fn occurrence(&self) -> ConnectorReadOccurrenceId {
        self.occurrence
    }

    pub const fn binding(&self) -> SqlTableBindingId {
        self.binding
    }

    pub const fn relation(&self) -> &ConnectorReadRelationNeed {
        &self.relation
    }

    pub fn columns(&self) -> &[ConnectorReadColumnNeed] {
        &self.columns
    }

    /// Exact conjunction offered once to `apply_filter`.
    pub const fn filter(&self) -> &Constraint<u32> {
        &self.filter
    }

    pub fn predicates(&self) -> &[ConnectorReadPredicateNeed] {
        &self.predicates
    }

    pub const fn limit(&self) -> Option<u64> {
        self.limit
    }

    /// State the read one SQL-owned program performs.
    ///
    /// A program is a plan no statement described: nothing analyzed it and no
    /// optimizer chose its shape. What it reads is still an ordinary connector
    /// read, negotiated and frozen through exactly the protocol a statement's
    /// scan uses, so it states an ordinary need. The projection it names is
    /// the plan's own scan projection in order, which is why the ordinals are
    /// positions rather than the connector's own numbering -- the connector is
    /// asked for each column by name.
    ///
    /// A program offers no predicate and no limit. Both are answers to what a
    /// statement asked for, and there is no statement here.
    pub fn for_program(
        occurrence: ConnectorReadOccurrenceId,
        binding: SqlTableBindingId,
        relation: ConnectorReadRelationNeed,
        columns: impl IntoIterator<Item = (Box<str>, ValueType)>,
    ) -> Result<Self, CompletionProtocolError> {
        let id = CompileNeedId::new(0);
        let columns = columns
            .into_iter()
            .enumerate()
            .map(|(ordinal, (name, engine_type))| {
                let ordinal =
                    u32::try_from(ordinal).map_err(|_| CompletionProtocolError::InvalidNeed {
                        id,
                        reason: "program connector read projects more columns than it can address",
                    })?;
                let connector_type =
                    novarocks_connector_types::connector_type_for_value_type(&engine_type)
                        .ok_or(CompletionProtocolError::InvalidConnectorReadColumn { ordinal })?;
                ConnectorReadColumnNeed::try_new(ordinal, name, engine_type, connector_type)
            })
            .collect::<Result<Vec<_>, _>>()?;
        Self::try_new(
            id,
            occurrence,
            binding,
            relation,
            columns,
            Box::default(),
            None,
        )
    }

    #[cfg(test)]
    pub(crate) fn exact_projection_for_test(
        binding: SqlTableBindingId,
        relation: ConnectorReadRelationNeed,
        columns: impl Into<Box<[ConnectorReadColumnNeed]>>,
    ) -> Self {
        Self::try_new(
            CompileNeedId::new(0),
            ConnectorReadOccurrenceId::new(0),
            binding,
            relation,
            columns,
            Box::default(),
            None,
        )
        .expect("test connector projection must be valid")
    }
}

fn combine_connector_predicates(
    id: CompileNeedId,
    predicates: &[ConnectorReadPredicateNeed],
) -> Result<Constraint<u32>, CompletionProtocolError> {
    let mut summary = TupleDomain::all();
    let mut expressions = Vec::with_capacity(predicates.len());
    let mut assignments = BTreeMap::new();
    for predicate in predicates {
        summary = summary
            .intersect(predicate.constraint.summary())
            .map_err(|_| CompletionProtocolError::InvalidNeed {
                id,
                reason: "connector predicate summaries cannot be combined",
            })?;
        if !predicate.constraint.expression().is_constant_true() {
            expressions.push(predicate.constraint.expression().clone());
        }
        for (name, ordinal) in predicate.constraint.assignments() {
            if assignments
                .insert(name.clone(), *ordinal)
                .is_some_and(|existing| existing != *ordinal)
            {
                return Err(CompletionProtocolError::InvalidNeed {
                    id,
                    reason: "connector predicate variable maps to different projection columns",
                });
            }
        }
    }
    let expression = match expressions.len() {
        0 => ConnectorExpression::constant_true(),
        1 => expressions.pop().expect("one expression is present"),
        _ => ConnectorExpression::Call {
            function: ConnectorFunctionName::try_new("and").map_err(|_| {
                CompletionProtocolError::InvalidNeed {
                    id,
                    reason: "connector conjunction function is invalid",
                }
            })?,
            value_type: ConnectorValueType::Boolean,
            arguments: expressions,
        },
    };
    Constraint::try_new(summary, expression, assignments).map_err(|_| {
        CompletionProtocolError::InvalidNeed {
            id,
            reason: "connector combined filter is invalid",
        }
    })
}

impl fmt::Debug for ConnectorReadNeed {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConnectorReadNeed")
            .field("id", &self.id)
            .field("occurrence", &self.occurrence)
            .field("binding", &self.binding)
            .field("relation", &self.relation)
            .field("projection_columns", &self.columns.len())
            .field(
                "filter_expression_nodes",
                &connector_expression_node_count(self.filter.expression()),
            )
            .field("predicate_occurrences", &self.predicates.len())
            .field("limit", &self.limit)
            .finish()
    }
}

fn validate_connector_relation(
    id: CompileNeedId,
    relation: &ConnectorReadRelationNeed,
) -> Result<(), CompletionProtocolError> {
    if let ConnectorReadRelationNeed::TableChanges { relation, .. } = relation {
        if relation.catalog.is_empty() || relation.namespace.is_empty() || relation.table.is_empty()
        {
            return Err(CompletionProtocolError::InvalidRelationIdentity(Box::new(
                relation.clone(),
            )));
        }
    } else {
        validate_relation_identity(relation.relation())?;
    }
    let invalid_snapshot = match relation {
        ConnectorReadRelationNeed::Data { version, .. }
        | ConnectorReadRelationNeed::FrozenInputSet { version, .. }
        | ConnectorReadRelationNeed::Metadata { version, .. } => {
            matches!(
                version,
                ConnectorReadVersionNeed::Snapshot(snapshot_id)
                    | ConnectorReadVersionNeed::SnapshotInSchema { snapshot_id, .. }
                    if *snapshot_id < 0
            )
        }
        ConnectorReadRelationNeed::Delta {
            from_snapshot_id,
            to_snapshot_id,
            ..
        } => *from_snapshot_id < 0 || *to_snapshot_id < 0,
        ConnectorReadRelationNeed::MvTarget {
            target_snapshot_id, ..
        } => target_snapshot_id.is_some_and(|snapshot| snapshot < 0),
        ConnectorReadRelationNeed::MvContentTarget {
            target_snapshot_id, ..
        } => *target_snapshot_id < 0,
        ConnectorReadRelationNeed::TableFunction { .. }
        | ConnectorReadRelationNeed::TableChanges { .. }
        | ConnectorReadRelationNeed::PinnedFileSet { .. } => false,
    };
    if invalid_snapshot {
        return Err(CompletionProtocolError::InvalidNeed {
            id,
            reason: "connector read contains a negative snapshot identifier",
        });
    }
    Ok(())
}

pub(super) fn connector_relation_need_from_sql_scan(
    id: CompileNeedId,
    relation: TableIdentity,
    scan_kind: &SqlScanKind,
) -> Result<ConnectorReadRelationNeed, CompletionProtocolError> {
    let need = match scan_kind {
        SqlScanKind::Data { version } => ConnectorReadRelationNeed::Data {
            relation,
            version: connector_version_need(*version),
        },
        SqlScanKind::FrozenInputSet { version } => ConnectorReadRelationNeed::FrozenInputSet {
            relation,
            version: connector_version_need(*version),
        },
        SqlScanKind::Metadata { kind, version } => ConnectorReadRelationNeed::Metadata {
            relation,
            kind: *kind,
            version: connector_version_need(*version),
        },
        SqlScanKind::Delta {
            from_snapshot_id,
            to_snapshot_id,
        } => ConnectorReadRelationNeed::Delta {
            relation,
            from_snapshot_id: *from_snapshot_id,
            to_snapshot_id: *to_snapshot_id,
        },
        SqlScanKind::TableFunction=> ConnectorReadRelationNeed::TableFunction {relation},
        SqlScanKind::TableChanges {
            occurrence,
            start_snapshot_id,
            end_snapshot_id,
        } => ConnectorReadRelationNeed::TableChanges {
            relation,
            occurrence: *occurrence,
            start_snapshot_id: *start_snapshot_id,
            end_snapshot_id: *end_snapshot_id,
        },
        SqlScanKind::PinnedFileSet => ConnectorReadRelationNeed::PinnedFileSet { relation },
        SqlScanKind::MvContentTarget {
            target_table_uuid,
            target_snapshot_id,
        } => ConnectorReadRelationNeed::MvContentTarget {
            relation,
            target_table_uuid: target_table_uuid.clone(),
            target_snapshot_id: *target_snapshot_id,
        },
        SqlScanKind::MvTargetState { facts } => ConnectorReadRelationNeed::MvTarget {
            relation,
            target_table_uuid: facts.target_table_uuid.clone(),
            target_snapshot_id: facts.target_snapshot_id,
            use_affected_partitions: matches!(
                facts.partition_constraint,
                crate::planner::table::SqlMvTargetStatePartitionConstraint::AffectedPartitionAllowListRequired
            ),
        },
        SqlScanKind::ConnectorRead
        => {
            return Err(CompletionProtocolError::InvalidNeed {
                id,
                reason: "SQL scan kind has no exact connector completion operation",
            });
        }
    };
    validate_connector_relation(id, &need)?;
    Ok(need)
}

fn validate_connector_constraint(
    id: CompileNeedId,
    constraint: &Constraint<u32>,
    projection_len: usize,
) -> Result<(), CompletionProtocolError> {
    let invalid_ordinal = constraint
        .summary()
        .columns()
        .chain(constraint.assignments().values())
        .any(|ordinal| usize::try_from(*ordinal).map_or(true, |value| value >= projection_len));
    if invalid_ordinal {
        return Err(CompletionProtocolError::InvalidNeed {
            id,
            reason: "connector filter references a column outside the projection",
        });
    }
    Ok(())
}

/// One optimized physical occurrence; columns are original declaration ordinals.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SystemTableSnapshotNeed {
    id: CompileNeedId,
    occurrence: crate::system_table::SystemTableOccurrenceId,
    statement_relation: Option<crate::system_table::StatementSystemRelation>,
    declaration: std::sync::Arc<crate::system_table::SystemTableDeclaration>,
    required_columns: Box<[usize]>,
    key_constraint: crate::system_table::SystemTableKeyConstraint,
}
impl SystemTableSnapshotNeed {
    pub(super) fn new(
        id: CompileNeedId,
        occurrence: crate::system_table::SystemTableOccurrenceId,
        statement_relation: Option<crate::system_table::StatementSystemRelation>,
        declaration: std::sync::Arc<crate::system_table::SystemTableDeclaration>,
        required_columns: Box<[usize]>,
        key_constraint: crate::system_table::SystemTableKeyConstraint,
    ) -> Self {
        Self {
            id,
            occurrence,
            statement_relation,
            declaration,
            required_columns,
            key_constraint,
        }
    }
    pub const fn id(&self) -> CompileNeedId {
        self.id
    }
    pub const fn occurrence(&self) -> crate::system_table::SystemTableOccurrenceId {
        self.occurrence
    }
    pub const fn statement_relation(&self) -> Option<crate::system_table::StatementSystemRelation> {
        self.statement_relation
    }
    pub fn declaration(&self) -> &std::sync::Arc<crate::system_table::SystemTableDeclaration> {
        &self.declaration
    }
    pub fn required_columns(&self) -> &[usize] {
        &self.required_columns
    }
    pub const fn key_constraint(&self) -> &crate::system_table::SystemTableKeyConstraint {
        &self.key_constraint
    }
}

#[derive(Debug)]
pub struct SystemTableSnapshotFact {
    request: SystemTableSnapshotNeed,
    batches: std::sync::Arc<[arrow::record_batch::RecordBatch]>,
    storage: novarocks_scalar_types::ValueTypeStorageLifetime,
}
impl SystemTableSnapshotFact {
    /// The original storage follows every alias through lowering and execution.
    pub fn try_new(
        need: &SystemTableSnapshotNeed,
        batches: std::sync::Arc<[arrow::record_batch::RecordBatch]>,
        storage: novarocks_scalar_types::ValueTypeStorageLifetime,
    ) -> Result<Self, CompletionProtocolError> {
        if !batches.is_empty() && storage.is_pure() {
            return Err(CompletionProtocolError::InvalidFact {
                id: need.id,
                reason: "system table snapshot has no original storage lifetime",
            });
        }
        let fields = need
            .required_columns
            .iter()
            .map(|ordinal| {
                let column = need.declaration.columns.get(*ordinal).ok_or(
                    CompletionProtocolError::InvalidFact {
                        id: need.id,
                        reason: "system table output ordinal is outside declaration",
                    },
                )?;
                column
                    .value_type
                    .try_to_field(&column.name)
                    .map(std::sync::Arc::new)
                    .map_err(|_| CompletionProtocolError::InvalidFact {
                        id: need.id,
                        reason: "system table declaration field is invalid",
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        for batch in batches.iter() {
            if batch.num_rows() == 0
                || batch.schema().fields().as_ref() != fields.as_slice()
                || !batch.schema().metadata().is_empty()
            {
                return Err(CompletionProtocolError::InvalidFact {
                    id: need.id,
                    reason: "system table snapshot differs from its exact declaration and projection",
                });
            }
            if batch
                .columns()
                .iter()
                .zip(fields.iter())
                .any(|(array, field)| !field.is_nullable() && array.null_count() != 0)
            {
                return Err(CompletionProtocolError::InvalidFact {
                    id: need.id,
                    reason: "system table snapshot violates declared nullability",
                });
            }
        }
        Ok(Self {
            request: need.clone(),
            batches,
            storage,
        })
    }
    pub const fn id(&self) -> CompileNeedId {
        self.request.id
    }
    pub const fn occurrence(&self) -> crate::system_table::SystemTableOccurrenceId {
        self.request.occurrence
    }
    pub fn resource_facts(
        &self,
    ) -> Result<
        novarocks_physical_plan::SystemRelationResourceFacts,
        novarocks_scalar_types::CompileControlError,
    > {
        novarocks_physical_plan::SystemRelationData::Batches {
            batches: self.batches.clone(),
            storage: self.storage.clone(),
        }
        .resource_facts()
    }
    pub(super) fn into_parts(
        self,
    ) -> (
        SystemTableSnapshotNeed,
        std::sync::Arc<[arrow::record_batch::RecordBatch]>,
        novarocks_scalar_types::ValueTypeStorageLifetime,
    ) {
        (self.request, self.batches, self.storage)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum SqlNeedBatch {
    RelationAccess {
        id: CompileNeedId,
        relations: Box<[super::AccessRecord]>,
    },
    RelationArguments(Box<[super::RelationArgumentNeed]>),
    TableChanges(Box<[super::TableChangesNeed]>),
    CatalogRelations(Box<[CatalogRelationNeed]>),
    Statistics(Box<[StatisticsNeed]>),
    MaterializedViews(Box<[MaterializedViewNeed]>),
    ConnectorRelations(Box<[ConnectorRelationNeed]>),
    ConnectorReads(Box<[ConnectorReadNeed]>),
    ConnectorInputs {
        reads: Box<[ConnectorReadNeed]>,
        system_tables: Box<[SystemTableSnapshotNeed]>,
    },
}

impl SqlNeedBatch {
    pub const fn kind(&self) -> NeedKind {
        match self {
            Self::RelationArguments(_) => NeedKind::RelationArgument,
            Self::RelationAccess { .. } => NeedKind::RelationAccess,
            Self::TableChanges(_) => NeedKind::TableChanges,
            Self::CatalogRelations(_) => NeedKind::CatalogRelation,
            Self::Statistics(_) => NeedKind::Statistics,
            Self::MaterializedViews(_) => NeedKind::MaterializedView,
            Self::ConnectorRelations(_) => NeedKind::ConnectorRelation,
            Self::ConnectorReads(_) => NeedKind::ConnectorRead,
            Self::ConnectorInputs { .. } => NeedKind::ConnectorInputs,
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Self::RelationArguments(needs) => needs.len(),
            Self::RelationAccess { .. } => 1,
            Self::TableChanges(needs) => needs.len(),
            Self::CatalogRelations(needs) => needs.len(),
            Self::Statistics(needs) => needs.len(),
            Self::MaterializedViews(needs) => needs.len(),
            Self::ConnectorRelations(batch) => batch.len(),
            Self::ConnectorReads(needs) => needs.len(),
            Self::ConnectorInputs {
                reads,
                system_tables,
            } => reads.len() + system_tables.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn ids(&self) -> Box<dyn Iterator<Item = CompileNeedId> + '_> {
        match self {
            Self::RelationArguments(needs) => {
                Box::new(needs.iter().map(super::RelationArgumentNeed::id))
            }
            Self::RelationAccess { id, .. } => Box::new(std::iter::once(*id)),
            Self::TableChanges(needs) => Box::new(needs.iter().map(super::TableChangesNeed::id)),
            Self::CatalogRelations(needs) => Box::new(needs.iter().map(CatalogRelationNeed::id)),
            Self::Statistics(needs) => Box::new(needs.iter().map(StatisticsNeed::id)),
            Self::MaterializedViews(needs) => Box::new(needs.iter().map(MaterializedViewNeed::id)),
            Self::ConnectorRelations(batch) => Box::new(batch.iter().map(|r| r.id)),
            Self::ConnectorReads(needs) => Box::new(needs.iter().map(ConnectorReadNeed::id)),
            Self::ConnectorInputs {
                reads,
                system_tables,
            } => Box::new(
                reads
                    .iter()
                    .map(ConnectorReadNeed::id)
                    .chain(system_tables.iter().map(SystemTableSnapshotNeed::id)),
            ),
        }
    }
}

/// The catalog owner has proved the absence of this part of a relation name.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CatalogRelationMissingKind {
    Catalog,
    Schema,
    Table,
}

#[derive(Debug)]
pub enum CatalogRelationOutcome {
    Policies(Box<super::RelationPolicyFacts>),
    SystemTable(
        Result<
            std::sync::Arc<crate::system_table::SystemTableDeclaration>,
            crate::system_table::SystemTableLookupError,
        >,
    ),
    Resolved(Box<ResolvedAnalyzerTable>),
    View(std::sync::Arc<SqlViewDefinition>),
    Missing {
        kind: CatalogRelationMissingKind,
        reason: Box<str>,
    },
    SelectionRefused(Box<crate::analyze_error::AnalyzeError>),
}

pub enum CatalogTimeTravelResolution {
    Selected(crate::planning::catalog::SqlTimeTravelSnapshotBindingFacts),
    Rejected(Box<CatalogRelationFact>),
}

#[derive(Debug)]
pub struct CatalogRelationFact {
    /// The SQL lookup key differs from the physical relation only after a
    /// connector-directed hop or deferred metadata interpretation.
    pub(super) origin: Option<std::sync::Arc<CatalogRelationNeed>>,
    pub(super) policy_caller: Option<novarocks_access_control::AccessSubject>,
    id: CompileNeedId,
    relation: TableIdentity,
    target: CatalogLookupTarget,
    local_view_shadow: bool,
    definition_context: bool,
    subject: super::CheckSubject,
    selection: Option<Box<CatalogTableSelection>>,
    quoted_metadata_binding: Option<Box<novarocks_connector_types::LocalConnectorBindingKey>>,
    view_qualifications: Option<Box<super::CatalogQualifications>>,
    view_owner: Option<novarocks_access_control::AccessSubject>,
    selected_snapshot: Option<i64>,
    outcome: CatalogRelationOutcome,
}

impl CatalogRelationFact {
    /// Catalog-only consumers (e.g. checking candidate lineage) do not bind data policies.
    pub fn request_read_policies(&mut self, caller: novarocks_access_control::AccessSubject) {
        self.policy_caller = Some(caller);
    }

    pub fn policies(need: &CatalogRelationNeed, facts: super::RelationPolicyFacts) -> Self {
        Self {
            id: need.id,
            relation: need.relation.clone(),
            target: need.target,
            local_view_shadow: false,
            definition_context: false,
            subject: need.subject.clone(),
            selection: None,
            quoted_metadata_binding: None,
            origin: None,
            view_qualifications: None,
            policy_caller: None,
            view_owner: None,
            selected_snapshot: None,
            outcome: CatalogRelationOutcome::Policies(Box::new(facts)),
        }
    }

    /// Origin of this lookup, independent of statement and publication ownership.
    pub const fn subject(&self) -> &super::CheckSubject {
        &self.subject
    }

    pub const fn is_definition_context(&self) -> bool {
        self.definition_context
    }

    pub fn system_table(
        need: &CatalogRelationNeed,
        declaration: Result<
            std::sync::Arc<crate::system_table::SystemTableDeclaration>,
            crate::system_table::SystemTableLookupError,
        >,
    ) -> Result<Self, CompletionProtocolError> {
        if need.target != CatalogLookupTarget::SystemTable || need.version().is_some() {
            return Err(CompletionProtocolError::CatalogLookupTargetMismatch { id: need.id });
        }
        if let Ok(declaration) = &declaration
            && (declaration.binding.catalog_name() != need.relation.catalog
                || declaration.schema != need.relation.namespace
                || declaration.table != need.relation.table)
        {
            return Err(CompletionProtocolError::InvalidFact {
                id: need.id,
                reason: "system table declaration differs from exact relation need",
            });
        }
        Ok(Self {
            id: need.id,
            relation: need.relation.clone(),
            target: need.target,
            local_view_shadow: need.local_view_shadow,
            definition_context: need.definition_context,
            subject: need.subject.clone(),
            selection: None,
            quoted_metadata_binding: need.quoted_metadata_binding.clone(),
            origin: need.origin.clone(),
            view_qualifications: None,
            policy_caller: None,
            view_owner: None,
            selected_snapshot: None,
            outcome: CatalogRelationOutcome::SystemTable(declaration),
        })
    }

    /// Re-answer another exact need from the same immutable pure selection
    /// refusal. The application memo cannot manufacture an arbitrary error or
    /// reuse a refusal for another relation/request, and no connector is polled.
    pub fn selection_refusal_for(
        &self,
        need: &CatalogRelationNeed,
    ) -> Result<Self, CompletionProtocolError> {
        let CatalogRelationOutcome::SelectionRefused(error) = &self.outcome else {
            return Err(CompletionProtocolError::InvalidFact {
                id: need.id,
                reason: "memo is not a pure time travel selection refusal",
            });
        };
        if self.relation != need.relation
            || self.subject != need.subject
            || self.selection_key() != need.selection_key()
            || need.version().is_none()
            || !matches!(need.target, CatalogLookupTarget::Table { .. })
        {
            return Err(CompletionProtocolError::CatalogLookupTargetMismatch { id: need.id });
        }
        Ok(Self {
            id: need.id,
            relation: need.relation.clone(),
            target: need.target,
            local_view_shadow: need.local_view_shadow,
            definition_context: need.definition_context,
            subject: need.subject.clone(),
            selection: need.selection.clone(),
            quoted_metadata_binding: need.quoted_metadata_binding.clone(),
            origin: need.origin.clone(),
            view_qualifications: None,
            policy_caller: None,
            view_owner: None,
            selected_snapshot: None,
            outcome: CatalogRelationOutcome::SelectionRefused(error.clone()),
        })
    }

    pub fn resolved(
        need: &CatalogRelationNeed,
        table: ResolvedAnalyzerTable,
    ) -> Result<Self, CompletionProtocolError> {
        Self::resolved_with_selection(need, table, None)
    }

    /// Pair the historical schema and executable selector with the result of
    /// SQL's original reference-facts resolver, never an arbitrary snapshot.
    pub fn resolved_selected(
        need: &CatalogRelationNeed,
        table: ResolvedAnalyzerTable,
        binding: &crate::planning::catalog::SqlTimeTravelSnapshotBindingFacts,
    ) -> Result<Self, CompletionProtocolError> {
        Self::resolved_with_selection(
            need,
            table,
            Some((
                binding.selection(),
                binding.relation_fqn(),
                binding.snapshot_id(),
                binding.read_selection(),
            )),
        )
    }

    /// Reuse an MV source under its original selected key and projection.
    pub fn resolved_captured_mv_selection(
        need: &CatalogRelationNeed,
        table: ResolvedAnalyzerTable,
        choice: &crate::planning::catalog::SqlMvReadChoice,
        snapshot: i64,
    ) -> Result<Self, CompletionProtocolError> {
        let key = choice
            .selection_key()
            .ok_or(CompletionProtocolError::InvalidFact {
                id: need.id,
                reason: "expected an explicit MV selection",
            })?;
        Self::resolved_with_selection(
            need,
            table,
            Some((
                &key,
                &need.relation.fqn(),
                snapshot,
                choice.read_selection(),
            )),
        )
    }

    /// An admitted frozen input already proves the existence of its numeric
    /// snapshot. It cannot establish the current meaning of a ref/timestamp.
    pub fn resolved_captured_snapshot(
        need: &CatalogRelationNeed,
        table: ResolvedAnalyzerTable,
    ) -> Result<Self, CompletionProtocolError> {
        let Some(key @ crate::planning::catalog::SqlTimeTravelSelection::SnapshotId(snapshot)) =
            need.selection_key()
        else {
            return Err(CompletionProtocolError::InvalidFact {
                id: need.id,
                reason: "captured snapshot cannot resolve a named reference or timestamp",
            });
        };
        Self::resolved_with_selection(
            need,
            table,
            Some((
                key,
                &need.relation.fqn(),
                *snapshot,
                crate::planner::table::SqlMvReadSelection::Snapshot,
            )),
        )
    }

    fn resolved_with_selection(
        need: &CatalogRelationNeed,
        mut table: ResolvedAnalyzerTable,
        binding: Option<(
            &crate::planning::catalog::SqlTimeTravelSelection,
            &str,
            i64,
            crate::planner::table::SqlMvReadSelection,
        )>,
    ) -> Result<Self, CompletionProtocolError> {
        if table.catalog.identity != need.relation {
            return Err(CompletionProtocolError::CatalogRelationMismatch {
                id: need.id,
                expected: Box::new(need.relation.clone()),
                actual: Box::new(table.catalog.identity.clone()),
            });
        }
        if !catalog_lookup_target_matches_table(need, &table) {
            return Err(CompletionProtocolError::CatalogLookupTargetMismatch { id: need.id });
        }
        let selected_snapshot = match (need.selection_key(), binding) {
            (None, None) if need.version().is_none() => None,
            (Some(request), Some((selection, relation, selected_snapshot, read_selection)))
                if request == selection && need.relation.fqn() == relation =>
            {
                let crate::planner::table::ScanSource::Sql(source) = &mut table.planner.source;
                if !matches!(&source.kind,
                    crate::planner::table::SqlScanKind::Data {
                        version: crate::planner::table::SqlTableVersionSelector::Snapshot(snapshot), ..
                    } | crate::planner::table::SqlScanKind::FrozenInputSet {
                        version: crate::planner::table::SqlTableVersionSelector::Snapshot(snapshot), ..
                    } if *snapshot == selected_snapshot)
                {
                    return Err(CompletionProtocolError::CatalogLookupTargetMismatch {
                        id: need.id,
                    });
                }
                source.set_mv_read_selection(read_selection, selection.clone());
                Some(selected_snapshot)
            }
            _ => return Err(CompletionProtocolError::CatalogLookupTargetMismatch { id: need.id }),
        };
        Ok(Self {
            id: need.id,
            relation: need.relation.clone(),
            target: need.target,
            local_view_shadow: need.local_view_shadow,
            definition_context: need.definition_context,
            subject: need.subject.clone(),
            selection: need.selection.clone(),
            quoted_metadata_binding: need.quoted_metadata_binding.clone(),
            origin: need.origin.clone(),
            view_qualifications: None,
            policy_caller: None,
            view_owner: None,
            selected_snapshot,
            outcome: CatalogRelationOutcome::Resolved(Box::new(table)),
        })
    }

    pub fn view(
        need: &CatalogRelationNeed,
        definition: std::sync::Arc<SqlViewDefinition>,
    ) -> Result<Self, CompletionProtocolError> {
        if !matches!(need.target, CatalogLookupTarget::Table { .. }) || need.version().is_some() {
            return Err(CompletionProtocolError::CatalogLookupTargetMismatch { id: need.id });
        }
        definition
            .validate()
            .map_err(|_| CompletionProtocolError::InvalidFact {
                id: need.id,
                reason: "stored view definition is structurally invalid",
            })?;
        let shadow = need.local_view_shadow
            && definition.identity.catalog == novarocks_catalog_types::naming::DEFAULT_CATALOG
            && definition.identity.namespace == need.relation.namespace
            && definition.identity.table == need.relation.table;
        if definition.identity != need.relation && !shadow {
            return Err(CompletionProtocolError::CatalogRelationMismatch {
                id: need.id,
                expected: Box::new(need.relation.clone()),
                actual: Box::new(definition.identity.clone()),
            });
        }
        Ok(Self {
            id: need.id,
            relation: need.relation.clone(),
            target: need.target,
            local_view_shadow: need.local_view_shadow,
            definition_context: need.definition_context,
            subject: need.subject.clone(),
            selection: need.selection.clone(),
            quoted_metadata_binding: need.quoted_metadata_binding.clone(),
            origin: need.origin.clone(),
            view_qualifications: None,
            policy_caller: None,
            view_owner: None,
            selected_snapshot: None,
            outcome: CatalogRelationOutcome::View(definition),
        })
    }

    pub fn missing(
        need: &CatalogRelationNeed,
        reason: impl Into<Box<str>>,
    ) -> Result<Self, CompletionProtocolError> {
        Self::missing_with_kind(need, CatalogRelationMissingKind::Table, reason)
    }

    pub fn missing_with_kind(
        need: &CatalogRelationNeed,
        kind: CatalogRelationMissingKind,
        reason: impl Into<Box<str>>,
    ) -> Result<Self, CompletionProtocolError> {
        if need.target == CatalogLookupTarget::SystemTable {
            return Err(CompletionProtocolError::InvalidFact {
                id: need.id,
                reason: "system table lookup requires its typed failure category",
            });
        }
        let reason = reason.into();
        if reason.trim().is_empty() {
            return Err(CompletionProtocolError::EmptyFailureReason { id: need.id });
        }
        Ok(Self {
            id: need.id,
            relation: need.relation.clone(),
            target: need.target,
            local_view_shadow: need.local_view_shadow,
            definition_context: need.definition_context,
            subject: need.subject.clone(),
            selection: need.selection.clone(),
            quoted_metadata_binding: need.quoted_metadata_binding.clone(),
            origin: need.origin.clone(),
            view_qualifications: None,
            policy_caller: None,
            view_owner: None,
            selected_snapshot: None,
            outcome: CatalogRelationOutcome::Missing { kind, reason },
        })
    }

    pub const fn id(&self) -> CompileNeedId {
        self.id
    }

    pub const fn relation(&self) -> &TableIdentity {
        &self.relation
    }

    pub const fn target(&self) -> CatalogLookupTarget {
        self.target
    }

    pub const fn allows_local_view_shadow(&self) -> bool {
        self.local_view_shadow
    }

    pub fn view_owner(&self) -> Option<&novarocks_access_control::AccessSubject> {
        self.view_owner.as_ref()
    }

    pub fn set_view_owner(&mut self, owner: novarocks_access_control::AccessSubject) {
        self.view_owner = Some(owner);
    }

    pub fn with_view_qualifications(
        mut self,
        qualifications: super::CatalogQualifications,
    ) -> Result<Self, CompletionProtocolError> {
        if !matches!(self.outcome, CatalogRelationOutcome::View(_)) {
            return Err(CompletionProtocolError::InvalidFact {
                id: self.id,
                reason: "catalog qualifications require an original view definition",
            });
        }
        self.view_qualifications = Some(Box::new(qualifications));
        Ok(self)
    }

    pub(super) fn view_qualifications(&self) -> Option<&super::CatalogQualifications> {
        self.view_qualifications.as_deref()
    }

    pub(super) fn quoted_metadata_binding(
        &self,
    ) -> Option<&novarocks_connector_types::LocalConnectorBindingKey> {
        self.quoted_metadata_binding.as_deref()
    }

    pub const fn outcome(&self) -> &CatalogRelationOutcome {
        &self.outcome
    }

    pub(super) fn selection_key(
        &self,
    ) -> Option<&crate::planning::catalog::SqlTimeTravelSelection> {
        self.selection
            .as_ref()
            .and_then(|selection| selection.key.as_ref())
    }

    pub(super) fn period_key(&self) -> Option<PeriodKey> {
        self.selection
            .as_ref()
            .map(|selection| selection.request.clone())
    }

    pub(super) const fn selected_snapshot(&self) -> Option<i64> {
        self.selected_snapshot
    }
}

fn catalog_lookup_target_matches_table(
    need: &CatalogRelationNeed,
    table: &ResolvedAnalyzerTable,
) -> bool {
    use crate::planner::table::{ScanSource, SqlScanKind, SqlTableVersionSelector};

    let ScanSource::Sql(source) = &table.planner.source;
    if source.mv_view.is_some() {
        return matches!(need.target, CatalogLookupTarget::Table { .. })
            && need.version().is_none()
            && source.table.catalog == need.relation.catalog
            && matches!(
                source.kind,
                SqlScanKind::FrozenInputSet {
                    version: SqlTableVersionSelector::Snapshot(_),
                }
            );
    }
    if source.table.catalog != need.relation.catalog
        || source.table.namespace != need.relation.namespace
        || source.table.table != need.relation.table
    {
        return false;
    }
    match (need.target, &source.kind) {
        (
            CatalogLookupTarget::IcebergMetadata { kind: expected },
            crate::planner::table::SqlScanKind::Metadata { kind: actual, .. },
        ) => expected == *actual,
        (
            CatalogLookupTarget::Table { .. },
            crate::planner::table::SqlScanKind::Metadata { .. },
        )
        | (CatalogLookupTarget::IcebergMetadata { .. }, _) => false,
        (CatalogLookupTarget::Table { .. }, _) => true,
        (CatalogLookupTarget::SystemTable, _) => false,
    }
}

#[derive(Debug)]
pub struct StatisticsFact {
    pub(super) statement_estimate: Option<novarocks_connector_types::StatementEstimate>,
    id: CompileNeedId,
    binding: SqlTableBindingId,
    metrics: Box<[StatisticsMetric]>,
    evidence: DmlStatisticsEvidence,
}

impl StatisticsFact {
    pub fn with_statement_estimate(
        mut self,
        estimate: Option<novarocks_connector_types::StatementEstimate>,
    ) -> Self {
        self.statement_estimate = estimate;
        self
    }

    pub fn try_new(
        need: &StatisticsNeed,
        metrics: impl Into<Box<[StatisticsMetric]>>,
        evidence: DmlStatisticsEvidence,
    ) -> Result<Self, CompletionProtocolError> {
        let actual = statistics_binding(&evidence);
        if actual != need.binding {
            return Err(CompletionProtocolError::StatisticsBindingMismatch {
                id: need.id,
                expected: need.binding,
                actual,
            });
        }
        let metrics = metrics.into();
        validate_statistics_metric_coverage(need.id, &need.metrics, &metrics)?;
        if let DmlStatisticsEvidence::Available { evidence, .. } = &evidence {
            let evidence_metrics = evidence.metrics().keys().cloned().collect::<Vec<_>>();
            validate_statistics_metric_coverage(need.id, &need.metrics, &evidence_metrics)?;
        }
        Ok(Self {
            id: need.id,
            binding: need.binding,
            statement_estimate: None,
            metrics,
            evidence,
        })
    }

    pub const fn id(&self) -> CompileNeedId {
        self.id
    }

    pub const fn binding(&self) -> SqlTableBindingId {
        self.binding
    }

    pub fn metrics(&self) -> &[StatisticsMetric] {
        &self.metrics
    }

    pub const fn evidence(&self) -> &DmlStatisticsEvidence {
        &self.evidence
    }

    pub fn into_evidence(self) -> DmlStatisticsEvidence {
        self.evidence
    }
}

#[derive(Debug)]
pub enum MaterializedViewOutcome {
    Observed(Box<[SqlMvRewriteDefinitionFacts]>),
    Missing { reason: Box<str> },
}

#[derive(Debug)]
pub struct MaterializedViewFact {
    id: CompileNeedId,
    outcome: MaterializedViewOutcome,
}

impl MaterializedViewFact {
    pub fn observed(
        need: &MaterializedViewNeed,
        definitions: impl Into<Box<[SqlMvRewriteDefinitionFacts]>>,
    ) -> Self {
        Self {
            id: need.id,
            outcome: MaterializedViewOutcome::Observed(definitions.into()),
        }
    }

    pub fn missing(
        need: &MaterializedViewNeed,
        reason: impl Into<Box<str>>,
    ) -> Result<Self, CompletionProtocolError> {
        let reason = reason.into();
        if reason.trim().is_empty() {
            return Err(CompletionProtocolError::EmptyFailureReason { id: need.id });
        }
        Ok(Self {
            id: need.id,
            outcome: MaterializedViewOutcome::Missing { reason },
        })
    }

    pub const fn id(&self) -> CompileNeedId {
        self.id
    }

    pub const fn outcome(&self) -> &MaterializedViewOutcome {
        &self.outcome
    }
}

#[derive(Clone, PartialEq)]
pub struct ConnectorReadColumnFact {
    request_ordinal: u32,
    column: ConnectorColumnReference,
    engine_type: ValueType,
    execution_type: Option<ValueType>,
}

impl ConnectorReadColumnFact {
    pub fn new(
        request_ordinal: u32,
        column: ConnectorColumnReference,
        engine_type: ValueType,
    ) -> Self {
        Self {
            request_ordinal,
            column,
            engine_type,
            execution_type: None,
        }
    }

    /// Retain a connector mismatch for the exact completion-boundary check.
    pub fn with_execution_type(mut self, execution_type: &ValueType) -> Self {
        if execution_type != &self.engine_type {
            self.execution_type = Some(execution_type.clone());
        }
        self
    }

    pub fn execution_type(&self) -> &ValueType {
        self.execution_type.as_ref().unwrap_or(&self.engine_type)
    }

    pub const fn request_ordinal(&self) -> u32 {
        self.request_ordinal
    }

    pub const fn column(&self) -> &ConnectorColumnReference {
        &self.column
    }

    pub const fn engine_type(&self) -> &ValueType {
        &self.engine_type
    }
}

impl fmt::Debug for ConnectorReadColumnFact {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConnectorReadColumnFact")
            .field("request_ordinal", &self.request_ordinal)
            .field("nullable", &self.engine_type.nullable())
            .field(
                "connector_payload_bytes",
                &self.column.column_payload.payload().len(),
            )
            .finish_non_exhaustive()
    }
}

/// Final FE decision for an offered SQL predicate. A connector disposition
/// alone does not authorize removing the original filter.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ScanFilterDecision {
    Exact,
    PruningOnly,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConnectorReadPredicateFact {
    occurrence: ConnectorPredicateOccurrenceId,
    guarantee: ScanFilterDecision,
}

impl ConnectorReadPredicateFact {
    pub const fn new(
        occurrence: ConnectorPredicateOccurrenceId,
        guarantee: ScanFilterDecision,
    ) -> Self {
        Self {
            occurrence,
            guarantee,
        }
    }

    pub const fn occurrence(&self) -> ConnectorPredicateOccurrenceId {
        self.occurrence
    }

    pub const fn guarantee(&self) -> ScanFilterDecision {
        self.guarantee
    }
}

/// Frozen static connector read contract. Runtime capabilities stay in the
/// coordinator sidecar keyed by `sql_binding` and `read.binding`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorReadLimitFact {
    NotRequested,
    Exact(u64),
    Residual(u64),
}

/// Connector-owned physical facts expressed in the read request's ordinal
/// vocabulary. Final-plan [`novarocks_physical_plan::ValueId`] values do not
/// exist while the connector answers a completion need.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProjectedReadProperties {
    pub distribution: ProjectedReadDistribution,
    pub ordering: Box<[ProjectedReadOrderingKey]>,
}

impl ProjectedReadProperties {
    pub fn unconstrained() -> Self {
        Self {
            distribution: ProjectedReadDistribution::Unconstrained,
            ordering: Box::new([]),
        }
    }
}

/// Distribution guaranteed by a connector read. Key ordinals address the
/// dense ordered projection in [`ConnectorReadRequestBinding::projection`].
/// Broadcast is deliberately absent because a connector read produces each
/// logical row once.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProjectedReadDistribution {
    Unconstrained,
    Singleton,
    RoundRobin,
    Hash {
        keys: Box<[u32]>,
        scheme: ConnectorHashPartitionScheme,
    },
    BucketShuffle {
        keys: Box<[u32]>,
        scheme: ConnectorBucketPartitionScheme,
    },
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ConnectorPartitionSpaceToken([u8; 32]);

impl ConnectorPartitionSpaceToken {
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ConnectorPartitionCountToken([u8; 32]);

impl ConnectorPartitionCountToken {
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConnectorPartitionCountDomain {
    pub min: u32,
    pub max: u32,
    pub requires_power_of_two: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorHashPartitionScheme {
    pub space: ConnectorPartitionSpaceToken,
    pub count: ConnectorPartitionCountToken,
    pub admissible: ConnectorPartitionCountDomain,
    pub algorithm: PartitionHashAlgorithm,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorBucketOrdinalDomainProof {
    pub first_ordinal: u32,
    pub ordinal_count: u32,
    pub evidence_digest: [u8; 32],
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorBucketPartitionScheme {
    pub space: ConnectorPartitionSpaceToken,
    pub bucket_count: u32,
    pub hash: PartitionHashAlgorithm,
    pub layout: BucketLayoutAlgorithm,
    pub ordinal_domain: ConnectorBucketOrdinalDomainProof,
}

/// One connector ordering key in request-projection ordinal space.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ProjectedReadOrderingKey {
    pub request_ordinal: u32,
    pub direction: SortDirection,
    pub null_ordering: NullOrdering,
}

/// Exact request echoed structurally by a connector response.
#[derive(Clone, PartialEq)]
pub struct ConnectorReadRequestBinding {
    relation: ConnectorReadRelationNeed,
    projection: Box<[ConnectorReadColumnNeed]>,
    filter: Constraint<u32>,
    predicates: Box<[ConnectorReadPredicateNeed]>,
    limit: Option<u64>,
}

impl ConnectorReadRequestBinding {
    pub fn from_need(need: &ConnectorReadNeed) -> Self {
        Self {
            relation: need.relation.clone(),
            projection: need.columns.clone(),
            filter: need.filter.clone(),
            predicates: need.predicates.clone(),
            limit: need.limit,
        }
    }

    pub const fn relation(&self) -> &ConnectorReadRelationNeed {
        &self.relation
    }

    pub fn projection(&self) -> &[ConnectorReadColumnNeed] {
        &self.projection
    }

    pub const fn filter(&self) -> &Constraint<u32> {
        &self.filter
    }

    pub fn predicates(&self) -> &[ConnectorReadPredicateNeed] {
        &self.predicates
    }

    pub const fn limit(&self) -> Option<u64> {
        self.limit
    }
}

impl fmt::Debug for ConnectorReadRequestBinding {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConnectorReadRequestBinding")
            .field("relation", &self.relation)
            .field("projection_columns", &self.projection.len())
            .field("predicate_occurrences", &self.predicates.len())
            .field("limit", &self.limit)
            .finish()
    }
}

#[derive(Clone, PartialEq)]
pub struct ConnectorReadStaticContract {
    pub sql_binding: SqlTableBindingId,
    pub request: ConnectorReadRequestBinding,
    pub read: ConnectorReadReference,
    /// Exact connector metadata kind accepted while opening this frozen read.
    pub metadata_kind: Option<novarocks_connector_types::ConnectorReadMetadataKind>,
    pub selection_digest: [u8; 32],
    pub schema: Box<[ConnectorReadColumnFact]>,
    pub predicates: Box<[ConnectorReadPredicateFact]>,
    pub limit: ConnectorReadLimitFact,
    pub provided_properties: ProjectedReadProperties,
    pub coverage_evidence: Box<[u8]>,
}

impl fmt::Debug for ConnectorReadStaticContract {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConnectorReadStaticContract")
            .field("sql_binding", &self.sql_binding)
            .field("request", &self.request)
            .field("relation_kind", &self.read.relation.kind())
            .field("metadata_kind", &self.metadata_kind)
            .field("schema_columns", &self.schema.len())
            .field("predicate_decisions", &self.predicates.len())
            .field("limit", &self.limit)
            .field("provided_properties", &self.provided_properties)
            .field("coverage_evidence_bytes", &self.coverage_evidence.len())
            .finish_non_exhaustive()
    }
}

#[derive(Clone, PartialEq)]
pub struct ConnectorReadFact {
    id: CompileNeedId,
    occurrence: ConnectorReadOccurrenceId,
    binding: SqlTableBindingId,
    contract: ConnectorReadStaticContract,
    filter_disposition: Option<ReadPushdownDisposition>,
}

impl fmt::Debug for ConnectorReadFact {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConnectorReadFact")
            .field("id", &self.id)
            .field("occurrence", &self.occurrence)
            .field("binding", &self.binding)
            .field("outcome", &"complete_frozen_contract")
            .finish()
    }
}

impl ConnectorReadFact {
    pub fn negotiated(
        need: &ConnectorReadNeed,
        contract: ConnectorReadStaticContract,
    ) -> Result<Self, CompletionProtocolError> {
        Self::negotiated_with_filter_disposition(need, contract, None)
    }

    /// The raw answer is FE display evidence. Only the validated predicate
    /// guarantees in the contract decide which expressions remain executable.
    pub fn negotiated_with_filter_disposition(
        need: &ConnectorReadNeed,
        contract: ConnectorReadStaticContract,
        filter_disposition: Option<ReadPushdownDisposition>,
    ) -> Result<Self, CompletionProtocolError> {
        validate_connector_contract(need, &contract)?;
        if let Some(disposition) = filter_disposition
            && (need.predicates.is_empty()
                || (disposition != ReadPushdownDisposition::Exact
                    && contract
                        .predicates
                        .iter()
                        .any(|predicate| predicate.guarantee == ScanFilterDecision::Exact)))
        {
            return Err(CompletionProtocolError::ConnectorPredicateMismatch { id: need.id });
        }
        Ok(Self {
            id: need.id,
            occurrence: need.occurrence,
            binding: need.binding,
            contract,
            filter_disposition,
        })
    }

    pub const fn id(&self) -> CompileNeedId {
        self.id
    }

    pub const fn binding(&self) -> SqlTableBindingId {
        self.binding
    }

    pub const fn occurrence(&self) -> ConnectorReadOccurrenceId {
        self.occurrence
    }

    pub const fn contract(&self) -> &ConnectorReadStaticContract {
        &self.contract
    }

    pub fn into_contract(self) -> ConnectorReadStaticContract {
        self.contract
    }
}

#[derive(Debug)]
pub enum SqlFactBatch {
    RelationAccess(CompileNeedId),
    RelationArguments(Box<[super::RelationArgumentFact]>),
    TableChanges(Box<[super::TableChangesFact]>),
    CatalogRelations(Box<[CatalogRelationFact]>),
    Statistics(Box<[StatisticsFact]>),
    MaterializedViews(Box<[MaterializedViewFact]>),
    ConnectorRelations(Box<[ConnectorRelationFact]>),
    ConnectorReads(Box<[ConnectorReadFact]>),
    ConnectorInputs {
        reads: Box<[ConnectorReadFact]>,
        system_tables: Box<[SystemTableSnapshotFact]>,
    },
}

impl SqlFactBatch {
    pub const fn kind(&self) -> NeedKind {
        match self {
            Self::RelationArguments(_) => NeedKind::RelationArgument,
            Self::RelationAccess(_) => NeedKind::RelationAccess,
            Self::TableChanges(_) => NeedKind::TableChanges,
            Self::CatalogRelations(_) => NeedKind::CatalogRelation,
            Self::Statistics(_) => NeedKind::Statistics,
            Self::MaterializedViews(_) => NeedKind::MaterializedView,
            Self::ConnectorRelations(_) => NeedKind::ConnectorRelation,
            Self::ConnectorReads(_) => NeedKind::ConnectorRead,
            Self::ConnectorInputs { .. } => NeedKind::ConnectorInputs,
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::RelationArguments(facts) => facts.len(),
            Self::RelationAccess(_) => 1,
            Self::TableChanges(facts) => facts.len(),
            Self::CatalogRelations(facts) => facts.len(),
            Self::Statistics(facts) => facts.len(),
            Self::MaterializedViews(facts) => facts.len(),
            Self::ConnectorRelations(batch) => batch.len(),
            Self::ConnectorReads(facts) => facts.len(),
            Self::ConnectorInputs {
                reads,
                system_tables,
            } => reads.len() + system_tables.len(),
        }
    }

    fn ids(&self) -> Box<dyn Iterator<Item = CompileNeedId> + '_> {
        match self {
            Self::RelationArguments(facts) => {
                Box::new(facts.iter().map(super::RelationArgumentFact::id))
            }
            Self::RelationAccess(id) => Box::new(std::iter::once(*id)),
            Self::TableChanges(facts) => Box::new(facts.iter().map(super::TableChangesFact::id)),
            Self::CatalogRelations(facts) => Box::new(facts.iter().map(CatalogRelationFact::id)),
            Self::Statistics(facts) => Box::new(facts.iter().map(StatisticsFact::id)),
            Self::MaterializedViews(facts) => Box::new(facts.iter().map(MaterializedViewFact::id)),
            Self::ConnectorRelations(batch) => Box::new(batch.iter().map(|r| r.id)),
            Self::ConnectorReads(facts) => Box::new(facts.iter().map(ConnectorReadFact::id)),
            Self::ConnectorInputs {
                reads,
                system_tables,
            } => Box::new(
                reads
                    .iter()
                    .map(ConnectorReadFact::id)
                    .chain(system_tables.iter().map(SystemTableSnapshotFact::id)),
            ),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SqlDisplayIntent {
    DistributedJson,
    Io,
    Execute,
    Explain { level: ExplainLevel, analyze: bool },
}

/// FE-only index over the original scan and predicate occurrences. Keep the
/// request projection, never the connector's opaque column or read payload.
#[derive(Debug, Eq, PartialEq)]
pub(crate) struct ConnectorFilterDisplay {
    pub(crate) remote_operations: Vec<&'static str>,
    pub(crate) estimate_origin: novarocks_connector_types::relation::EstimateOrigin,
    pub(crate) disposition: Option<ReadPushdownDisposition>,
    pub(crate) columns: Box<[Box<str>]>,
    pub(crate) predicates: BTreeMap<ConnectorPredicateOccurrenceId, ConnectorConstraintDisplay>,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct ConnectorConstraintDisplay {
    pub(crate) constraint: Constraint<u32>,
    pub(crate) extraction_exact: bool,
    pub(crate) exact_eligible: bool,
    pub(crate) guarantee: ScanFilterDecision,
}

pub(crate) type ConnectorFilterDisplays =
    BTreeMap<ConnectorReadOccurrenceId, ConnectorFilterDisplay>;

#[derive(Clone, Eq, PartialEq)]
pub struct SqlDisplayAnnotation {
    key: Box<str>,
    value: Box<str>,
    connector_filters: Option<std::sync::Arc<ConnectorFilterDisplays>>,
    pub(crate) distributed: Option<std::sync::Arc<crate::explain::distributed_json::facts::Facts>>,
}

impl fmt::Debug for SqlDisplayAnnotation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SqlDisplayAnnotation")
            .field("key", &self.key)
            .field("value", &self.value)
            .finish()
    }
}

impl SqlDisplayAnnotation {
    pub(super) fn distributed(facts: crate::explain::distributed_json::facts::Facts) -> Self {
        Self {
            key: "distributed-json".into(),
            value: "".into(),
            connector_filters: None,
            distributed: Some(std::sync::Arc::new(facts)),
        }
    }
    pub fn plan_names(&self) -> Option<&super::PlanNames> {
        self.distributed.as_deref().map(|f| &f.names)
    }

    pub fn try_new(
        key: impl Into<Box<str>>,
        value: impl Into<Box<str>>,
    ) -> Result<Self, CompletionProtocolError> {
        let key = key.into();
        if key.trim().is_empty() {
            return Err(CompletionProtocolError::InvalidDisplayAnnotation);
        }
        Ok(Self {
            key,
            value: value.into(),
            distributed: None,
            connector_filters: None,
        })
    }

    /// Move the original requests into the display after exact batch validation.
    /// The physical contract retains its own copy for lowering.
    pub(super) fn for_connector_filters(
        needs: Box<[ConnectorReadNeed]>,
        facts: &[ConnectorReadFact],
        control: &super::SqlCompileControl,
    ) -> Result<Self, SqlCompileError> {
        let facts: BTreeMap<_, _> = facts.iter().map(|fact| (fact.occurrence, fact)).collect();
        let mut filters = BTreeMap::new();
        for need in needs.into_vec() {
            control.check()?;
            let fact = facts[&need.occurrence];
            let guarantees: BTreeMap<_, _> = fact
                .contract
                .predicates
                .iter()
                .map(|answer| (answer.occurrence, answer.guarantee))
                .collect();
            let predicates = need
                .predicates
                .into_vec()
                .into_iter()
                .map(|predicate| {
                    let occurrence = predicate.occurrence;
                    (
                        occurrence,
                        ConnectorConstraintDisplay {
                            constraint: predicate.constraint,
                            extraction_exact: predicate.extraction_exact,
                            exact_eligible: predicate.exact_eligible,
                            guarantee: guarantees[&occurrence],
                        },
                    )
                })
                .collect();
            filters.insert(
                need.occurrence,
                ConnectorFilterDisplay {
                    remote_operations: need.remote_operations,
                    estimate_origin: need.estimate_origin,
                    disposition: fact.filter_disposition,
                    columns: need
                        .columns
                        .into_vec()
                        .into_iter()
                        .map(|column| column.name)
                        .collect(),
                    predicates,
                },
            );
        }
        Ok(Self {
            key: "connector-filters".into(),
            value: filters.len().to_string().into(),
            distributed: None,
            connector_filters: Some(std::sync::Arc::new(filters)),
        })
    }

    pub(crate) fn connector_filters(&self) -> Option<&ConnectorFilterDisplays> {
        self.connector_filters.as_deref()
    }

    pub fn key(&self) -> &str {
        &self.key
    }

    pub fn value(&self) -> &str {
        &self.value
    }
}

pub(super) struct CompletionTracking {
    catalog_discovery_rounds: u32,
    seen_needs: BTreeSet<CompileNeedId>,
    limits: CompletionLimits,
    usage: CompletionUsage,
}

impl CompletionTracking {
    pub(super) fn new(limits: CompletionLimits) -> Self {
        Self {
            catalog_discovery_rounds: 0,
            seen_needs: BTreeSet::new(),
            limits,
            usage: CompletionUsage::default(),
        }
    }

    /// Schema-only compilation discovers dependencies under the same limits.
    pub(super) fn reserve_catalog(
        &mut self,
        needs: &[CatalogRelationNeed],
        discovery: bool,
    ) -> Result<(), SqlCompileError> {
        if needs.is_empty() {
            return Ok(());
        }
        reserve_need_batch(
            self,
            &SqlNeedBatch::CatalogRelations(needs.to_vec().into_boxed_slice()),
            discovery,
        )
        .map_err(|error| SqlCompileError::Compilation(error.to_string()))
    }

    pub(super) fn validate_catalog_facts(
        needs: &[CatalogRelationNeed],
        facts: Box<[CatalogRelationFact]>,
    ) -> Result<Box<[CatalogRelationFact]>, SqlCompileError> {
        let needs = SqlNeedBatch::CatalogRelations(needs.to_vec().into_boxed_slice());
        let facts = SqlFactBatch::CatalogRelations(facts);
        validate_facts(&needs, &facts)
            .map_err(|error| SqlCompileError::Compilation(error.to_string()))?;
        let SqlFactBatch::CatalogRelations(facts) = facts else {
            unreachable!("same catalog batch")
        };
        Ok(facts)
    }
}

/// Private, move-only compiler state machine. No variant contains a runtime
/// capability or is visible to an application.
pub(crate) enum CompilerContinuation {
    RelationArgument(Box<super::completion_driver::SqlRelationArgumentCompletionState>),
    RelationAccess(Box<super::SqlPostAnalysisState<super::SqlBoundQuery>>),
    TableChanges(Box<super::SqlCatalogCompletionState>),
    Catalog(Box<super::SqlCatalogCompletionState>),
    Statistics(Box<super::SqlStatisticsCompletionState>),
    MaterializedView(Box<super::SqlPostAnalysisState>),
    ConnectorRelation(Box<super::completion_driver::relations::Pending>),
    ConnectorRead(Box<super::SqlConnectorReadCompletionState>),
    #[cfg(test)]
    Test(NeedKind),
}

impl CompilerContinuation {
    pub(super) fn catalog(state: super::SqlCatalogCompletionState) -> Self {
        Self::Catalog(Box::new(state))
    }

    pub(super) fn statistics(state: super::SqlStatisticsCompletionState) -> Self {
        Self::Statistics(Box::new(state))
    }

    pub(super) fn materialized_view(state: super::SqlPostAnalysisState) -> Self {
        Self::MaterializedView(Box::new(state))
    }

    pub(super) fn connector_read(state: super::SqlConnectorReadCompletionState) -> Self {
        Self::ConnectorRead(Box::new(state))
    }

    fn is_catalog_discovery(&self) -> bool {
        matches!(self, Self::Catalog(state) if state.is_discovery_round())
    }

    #[cfg(test)]
    fn test(kind: NeedKind) -> Self {
        Self::Test(kind)
    }
}

/// One private pure-compiler transition. A pending transition cannot contain
/// a lowered draft; only `Ready` owns the source-certified draft to consume.
pub(crate) enum CompilerStep {
    Io(Box<super::IoFacts>),
    Need {
        batch: SqlNeedBatch,
        continuation: CompilerContinuation,
    },
    Ready {
        version: PlanVersionId,
        draft: Box<LoweredSqlPhysicalDraft>,
        display_intent: SqlDisplayIntent,
        display_annotations: Box<[SqlDisplayAnnotation]>,
    },
    #[cfg(test)]
    TestReady {
        version: PlanVersionId,
        builder: Box<PlanBuilder>,
        display_intent: SqlDisplayIntent,
        display_annotations: Box<[SqlDisplayAnnotation]>,
    },
}

impl CompilerStep {
    pub(super) fn need(batch: SqlNeedBatch, continuation: CompilerContinuation) -> Self {
        Self::Need {
            batch,
            continuation,
        }
    }

    pub(super) fn ready(
        version: PlanVersionId,
        draft: LoweredSqlPhysicalDraft,
        display_intent: SqlDisplayIntent,
        display_annotations: impl Into<Box<[SqlDisplayAnnotation]>>,
    ) -> Self {
        Self::Ready {
            version,
            draft: Box::new(draft),
            display_intent,
            display_annotations: display_annotations.into(),
        }
    }
}

/// Internal seed produced by SQL's owned parse/analyze/build state.
pub struct SqlCompileRequest {
    first_step: CompilerStep,
    limits: CompletionLimits,
}

impl SqlCompileRequest {
    #[cfg(test)]
    fn ready(
        version: PlanVersionId,
        builder: PlanBuilder,
        display_intent: SqlDisplayIntent,
        display_annotations: impl Into<Box<[SqlDisplayAnnotation]>>,
        limits: CompletionLimits,
    ) -> Self {
        Self {
            first_step: CompilerStep::TestReady {
                version,
                builder: Box::new(builder),
                display_intent,
                display_annotations: display_annotations.into(),
            },
            limits,
        }
    }

    pub(super) fn pending(first_step: CompilerStep, limits: CompletionLimits) -> Self {
        Self { first_step, limits }
    }
}

/// Opaque incomplete compilation. Its only semantic read surface is the
/// current need batch; it exposes no builder, plan, encoder or scheduler.
pub struct SqlCompilation {
    needs: SqlNeedBatch,
    continuation: CompilerContinuation,
    tracking: CompletionTracking,
}

impl fmt::Debug for SqlCompilation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SqlCompilation")
            .field("needs", &self.needs)
            .field("usage", &self.usage())
            .finish_non_exhaustive()
    }
}

impl SqlCompilation {
    pub const fn needs(&self) -> &SqlNeedBatch {
        &self.needs
    }

    pub const fn usage(&self) -> CompletionUsage {
        self.tracking.usage
    }

    pub const fn limits(&self) -> CompletionLimits {
        self.tracking.limits
    }

    /// The bound statement, while its relation access is still to be answered.
    pub fn bound_query(&self) -> Option<&super::SqlBoundQuery> {
        match &self.continuation {
            CompilerContinuation::RelationAccess(state) => Some(state.bound_query()),
            _ => None,
        }
    }

    /// State the worker count the rest of this compilation is costed for. It is
    /// accepted between binding and planning, where the bound query is known.
    pub fn with_worker_count(
        mut self,
        workers: super::OptimizerWorkerCount,
    ) -> Result<Self, SqlCompileError> {
        let CompilerContinuation::RelationAccess(state) = &mut self.continuation else {
            return Err(SqlCompileError::InvalidRequest(
                "a worker count is stated between binding and planning".into(),
            ));
        };
        state.set_worker_count(workers);
        Ok(self)
    }

    pub fn for_distributed_json(mut self) -> Result<Self, SqlCompileError> {
        let CompilerContinuation::RelationAccess(state) = &mut self.continuation else {
            return Err(SqlCompileError::InvalidRequest(
                "Distributed JSON requires a bound query".into(),
            ));
        };
        state.explain_distributed_json();
        Ok(self)
    }

    /// Pick the IO stop only at the authorized binding boundary.
    pub fn for_io(mut self) -> Result<Self, SqlCompileError> {
        let CompilerContinuation::RelationAccess(state) = &mut self.continuation else {
            return Err(SqlCompileError::InvalidRequest(
                "IO requires a bound query".into(),
            ));
        };
        state.explain_io();
        Ok(self)
    }
}

/// An IO document never carries or requires a physical fragment.
pub enum SqlPlanningProgress {
    Step(SqlCompileProgress),
    Io(Box<super::IoFacts>),
}

pub enum SqlCompileProgress {
    Incomplete(SqlCompilation),
    Complete(SqlCompletedPlan),
}

impl SqlCompileProgress {
    pub fn into_complete(self) -> Result<SqlCompletedPlan, SqlCompileProgressError> {
        match self {
            Self::Complete(completed) => Ok(completed),
            Self::Incomplete(_) => Err(CompletionProtocolError::PlanIsIncomplete.into()),
        }
    }
}

enum CompletedPlanSource {
    Authored(SqlAuthoredPhysicalPlan),
    #[cfg(test)]
    StructurallyUntrusted(Box<novarocks_physical_plan::PhysicalPlan>),
}

impl CompletedPlanSource {
    fn plan(&self) -> &novarocks_physical_plan::PhysicalPlan {
        match self {
            Self::Authored(source) => source.plan(),
            #[cfg(test)]
            Self::StructurallyUntrusted(plan) => plan,
        }
    }

    fn into_authored(self) -> SqlAuthoredPhysicalPlan {
        match self {
            Self::Authored(source) => source,
            #[cfg(test)]
            Self::StructurallyUntrusted(_) => {
                panic!("a structural-only test plan has no authored source journal")
            }
        }
    }
}

pub struct SqlCompletedPlan {
    plan: CompletedPlanSource,
    display_intent: SqlDisplayIntent,
    display_annotations: Box<[SqlDisplayAnnotation]>,
}

impl SqlCompletedPlan {
    pub fn plan(&self) -> &novarocks_physical_plan::PhysicalPlan {
        self.plan.plan()
    }

    pub const fn display_intent(&self) -> SqlDisplayIntent {
        self.display_intent
    }

    pub fn display_annotations(&self) -> &[SqlDisplayAnnotation] {
        &self.display_annotations
    }

    pub fn into_plan(self) -> SqlAuthoredPhysicalPlan {
        self.plan.into_authored()
    }

    pub fn into_parts(
        self,
    ) -> (
        SqlAuthoredPhysicalPlan,
        SqlDisplayIntent,
        Box<[SqlDisplayAnnotation]>,
    ) {
        (
            self.plan.into_authored(),
            self.display_intent,
            self.display_annotations,
        )
    }
}

impl SqlCompiler {
    /// Advances an owned, no-I/O request until it publishes one exact need
    /// batch or validates and returns the completed plan.
    pub fn start(
        request: SqlCompileRequest,
        control: &super::SqlCompileControl,
    ) -> Result<SqlCompileProgress, SqlCompileProgressError> {
        control.check()?;
        advance_step(
            request.first_step,
            CompletionTracking::new(request.limits),
            control,
        )
    }

    /// Consumes one incomplete compilation and its exact typed answer batch.
    /// The continuation automatically chooses and advances the next stage.
    pub fn finish(
        compilation: SqlCompilation,
        facts: SqlFactBatch,
        control: &super::SqlCompileControl,
    ) -> Result<SqlCompileProgress, SqlCompileProgressError> {
        match Self::finish_planning(compilation, facts, control)? {
            SqlPlanningProgress::Step(step) => Ok(step),
            SqlPlanningProgress::Io(_) => Err(SqlCompileError::InvalidRequest(
                "Expected physical plan, got IO facts".into(),
            )
            .into()),
        }
    }

    pub fn finish_planning(
        compilation: SqlCompilation,
        facts: SqlFactBatch,
        control: &super::SqlCompileControl,
    ) -> Result<SqlPlanningProgress, SqlCompileProgressError> {
        control.check()?;
        let SqlCompilation {
            needs,
            continuation,
            tracking,
        } = compilation;
        validate_facts(&needs, &facts)?;
        let step = match (continuation, facts) {
            (
                CompilerContinuation::RelationArgument(state),
                SqlFactBatch::RelationArguments(facts),
            ) => super::completion_driver::resume_relation_arguments(*state, facts, control)?,
            (CompilerContinuation::RelationAccess(state), SqlFactBatch::RelationAccess(_)) => {
                super::completion_driver::resume_relation_access(*state, control)?
            }
            (CompilerContinuation::TableChanges(state), SqlFactBatch::TableChanges(facts)) => {
                super::completion_driver::resume_table_changes(*state, facts, control)?
            }
            (CompilerContinuation::Catalog(state), SqlFactBatch::CatalogRelations(facts)) => {
                super::resume_catalog(*state, facts, control)?
            }
            (
                CompilerContinuation::ConnectorRelation(state),
                SqlFactBatch::ConnectorRelations(facts),
            ) => state.resume(facts, control)?,
            (CompilerContinuation::Statistics(state), SqlFactBatch::Statistics(facts)) => {
                super::resume_statistics(*state, facts, control)?
            }
            (
                CompilerContinuation::MaterializedView(state),
                SqlFactBatch::MaterializedViews(facts),
            ) => super::resume_materialized_view(*state, facts, control)?,
            (
                CompilerContinuation::ConnectorRead(state),
                SqlFactBatch::ConnectorInputs {
                    reads,
                    system_tables,
                },
            ) => super::completion_driver::resume_connector_inputs(
                *state,
                reads,
                system_tables,
                control,
            )?,
            (CompilerContinuation::ConnectorRead(state), SqlFactBatch::ConnectorReads(facts)) => {
                super::resume_connector_read(*state, facts, control)?
            }
            (continuation, facts) => {
                return Err(CompletionProtocolError::FactBatchKindMismatch {
                    expected: continuation.kind(),
                    actual: facts.kind(),
                }
                .into());
            }
        };
        match step {
            CompilerStep::Io(io) => Ok(SqlPlanningProgress::Io(io)),
            _ => advance_step(step, tracking, control).map(SqlPlanningProgress::Step),
        }
    }
}

impl CompilerContinuation {
    const fn kind(&self) -> NeedKind {
        match self {
            Self::RelationArgument(_) => NeedKind::RelationArgument,
            Self::RelationAccess(_) => NeedKind::RelationAccess,
            Self::TableChanges(_) => NeedKind::TableChanges,
            Self::Catalog(_) => NeedKind::CatalogRelation,
            Self::Statistics(_) => NeedKind::Statistics,
            Self::MaterializedView(_) => NeedKind::MaterializedView,
            Self::ConnectorRelation(_) => NeedKind::ConnectorRelation,
            Self::ConnectorRead(state) => state.kind(),
            #[cfg(test)]
            Self::Test(kind) => *kind,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CompletionResource {
    Rounds,
    DistinctNeeds,
    BatchItems,
}

#[derive(Debug)]
pub enum CompletionProtocolError {
    InvalidFact {
        id: CompileNeedId,
        reason: &'static str,
    },
    InvalidLimit(&'static str),
    InvalidRelationIdentity(Box<TableIdentity>),
    InvalidNeed {
        id: CompileNeedId,
        reason: &'static str,
    },
    InvalidConnectorReadColumn {
        ordinal: u32,
    },
    ConnectorReadColumnTypeMismatch {
        ordinal: u32,
    },
    EmptyNeedBatch(NeedKind),
    DuplicateNeed(CompileNeedId),
    NeedWasAlreadyIssued(CompileNeedId),
    ContinuationKindMismatch {
        need: NeedKind,
        continuation: NeedKind,
    },
    FactBatchKindMismatch {
        expected: NeedKind,
        actual: NeedKind,
    },
    FactCountMismatch {
        expected: usize,
        actual: usize,
    },
    DuplicateFact(CompileNeedId),
    UnexpectedFact(CompileNeedId),
    MissingFact(CompileNeedId),
    CatalogRelationMismatch {
        id: CompileNeedId,
        expected: Box<TableIdentity>,
        actual: Box<TableIdentity>,
    },
    CatalogLookupTargetMismatch {
        id: CompileNeedId,
    },
    StatisticsBindingMismatch {
        id: CompileNeedId,
        expected: SqlTableBindingId,
        actual: SqlTableBindingId,
    },
    StatisticsMetricMissing {
        id: CompileNeedId,
        metric: StatisticsMetric,
    },
    StatisticsMetricDuplicate {
        id: CompileNeedId,
        metric: StatisticsMetric,
    },
    StatisticsMetricExtra {
        id: CompileNeedId,
        metric: StatisticsMetric,
    },
    ConnectorBindingMismatch {
        id: CompileNeedId,
    },
    ConnectorOccurrenceMismatch {
        id: CompileNeedId,
        expected: ConnectorReadOccurrenceId,
        actual: ConnectorReadOccurrenceId,
    },
    ConnectorRequestMismatch {
        id: CompileNeedId,
    },
    ConnectorRelationKindMismatch {
        id: CompileNeedId,
    },
    ConnectorEnvelopeMismatch {
        id: CompileNeedId,
    },
    ConnectorProjectionMismatch {
        id: CompileNeedId,
    },
    ConnectorPredicateMismatch {
        id: CompileNeedId,
    },
    ConnectorLimitMismatch {
        id: CompileNeedId,
    },
    ConnectorPropertyOrdinalOutOfRange {
        id: CompileNeedId,
        ordinal: u32,
        projection_len: usize,
    },
    ConnectorPropertyDuplicateOrdinal {
        id: CompileNeedId,
        property: &'static str,
        ordinal: u32,
    },
    ConnectorDistributionHasNoKeys {
        id: CompileNeedId,
        distribution: &'static str,
    },
    ConnectorPartitionSchemeInvalid {
        id: CompileNeedId,
        reason: &'static str,
    },
    DuplicateMaterializedViewDefinition {
        id: CompileNeedId,
        identity: super::MvIdentity,
    },
    MaterializedViewBaseMismatch {
        id: CompileNeedId,
        base: Box<str>,
    },
    EmptyFailureReason {
        id: CompileNeedId,
    },
    InvalidDisplayAnnotation,
    BudgetExceeded {
        resource: CompletionResource,
        limit: u64,
        attempted: u64,
    },
    ResourceCountOverflow(CompletionResource),
    PlanVersionMismatch {
        expected: PlanVersionId,
        actual: PlanVersionId,
    },
    PlanValidation(String),
    PlanIsIncomplete,
}

impl fmt::Display for CompletionProtocolError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidFact { id, reason } => {
                write!(formatter, "invalid catalog fact {}: {reason}", id.get())
            }
            Self::InvalidLimit(resource) => {
                write!(
                    formatter,
                    "completion {resource} limit must be greater than zero"
                )
            }
            Self::InvalidRelationIdentity(identity) => {
                write!(
                    formatter,
                    "invalid catalog relation identity `{}`",
                    identity.fqn()
                )
            }
            Self::InvalidNeed { id, reason } => {
                write!(
                    formatter,
                    "completion need {} is invalid: {reason}",
                    id.get()
                )
            }
            Self::InvalidConnectorReadColumn { ordinal } => {
                write!(
                    formatter,
                    "connector read column {ordinal} has an empty name"
                )
            }
            Self::ConnectorReadColumnTypeMismatch { ordinal } => write!(
                formatter,
                "connector read column {ordinal} has incompatible engine and connector types"
            ),
            Self::EmptyNeedBatch(kind) => write!(formatter, "{kind:?} completion batch is empty"),
            Self::DuplicateNeed(id) => {
                write!(formatter, "completion batch repeats need {}", id.get())
            }
            Self::NeedWasAlreadyIssued(id) => {
                write!(formatter, "completion need {} was already issued", id.get())
            }
            Self::ContinuationKindMismatch { need, continuation } => write!(
                formatter,
                "{need:?} need batch cannot resume {continuation:?} compiler state"
            ),
            Self::FactBatchKindMismatch { expected, actual } => write!(
                formatter,
                "completion fact batch has kind {actual:?}, expected {expected:?}"
            ),
            Self::FactCountMismatch { expected, actual } => write!(
                formatter,
                "completion fact batch has {actual} items, expected {expected}"
            ),
            Self::DuplicateFact(id) => {
                write!(formatter, "completion response repeats fact {}", id.get())
            }
            Self::UnexpectedFact(id) => write!(
                formatter,
                "completion response contains unexpected fact {}",
                id.get()
            ),
            Self::MissingFact(id) => write!(
                formatter,
                "completion response is missing fact {}",
                id.get()
            ),
            Self::CatalogRelationMismatch {
                id,
                expected,
                actual,
            } => write!(
                formatter,
                "catalog fact {} resolves `{}` instead of `{}`",
                id.get(),
                actual.fqn(),
                expected.fqn()
            ),
            Self::CatalogLookupTargetMismatch { id } => write!(
                formatter,
                "catalog fact {} answers a different lookup target",
                id.get()
            ),
            Self::StatisticsBindingMismatch {
                id,
                expected,
                actual,
            } => write!(
                formatter,
                "statistics fact {} has binding {:?}, expected {:?}",
                id.get(),
                actual,
                expected
            ),
            Self::StatisticsMetricMissing { id, metric } => write!(
                formatter,
                "statistics fact {} is missing requested metric {metric:?}",
                id.get()
            ),
            Self::StatisticsMetricDuplicate { id, metric } => write!(
                formatter,
                "statistics fact {} repeats metric {metric:?}",
                id.get()
            ),
            Self::StatisticsMetricExtra { id, metric } => write!(
                formatter,
                "statistics fact {} contains unrequested metric {metric:?}",
                id.get()
            ),
            Self::ConnectorBindingMismatch { id } => write!(
                formatter,
                "connector read fact {} has a different SQL binding",
                id.get()
            ),
            Self::ConnectorOccurrenceMismatch {
                id,
                expected,
                actual,
            } => write!(
                formatter,
                "connector read fact {} has occurrence {}, expected {}",
                id.get(),
                actual.get(),
                expected.get()
            ),
            Self::ConnectorRequestMismatch { id } => write!(
                formatter,
                "connector read fact {} answers a different negotiation request",
                id.get()
            ),
            Self::ConnectorRelationKindMismatch { id } => write!(
                formatter,
                "connector read fact {} has a different relation kind",
                id.get()
            ),
            Self::ConnectorEnvelopeMismatch { id } => write!(
                formatter,
                "connector read fact {} contains a payload outside its exact read binding",
                id.get()
            ),
            Self::ConnectorProjectionMismatch { id } => write!(
                formatter,
                "connector read fact {} does not exactly answer the ordered projection",
                id.get()
            ),
            Self::ConnectorPredicateMismatch { id } => write!(
                formatter,
                "connector read fact {} does not exactly classify every predicate occurrence",
                id.get()
            ),
            Self::ConnectorLimitMismatch { id } => write!(
                formatter,
                "connector read fact {} does not exactly classify the requested limit",
                id.get()
            ),
            Self::ConnectorPropertyOrdinalOutOfRange {
                id,
                ordinal,
                projection_len,
            } => write!(
                formatter,
                "connector read fact {} property ordinal {ordinal} is outside projection width {projection_len}",
                id.get()
            ),
            Self::ConnectorPropertyDuplicateOrdinal {
                id,
                property,
                ordinal,
            } => write!(
                formatter,
                "connector read fact {} repeats request ordinal {ordinal} in {property}",
                id.get()
            ),
            Self::ConnectorDistributionHasNoKeys { id, distribution } => write!(
                formatter,
                "connector read fact {} declares {distribution} distribution without keys",
                id.get()
            ),
            Self::ConnectorPartitionSchemeInvalid { id, reason } => write!(
                formatter,
                "connector read fact {} has an invalid partition scheme: {reason}",
                id.get()
            ),
            Self::DuplicateMaterializedViewDefinition { id, identity } => write!(
                formatter,
                "materialized-view fact {} repeats definition {identity:?}",
                id.get()
            ),
            Self::MaterializedViewBaseMismatch { id, base } => write!(
                formatter,
                "materialized-view fact {} contains unrequested base relation `{base}`",
                id.get()
            ),
            Self::EmptyFailureReason { id } => {
                write!(
                    formatter,
                    "completion fact {} has an empty failure reason",
                    id.get()
                )
            }
            Self::InvalidDisplayAnnotation => {
                formatter.write_str("display annotation key must not be empty")
            }
            Self::BudgetExceeded {
                resource,
                limit,
                attempted,
            } => write!(
                formatter,
                "completion {resource:?} budget is {limit}, attempted {attempted}"
            ),
            Self::ResourceCountOverflow(resource) => {
                write!(formatter, "completion {resource:?} accounting overflowed")
            }
            Self::PlanVersionMismatch { expected, actual } => write!(
                formatter,
                "completed physical plan version {:?} does not match compilation version {:?}",
                actual, expected
            ),
            Self::PlanValidation(error) => write!(formatter, "physical plan is invalid: {error}"),
            Self::PlanIsIncomplete => {
                formatter.write_str("physical plan compilation is incomplete")
            }
        }
    }
}

impl std::error::Error for CompletionProtocolError {}

#[derive(Debug)]
pub enum SqlCompileProgressError {
    Compile(SqlCompileError),
    Protocol(CompletionProtocolError),
}

impl fmt::Display for SqlCompileProgressError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Compile(error) => error.fmt(formatter),
            Self::Protocol(error) => error.fmt(formatter),
        }
    }
}

impl std::error::Error for SqlCompileProgressError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Compile(source) => Some(source),
            Self::Protocol(source) => Some(source),
        }
    }
}

impl From<SqlCompileError> for SqlCompileProgressError {
    fn from(error: SqlCompileError) -> Self {
        Self::Compile(error)
    }
}

impl From<CompletionProtocolError> for SqlCompileProgressError {
    fn from(error: CompletionProtocolError) -> Self {
        Self::Protocol(error)
    }
}

fn advance_step(
    step: CompilerStep,
    mut tracking: CompletionTracking,
    control: &super::SqlCompileControl,
) -> Result<SqlCompileProgress, SqlCompileProgressError> {
    match step {
        CompilerStep::Io(_) => Err(SqlCompileError::InvalidRequest(
            "IO facts require a display consumer".into(),
        )
        .into()),
        CompilerStep::Need {
            batch,
            continuation,
        } => {
            if batch.kind() != continuation.kind() {
                return Err(CompletionProtocolError::ContinuationKindMismatch {
                    need: batch.kind(),
                    continuation: continuation.kind(),
                }
                .into());
            }
            reserve_need_batch(&mut tracking, &batch, continuation.is_catalog_discovery())?;
            Ok(SqlCompileProgress::Incomplete(SqlCompilation {
                needs: batch,
                continuation,
                tracking,
            }))
        }
        CompilerStep::Ready {
            version,
            draft,
            display_intent,
            display_annotations,
        } => complete(
            version,
            *draft,
            display_intent,
            display_annotations,
            control,
        ),
        #[cfg(test)]
        CompilerStep::TestReady {
            version,
            builder,
            display_intent,
            display_annotations,
        } => {
            let plan = builder
                .finish_observed(control)
                .map_err(completion_plan_construction_error)?;
            complete_source(
                version,
                CompletedPlanSource::StructurallyUntrusted(Box::new(plan)),
                display_intent,
                display_annotations,
            )
        }
    }
}

fn validate_facts(
    needs: &SqlNeedBatch,
    facts: &SqlFactBatch,
) -> Result<(), CompletionProtocolError> {
    let expected_kind = needs.kind();
    let actual_kind = facts.kind();
    if expected_kind != actual_kind {
        return Err(CompletionProtocolError::FactBatchKindMismatch {
            expected: expected_kind,
            actual: actual_kind,
        });
    }
    let expected = needs.ids().collect::<BTreeSet<_>>();
    let mut actual = BTreeSet::new();
    for id in facts.ids() {
        if !actual.insert(id) {
            return Err(CompletionProtocolError::DuplicateFact(id));
        }
        if !expected.contains(&id) {
            return Err(CompletionProtocolError::UnexpectedFact(id));
        }
    }
    if facts.len() != expected.len() {
        if let Some(id) = expected.iter().find(|id| !actual.contains(id)) {
            return Err(CompletionProtocolError::MissingFact(*id));
        }
        return Err(CompletionProtocolError::FactCountMismatch {
            expected: expected.len(),
            actual: facts.len(),
        });
    }

    validate_fact_semantics(needs, facts)
}

fn complete(
    version: PlanVersionId,
    draft: LoweredSqlPhysicalDraft,
    display_intent: SqlDisplayIntent,
    display_annotations: Box<[SqlDisplayAnnotation]>,
    control: &super::SqlCompileControl,
) -> Result<SqlCompileProgress, SqlCompileProgressError> {
    let source = draft
        .finish_with_dependency_observer_observed(control)
        .map_err(completion_plan_publication_error)?;
    complete_source(
        version,
        CompletedPlanSource::Authored(source),
        display_intent,
        display_annotations,
    )
}

fn completion_plan_publication_error(
    error: crate::planner::distributed::build::SqlPublicationError,
) -> SqlCompileProgressError {
    match error {
        crate::planner::distributed::build::SqlPublicationError::Construction(error) => {
            completion_plan_construction_error(error)
        }
        crate::planner::distributed::build::SqlPublicationError::Support(error) => {
            SqlCompileProgressError::Compile(error.into_compile_error())
        }
    }
}

fn completion_plan_construction_error(
    error: novarocks_physical_plan::PlanConstructionError,
) -> SqlCompileProgressError {
    match error {
        novarocks_physical_plan::PlanConstructionError::Constants(
            novarocks_physical_plan::ConstantReferenceError::Control(error),
        ) => SqlCompileProgressError::Compile(SqlCompileError::from(error)),
        error => SqlCompileProgressError::Protocol(CompletionProtocolError::PlanValidation(
            error.to_string(),
        )),
    }
}

fn complete_source(
    version: PlanVersionId,
    plan: CompletedPlanSource,
    display_intent: SqlDisplayIntent,
    display_annotations: Box<[SqlDisplayAnnotation]>,
) -> Result<SqlCompileProgress, SqlCompileProgressError> {
    if plan.plan().version() != version {
        return Err(CompletionProtocolError::PlanVersionMismatch {
            expected: version,
            actual: plan.plan().version(),
        }
        .into());
    }
    Ok(SqlCompileProgress::Complete(SqlCompletedPlan {
        plan,
        display_intent,
        display_annotations,
    }))
}

fn reserve_need_batch(
    tracking: &mut CompletionTracking,
    needs: &SqlNeedBatch,
    catalog_discovery: bool,
) -> Result<(), CompletionProtocolError> {
    if needs.is_empty() {
        return Err(CompletionProtocolError::EmptyNeedBatch(needs.kind()));
    }
    let mut batch_ids = BTreeSet::new();
    for id in needs.ids() {
        if !batch_ids.insert(id) {
            return Err(CompletionProtocolError::DuplicateNeed(id));
        }
        if tracking.seen_needs.contains(&id) {
            return Err(CompletionProtocolError::NeedWasAlreadyIssued(id));
        }
    }
    let rounds = tracking.usage.rounds.checked_add(1).ok_or(
        CompletionProtocolError::ResourceCountOverflow(CompletionResource::Rounds),
    )?;
    let count = u32::try_from(needs.len()).map_err(|_| {
        CompletionProtocolError::ResourceCountOverflow(CompletionResource::BatchItems)
    })?;
    let distinct = tracking.usage.distinct_needs.checked_add(count).ok_or(
        CompletionProtocolError::ResourceCountOverflow(CompletionResource::DistinctNeeds),
    )?;
    let discovery_rounds = tracking
        .catalog_discovery_rounds
        .checked_add(u32::from(catalog_discovery))
        .ok_or(CompletionProtocolError::ResourceCountOverflow(
            CompletionResource::Rounds,
        ))?;
    let fixed_rounds = rounds.checked_sub(discovery_rounds).ok_or(
        CompletionProtocolError::ResourceCountOverflow(CompletionResource::Rounds),
    )?;
    check_budget(
        CompletionResource::Rounds,
        tracking.limits.max_rounds,
        fixed_rounds,
    )?;
    check_budget(
        CompletionResource::BatchItems,
        tracking.limits.max_distinct_needs,
        count,
    )?;
    check_budget(
        CompletionResource::DistinctNeeds,
        tracking.limits.max_distinct_needs,
        distinct,
    )?;
    tracking.catalog_discovery_rounds = discovery_rounds;
    tracking.usage = CompletionUsage {
        rounds,
        distinct_needs: distinct,
    };
    tracking.seen_needs.extend(batch_ids);
    Ok(())
}

fn validate_fact_semantics(
    needs: &SqlNeedBatch,
    facts: &SqlFactBatch,
) -> Result<(), CompletionProtocolError> {
    match (needs, facts) {
        (SqlNeedBatch::RelationAccess { .. }, SqlFactBatch::RelationAccess(_)) => {}
        (SqlNeedBatch::TableChanges(needs), SqlFactBatch::TableChanges(facts)) => {
            let expected = needs
                .iter()
                .map(|need| (need.id(), need))
                .collect::<BTreeMap<_, _>>();
            for fact in facts {
                if !fact.matches(expected[&fact.id()]) {
                    return Err(CompletionProtocolError::InvalidFact {
                        id: fact.id(),
                        reason: "table_changes relation fact differs from its invocation",
                    });
                }
            }
        }
        (SqlNeedBatch::RelationArguments(needs), SqlFactBatch::RelationArguments(facts)) => {
            let expected = needs
                .iter()
                .map(|need| (need.id(), need))
                .collect::<BTreeMap<_, _>>();
            for fact in facts {
                if !fact.matches(expected[&fact.id()]) {
                    return Err(CompletionProtocolError::InvalidFact {
                        id: fact.id(),
                        reason: "relation argument fact differs from the prepared expression",
                    });
                }
            }
        }
        (SqlNeedBatch::CatalogRelations(needs), SqlFactBatch::CatalogRelations(facts)) => {
            let expected = needs
                .iter()
                .map(|need| {
                    (
                        need.id,
                        (
                            &need.relation,
                            need.target,
                            need.local_view_shadow,
                            need.definition_context,
                            &need.subject,
                            need.policy.is_some(),
                        ),
                    )
                })
                .collect::<BTreeMap<_, _>>();
            for fact in facts.iter() {
                let (
                    expected_relation,
                    expected_target,
                    expected_shadow,
                    expected_definition,
                    expected_subject,
                    expects_policy,
                ) = expected[&fact.id];
                // Compare the original SQL request here. The physical result is
                // checked against its terminal identity by validate_resolved_target.
                let (relation, target, shadow) = match fact.origin.as_deref() {
                    Some(origin) => (&origin.relation, origin.target, origin.local_view_shadow),
                    None => (&fact.relation, fact.target, fact.local_view_shadow),
                };
                if expected_relation != relation {
                    return Err(CompletionProtocolError::CatalogRelationMismatch {
                        id: fact.id,
                        expected: Box::new(expected_relation.clone()),
                        actual: Box::new(relation.clone()),
                    });
                }
                if expected_target != target
                    || expected_shadow != shadow
                    || expected_definition != fact.definition_context
                    || expected_subject != &fact.subject
                    || expects_policy
                        != matches!(fact.outcome(), CatalogRelationOutcome::Policies(_))
                {
                    return Err(CompletionProtocolError::CatalogLookupTargetMismatch {
                        id: fact.id,
                    });
                }
            }
        }
        (SqlNeedBatch::Statistics(needs), SqlFactBatch::Statistics(facts)) => {
            let expected = needs
                .iter()
                .map(|need| (need.id, need))
                .collect::<BTreeMap<_, _>>();
            for fact in facts.iter() {
                let need = expected[&fact.id];
                let binding = need.binding;
                if fact.binding != binding || statistics_binding(&fact.evidence) != binding {
                    return Err(CompletionProtocolError::StatisticsBindingMismatch {
                        id: fact.id,
                        expected: binding,
                        actual: fact.binding,
                    });
                }
                validate_statistics_metric_coverage(fact.id, &need.metrics, &fact.metrics)?;
                if let DmlStatisticsEvidence::Available { evidence, .. } = &fact.evidence {
                    let evidence_metrics = evidence.metrics().keys().cloned().collect::<Vec<_>>();
                    validate_statistics_metric_coverage(fact.id, &need.metrics, &evidence_metrics)?;
                }
            }
        }
        (SqlNeedBatch::MaterializedViews(needs), SqlFactBatch::MaterializedViews(facts)) => {
            let expected = needs
                .iter()
                .map(|need| (need.id, need))
                .collect::<BTreeMap<_, _>>();
            for fact in facts.iter() {
                let need = expected[&fact.id];
                let requested = need.referenced_relations.iter().collect::<HashSet<_>>();
                let MaterializedViewOutcome::Observed(definitions) = &fact.outcome else {
                    continue;
                };
                let mut identities = HashSet::new();
                for definition in definitions {
                    let identity = definition.identity();
                    if !identities.insert(identity) {
                        return Err(
                            CompletionProtocolError::DuplicateMaterializedViewDefinition {
                                id: fact.id,
                                identity: identity.clone(),
                            },
                        );
                    }
                    let bases = definition.completion_base_table_refs();
                    if bases.is_empty() {
                        return Err(CompletionProtocolError::MaterializedViewBaseMismatch {
                            id: fact.id,
                            base: Box::from("<empty>"),
                        });
                    }
                    for base in bases {
                        if !requested.contains(base) {
                            return Err(CompletionProtocolError::MaterializedViewBaseMismatch {
                                id: fact.id,
                                base: base.fqn().into_boxed_str(),
                            });
                        }
                    }
                }
            }
        }
        (SqlNeedBatch::ConnectorRelations(needs), SqlFactBatch::ConnectorRelations(facts)) => {
            let expected = needs
                .iter()
                .map(|n| (n.id, &n.request))
                .collect::<BTreeMap<_, _>>();
            let accepted = facts
                .iter()
                .filter_map(|f| f.guarantee.as_ref().map(|g| (f.id, g)))
                .collect::<BTreeMap<_, _>>();
            for (&id, guarantee) in &accepted {
                let valid = match &expected[&id] {
                    RelationRequest::Base { .. } => matches!(
                        guarantee,
                        novarocks_connector_types::relation::RelationGuarantee::Exact
                    ),
                    RelationRequest::Apply { inputs, proposal } => {
                        guarantee.validates(&proposal.operation)
                            && inputs.iter().all(|input| {
                                !expected.contains_key(input)
                                    || accepted.get(input).is_some_and(|g| g.complete())
                            })
                    }
                };
                if !valid {
                    return Err(CompletionProtocolError::InvalidFact {
                        id,
                        reason: "invalid connector relation guarantee",
                    });
                }
            }
        }
        (SqlNeedBatch::ConnectorReads(needs), SqlFactBatch::ConnectorReads(facts)) => {
            let expected = needs
                .iter()
                .map(|need| (need.id, need))
                .collect::<BTreeMap<_, _>>();
            for fact in facts.iter() {
                let need = expected[&fact.id];
                if fact.binding != need.binding {
                    return Err(CompletionProtocolError::ConnectorBindingMismatch { id: fact.id });
                }
                if fact.occurrence != need.occurrence {
                    return Err(CompletionProtocolError::ConnectorOccurrenceMismatch {
                        id: fact.id,
                        expected: need.occurrence,
                        actual: fact.occurrence,
                    });
                }
                validate_connector_contract(need, &fact.contract)?;
            }
        }
        (
            SqlNeedBatch::ConnectorInputs {
                reads: needs,
                system_tables: system_needs,
            },
            SqlFactBatch::ConnectorInputs {
                reads: facts,
                system_tables: system_facts,
            },
        ) => {
            let expected = needs
                .iter()
                .map(|need| (need.id, need))
                .collect::<BTreeMap<_, _>>();
            for fact in facts {
                let need = expected
                    .get(&fact.id)
                    .ok_or(CompletionProtocolError::InvalidFact {
                        id: fact.id,
                        reason: "read fact belongs to another connector input domain",
                    })?;
                if fact.binding != need.binding || fact.occurrence != need.occurrence {
                    return Err(CompletionProtocolError::InvalidFact {
                        id: fact.id,
                        reason: "read fact differs from its exact binding or occurrence",
                    });
                }
                validate_connector_contract(need, &fact.contract)?;
            }
            let expected = system_needs
                .iter()
                .map(|need| (need.id, need))
                .collect::<BTreeMap<_, _>>();
            for fact in system_facts {
                if expected.get(&fact.id()).copied() != Some(&fact.request) {
                    return Err(CompletionProtocolError::InvalidFact {
                        id: fact.id(),
                        reason: "system table snapshot differs from its exact request",
                    });
                }
            }
        }
        _ => unreachable!("fact batch kind was validated"),
    }
    Ok(())
}

fn validate_connector_contract(
    need: &ConnectorReadNeed,
    contract: &ConnectorReadStaticContract,
) -> Result<(), CompletionProtocolError> {
    if contract.sql_binding != need.binding {
        return Err(CompletionProtocolError::ConnectorBindingMismatch { id: need.id });
    }
    if contract.request != ConnectorReadRequestBinding::from_need(need) {
        return Err(CompletionProtocolError::ConnectorRequestMismatch { id: need.id });
    }
    if contract.read.relation.kind() != need.relation.relation_kind() {
        return Err(CompletionProtocolError::ConnectorRelationKindMismatch { id: need.id });
    }
    if contract.metadata_kind.is_some()
        != matches!(need.relation, ConnectorReadRelationNeed::Metadata { .. })
    {
        return Err(CompletionProtocolError::ConnectorRelationKindMismatch { id: need.id });
    }
    let read_binding = &contract.read.binding;
    if !connector_payload_matches_binding(
        contract.read.relation.table(),
        read_binding,
        ConnectorCodecCategory::ReadTable,
    ) || !connector_payload_matches_binding(
        contract.read.relation.view(),
        read_binding,
        ConnectorCodecCategory::ReadView,
    ) {
        return Err(CompletionProtocolError::ConnectorEnvelopeMismatch { id: need.id });
    }
    if contract.schema.len() != need.columns.len()
        || contract
            .schema
            .iter()
            .zip(need.columns.iter())
            .any(|(actual, requested)| {
                actual.request_ordinal != requested.ordinal
                    || actual.engine_type != requested.engine_type
                    || actual.execution_type() != &requested.engine_type
            })
    {
        return Err(CompletionProtocolError::ConnectorProjectionMismatch { id: need.id });
    }
    if contract.schema.iter().any(|field| {
        !connector_payload_matches_binding(
            &field.column.column_payload,
            read_binding,
            ConnectorCodecCategory::ReadColumn,
        )
    }) {
        return Err(CompletionProtocolError::ConnectorEnvelopeMismatch { id: need.id });
    }
    let expected_predicates = need
        .predicates
        .iter()
        .map(ConnectorReadPredicateNeed::occurrence)
        .collect::<BTreeSet<_>>();
    let actual_predicates = contract
        .predicates
        .iter()
        .map(ConnectorReadPredicateFact::occurrence)
        .collect::<BTreeSet<_>>();
    // A single Filter was negotiated. A widened or compound offer keeps
    // every original expression, even if the connector accepted its summary.
    let claims_exact = contract
        .predicates
        .iter()
        .any(|fact| fact.guarantee == ScanFilterDecision::Exact);
    if actual_predicates.len() != contract.predicates.len()
        || actual_predicates != expected_predicates
        || (claims_exact
            && (need.predicates.iter().any(|need| !need.exact_eligible())
                || contract
                    .predicates
                    .iter()
                    .any(|fact| fact.guarantee != ScanFilterDecision::Exact)))
    {
        return Err(CompletionProtocolError::ConnectorPredicateMismatch { id: need.id });
    }
    let limit_matches = matches!(
        (need.limit, contract.limit),
        (None, ConnectorReadLimitFact::NotRequested)
    ) || matches!(
        (need.limit, contract.limit),
        (Some(expected), ConnectorReadLimitFact::Exact(actual) | ConnectorReadLimitFact::Residual(actual))
            if expected == actual
    );
    if !limit_matches {
        return Err(CompletionProtocolError::ConnectorLimitMismatch { id: need.id });
    }
    validate_connector_properties(need, &contract.provided_properties)?;
    Ok(())
}

fn validate_connector_properties(
    need: &ConnectorReadNeed,
    properties: &ProjectedReadProperties,
) -> Result<(), CompletionProtocolError> {
    let validate_ordinal = |ordinal: u32| {
        let in_range = usize::try_from(ordinal)
            .ok()
            .is_some_and(|ordinal| ordinal < need.columns.len());
        if in_range {
            Ok(())
        } else {
            Err(
                CompletionProtocolError::ConnectorPropertyOrdinalOutOfRange {
                    id: need.id,
                    ordinal,
                    projection_len: need.columns.len(),
                },
            )
        }
    };
    let validate_unique =
        |property: &'static str, ordinals: &[u32]| -> Result<(), CompletionProtocolError> {
            let mut seen = BTreeSet::new();
            for &ordinal in ordinals {
                validate_ordinal(ordinal)?;
                if !seen.insert(ordinal) {
                    return Err(CompletionProtocolError::ConnectorPropertyDuplicateOrdinal {
                        id: need.id,
                        property,
                        ordinal,
                    });
                }
            }
            Ok(())
        };

    match &properties.distribution {
        ProjectedReadDistribution::Unconstrained
        | ProjectedReadDistribution::Singleton
        | ProjectedReadDistribution::RoundRobin => {}
        ProjectedReadDistribution::Hash { keys, scheme } => {
            if keys.is_empty() {
                return Err(CompletionProtocolError::ConnectorDistributionHasNoKeys {
                    id: need.id,
                    distribution: "hash",
                });
            }
            validate_unique("hash distribution", keys)?;
            if scheme.admissible.min == 0
                || scheme.admissible.max < scheme.admissible.min
                || (scheme.admissible.requires_power_of_two
                    && scheme
                        .admissible
                        .min
                        .checked_next_power_of_two()
                        .is_none_or(|first| first > scheme.admissible.max))
            {
                return Err(CompletionProtocolError::ConnectorPartitionSchemeInvalid {
                    id: need.id,
                    reason: "hash count domain is empty",
                });
            }
            if keys.iter().any(|ordinal| {
                let ordinal = usize::try_from(*ordinal)
                    .expect("validated connector ordinal always fits usize");
                !scheme
                    .algorithm
                    .supports_partition_value_type(&need.columns[ordinal].engine_type)
            }) {
                return Err(CompletionProtocolError::ConnectorPartitionSchemeInvalid {
                    id: need.id,
                    reason: "hash algorithm does not support a key type",
                });
            }
        }
        ProjectedReadDistribution::BucketShuffle { keys, scheme } => {
            if keys.is_empty() {
                return Err(CompletionProtocolError::ConnectorDistributionHasNoKeys {
                    id: need.id,
                    distribution: "bucket-shuffle",
                });
            }
            validate_unique("bucket-shuffle distribution", keys)?;
            if scheme.bucket_count == 0
                || scheme.ordinal_domain.first_ordinal != 0
                || scheme.ordinal_domain.ordinal_count != scheme.bucket_count
                || scheme.ordinal_domain.evidence_digest == [0; 32]
            {
                return Err(CompletionProtocolError::ConnectorPartitionSchemeInvalid {
                    id: need.id,
                    reason: "bucket ordinal domain is incomplete",
                });
            }
            if keys.iter().any(|ordinal| {
                let ordinal = usize::try_from(*ordinal)
                    .expect("validated connector ordinal always fits usize");
                !scheme
                    .hash
                    .supports_partition_value_type(&need.columns[ordinal].engine_type)
            }) {
                return Err(CompletionProtocolError::ConnectorPartitionSchemeInvalid {
                    id: need.id,
                    reason: "bucket hash algorithm does not support a key type",
                });
            }
        }
    }

    let ordering = properties
        .ordering
        .iter()
        .map(|key| key.request_ordinal)
        .collect::<Vec<_>>();
    validate_unique("ordering", &ordering)
}

fn connector_payload_matches_binding(
    payload: &ConnectorEncodedPayload,
    binding: &ConnectorReadBinding,
    category: ConnectorCodecCategory,
) -> bool {
    payload.header().connector_name() == binding.connector_name()
        && payload.header().catalog() == binding.catalog_handle()
        && payload.header().category() == category
}

fn connector_expression_node_count(expression: &ConnectorExpression) -> usize {
    match expression {
        ConnectorExpression::Constant { .. } | ConnectorExpression::Variable { .. } => 1,
        ConnectorExpression::FieldDereference { target, .. } => {
            1 + connector_expression_node_count(target)
        }
        ConnectorExpression::Call { arguments, .. } => {
            1 + arguments
                .iter()
                .map(connector_expression_node_count)
                .sum::<usize>()
        }
    }
}

fn statistics_binding(evidence: &DmlStatisticsEvidence) -> SqlTableBindingId {
    match evidence {
        DmlStatisticsEvidence::Available { binding, .. }
        | DmlStatisticsEvidence::Missing { binding, .. }
        | DmlStatisticsEvidence::Fatal { binding, .. } => *binding,
    }
}

fn validate_statistics_metric_coverage(
    id: CompileNeedId,
    expected: &[StatisticsMetric],
    actual: &[StatisticsMetric],
) -> Result<(), CompletionProtocolError> {
    let mut actual_set = BTreeSet::new();
    for metric in actual {
        if !actual_set.insert(metric) {
            return Err(CompletionProtocolError::StatisticsMetricDuplicate {
                id,
                metric: metric.clone(),
            });
        }
    }
    let expected_set = expected.iter().collect::<BTreeSet<_>>();
    if let Some(metric) = expected_set.difference(&actual_set).next() {
        return Err(CompletionProtocolError::StatisticsMetricMissing {
            id,
            metric: (*metric).clone(),
        });
    }
    if let Some(metric) = actual_set.difference(&expected_set).next() {
        return Err(CompletionProtocolError::StatisticsMetricExtra {
            id,
            metric: (*metric).clone(),
        });
    }
    Ok(())
}

fn validate_relation_identity(identity: &TableIdentity) -> Result<(), CompletionProtocolError> {
    if identity.catalog.trim().is_empty()
        || identity.namespace.trim().is_empty()
        || identity.table.trim().is_empty()
    {
        return Err(CompletionProtocolError::InvalidRelationIdentity(Box::new(
            identity.clone(),
        )));
    }
    Ok(())
}

fn check_budget<T>(
    resource: CompletionResource,
    limit: T,
    attempted: T,
) -> Result<(), CompletionProtocolError>
where
    T: Copy + Into<u64> + Ord,
{
    if attempted > limit {
        return Err(CompletionProtocolError::BudgetExceeded {
            resource,
            limit: limit.into(),
            attempted: attempted.into(),
        });
    }
    Ok(())
}

/// Needs a role adapter can be proved against.
///
/// A need is normally minted only by compilation, and that is what keeps a role
/// from answering questions the compiler would never ask. But a role's answer
/// has to be provable on its own - whether an absent relation becomes a fact or
/// an error is a decision with no plan in it - so these mint one directly.
/// They exist only under `test-support`, so no product build can reach them.
#[cfg(novarocks_dev_controls)]
pub mod fixtures {
    use super::{
        CatalogLookupTarget, CatalogRelationNeed, CompileNeedId, CompletionProtocolError,
        ConnectorReadColumnNeed, ConnectorReadNeed, ConnectorReadPredicateNeed,
        ConnectorReadRelationNeed, MaterializedViewNeed, SqlTableBindingId, StatisticsMetric,
        StatisticsNeed, TableIdentity,
    };

    /// Supply a timestamp result to catalog-only fixtures without evaluating SQL.
    pub fn evaluated_timestamp(mut need: CatalogRelationNeed, millis: i64) -> CatalogRelationNeed {
        assert!(need.needs_timestamp());
        need.selection.as_mut().unwrap().key =
            Some(crate::planning::catalog::SqlTimeTravelSelection::TimestampMillis(millis));
        need
    }

    pub fn catalog_relation_need(
        id: u32,
        relation: TableIdentity,
        target: CatalogLookupTarget,
    ) -> Result<CatalogRelationNeed, CompletionProtocolError> {
        CatalogRelationNeed::try_new(CompileNeedId::new(id), relation, target)
    }

    pub fn statistics_need(
        id: u32,
        binding: SqlTableBindingId,
        metrics: impl Into<Box<[StatisticsMetric]>>,
    ) -> Result<StatisticsNeed, CompletionProtocolError> {
        StatisticsNeed::try_new(CompileNeedId::new(id), binding, metrics)
    }

    pub fn materialized_view_need(
        id: u32,
        referenced_relations: impl Into<Box<[TableIdentity]>>,
    ) -> Result<MaterializedViewNeed, CompletionProtocolError> {
        MaterializedViewNeed::try_new(CompileNeedId::new(id), referenced_relations)
    }

    pub fn select_relation_for_read(mut need: ConnectorReadNeed, id: u32) -> ConnectorReadNeed {
        need.selected_relation = Some(CompileNeedId::new(id));
        for column in need.columns.iter_mut() {
            column.relation_column_index = Some(column.ordinal);
        }
        need
    }

    pub fn connector_read_need(
        id: u32,
        occurrence: novarocks_physical_plan::ConnectorReadOccurrenceId,
        binding: SqlTableBindingId,
        relation: ConnectorReadRelationNeed,
        columns: impl Into<Box<[ConnectorReadColumnNeed]>>,
        predicates: impl Into<Box<[ConnectorReadPredicateNeed]>>,
        limit: Option<u64>,
    ) -> Result<ConnectorReadNeed, CompletionProtocolError> {
        ConnectorReadNeed::try_new(
            CompileNeedId::new(id),
            occurrence,
            binding,
            relation,
            columns,
            predicates,
            limit,
        )
    }

    pub const fn connector_predicate_occurrence(
        value: u32,
    ) -> super::ConnectorPredicateOccurrenceId {
        super::ConnectorPredicateOccurrenceId::new(value)
    }

    pub fn connector_read_predicate_need(
        occurrence: super::ConnectorPredicateOccurrenceId,
        constraint: super::Constraint<u32>,
    ) -> super::ConnectorReadPredicateNeed {
        super::ConnectorReadPredicateNeed::new(occurrence, constraint, true, true)
    }

    pub fn connector_read_column_need(
        ordinal: u32,
        name: &str,
        engine_type: novarocks_physical_plan::ValueType,
        connector_type: novarocks_connector_types::ConnectorValueType,
    ) -> Result<ConnectorReadColumnNeed, CompletionProtocolError> {
        ConnectorReadColumnNeed::try_new(ordinal, name, engine_type, connector_type)
    }
}

#[cfg(test)]
mod tests;
