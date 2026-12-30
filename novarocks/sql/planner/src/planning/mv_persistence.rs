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

//! Flat CREATE-time persistence facts projected from SQL analysis.
//!
//! These values preserve semantic order and occurrence qualification without
//! exposing or copying the analyzer tree. Connector stable identities
//! are intentionally absent: the application joins them from the exact
//! CREATE-time observations.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::datatypes::DataType;
use novarocks_functions::{
    AggregateBindingSelection, AggregateMaintenanceContract, FunctionArgument, FunctionResultType,
    PersistentAggregateContract, ResolvedFunctionBinding,
};
use novarocks_scalar_types::{
    AggregateStateArgumentContract, CanonicalFactWriter, DecimalOverflowPolicy,
    FunctionArgumentType, FunctionValueType, PartitionHashAlgorithm, ValueTypeRef,
};
use novarocks_sql_parser::ast::AstVec;

use crate::analysis::cte::{CTERegistry, CteDefinitionKind};
use crate::analysis::{ExprKind, LiteralValue, QueryBody, Relation, ResolvedQuery, TypedExpr};
use crate::analyze_error::AnalyzeError;
use crate::binding::SqlTableBindingId;
use crate::column_id::ColumnId;
use crate::compiler::SqlMvRelationOccurrenceId;
use crate::planner::table::{ScanSource, SqlMvReadSelection, SqlScanKind};
use crate::planning::catalog::{SqlMvReadChoice, SqlMvViewDependency};
use crate::planning::mv::validate_mv_union_all;
use crate::planning::mv_aggregate_layout::{
    AGGREGATE_UNION_BRANCH_COLUMN, SqlMvAggregateStateCall, SqlMvAggregateStateColumn,
    SqlMvAggregateStateGroupKey, SqlMvAggregateStateRelation, SqlMvAggregateStateTableLayout,
    aggregate_union_branch_identity,
};

/// A readable relation whose result has no comparable data version.
/// These occurrences receive no synthetic table bindings.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SqlMvUnknownSource {
    pub occurrence_id: u32,
    pub kind: SqlMvUnknownSourceKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SqlMvUnknownSourceKind {
    System,
    IcebergMetadata,
    TableChanges,
}

/// Complete SQL-owned input for CREATE-time MV persistence mapping.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SqlMvCreatePersistenceFacts {
    unknown_sources: Vec<SqlMvUnknownSource>,
    relation_occurrences: Vec<SqlMvPersistenceRelationOccurrenceFacts>,
    outputs: Vec<SqlMvPersistenceOutputFacts>,
    aggregates: Vec<SqlMvPersistenceAggregateFacts>,
    union_branches: Vec<SqlMvPersistenceUnionBranchFacts>,
    partition_replacement_sources: Option<Vec<(SqlMvRelationOccurrenceId, Vec<bool>)>>,
    aggregate_partition_isolation: Option<SqlMvAggregatePartitionIsolation>,
    view_dependencies: Vec<SqlMvViewDependency>,
    field_uses: Vec<SqlMvFieldUse>,
}

impl SqlMvCreatePersistenceFacts {
    pub fn unknown_sources(&self) -> &[SqlMvUnknownSource] {
        &self.unknown_sources
    }

    pub fn relation_occurrences(&self) -> &[SqlMvPersistenceRelationOccurrenceFacts] {
        &self.relation_occurrences
    }

    pub fn outputs(&self) -> &[SqlMvPersistenceOutputFacts] {
        &self.outputs
    }

    pub fn aggregates(&self) -> &[SqlMvPersistenceAggregateFacts] {
        &self.aggregates
    }

    pub fn view_dependencies(&self) -> &[SqlMvViewDependency] {
        &self.view_dependencies
    }

    pub fn field_uses(&self) -> &[SqlMvFieldUse] {
        &self.field_uses
    }

    /// Ordered UNION ALL leaves. A non-UNION query has no branch records.
    /// The original source occurrence and direct, same-type output columns
    /// for each row-preserving single-table UNION ALL leaf.
    pub fn partition_replacement_sources(
        &self,
    ) -> Option<&[(SqlMvRelationOccurrenceId, Vec<bool>)]> {
        self.partition_replacement_sources.as_deref()
    }

    pub fn union_branches(&self) -> &[SqlMvPersistenceUnionBranchFacts] {
        &self.union_branches
    }

    pub fn aggregate_partition_isolation(&self) -> Option<&SqlMvAggregatePartitionIsolation> {
        self.aggregate_partition_isolation.as_ref()
    }
}

/// Bound group-to-source witnesses for a direct single-source aggregate.
/// This describes the definition. The application still has to prove exact
/// transformed partition coverage on both frozen window endpoints.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SqlMvAggregatePartitionIsolation {
    pub occurrence_id: SqlMvRelationOccurrenceId,
    pub fields: Vec<SqlMvAggregatePartitionField>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SqlMvAggregatePartitionField {
    pub group_ordinal: u32,
    pub field: SqlMvPersistenceSourceFieldReference,
    pub value_type: FunctionValueType,
}
/// One syntactic base-relation occurrence in left-to-right depth-first order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SqlMvPersistenceRelationOccurrenceFacts {
    occurrence_id: SqlMvRelationOccurrenceId,
    catalog: String,
    namespace: String,
    relation: String,
    qualifier: String,
    binding: SqlTableBindingId,
    choice: SqlMvReadChoice,
    view_path: Box<[usize]>,
    field_paths: Vec<SqlMvFieldPath>,
    proof_paths: Vec<SqlMvFieldPath>,
    referenced_fields: Vec<SqlMvPersistenceSourceFieldFacts>,
}

impl SqlMvPersistenceRelationOccurrenceFacts {
    pub fn occurrence_id(&self) -> SqlMvRelationOccurrenceId {
        self.occurrence_id
    }

    pub fn catalog(&self) -> &str {
        &self.catalog
    }

    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    pub fn relation(&self) -> &str {
        &self.relation
    }

    pub fn qualifier(&self) -> &str {
        &self.qualifier
    }

    /// The original statement-local binding used by this analyzed scan.
    pub fn binding(&self) -> SqlTableBindingId {
        self.binding
    }

    pub fn read_selection(&self) -> SqlMvReadSelection {
        self.choice.read_selection()
    }

    pub fn choice(&self) -> &SqlMvReadChoice {
        &self.choice
    }

    /// Each index selects an entry in this definition's view_dependencies().
    pub fn view_path(&self) -> &[usize] {
        &self.view_path
    }

    /// Stable SQL occurrence identity. The connector authors the object identity.
    pub fn canonical_bytes(&self) -> Vec<u8> {
        let mut writer = CanonicalFactWriter::new("novarocks.sql.mv-occurrence", 2);
        writer.u32(self.occurrence_id.get());
        writer.sequence(self.view_path.len());
        for view in &self.view_path {
            writer.u64(*view as u64);
        }
        match &self.choice {
            SqlMvReadChoice::Current => writer.u32(1),
            SqlMvReadChoice::Snapshot(id) => {
                writer.u32(2);
                writer.i64(*id);
            }
            SqlMvReadChoice::Branch(name) => {
                writer.u32(3);
                writer.text(name);
            }
            SqlMvReadChoice::Tag(name) => {
                writer.u32(4);
                writer.text(name);
            }
            SqlMvReadChoice::TimestampMillis(ms) => {
                writer.u32(5);
                writer.i64(*ms);
            }
        }
        writer.finish()
    }

    pub fn field_paths(&self) -> &[SqlMvFieldPath] {
        &self.field_paths
    }

    /// Every exact requested leaf, including fields below an independently
    /// consumed subtree. The connector declares how that specific path reads.
    pub fn proof_paths(&self) -> &[SqlMvFieldPath] {
        &self.proof_paths
    }

    /// Top-level referenced fields in source-schema order.
    pub fn referenced_fields(&self) -> &[SqlMvPersistenceSourceFieldFacts] {
        &self.referenced_fields
    }
}

/// A coordinate in the exact schema used to analyze a field access.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SqlMvFieldCoordinate {
    ordinal: u32,
    name: String,
}

impl SqlMvFieldCoordinate {
    pub fn ordinal(&self) -> u32 {
        self.ordinal
    }

    pub fn name(&self) -> &str {
        &self.name
    }
}

/// A connector projection request in one analyzed scan's exact schema.
/// Only the connector's field IDs and type facts carry durable identity.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SqlMvFieldPath {
    fields: Vec<SqlMvFieldCoordinate>,
    whole_subtree: bool,
}

impl SqlMvFieldPath {
    pub fn fields(&self) -> &[SqlMvFieldCoordinate] {
        &self.fields
    }

    pub fn whole_subtree(&self) -> bool {
        self.whole_subtree
    }
}

/// A use in the analyzed definition, addressed independently of ColumnId.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SqlMvFieldUse {
    pub query_path: Vec<SqlMvQueryPathStep>,
    pub location: SqlMvUseLocation,
    pub sources: Arc<SqlMvFieldSources>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum SqlMvQueryPathStep {
    UnionLeft,
    UnionRight,
    From,
    JoinLeft,
    JoinRight,
    ScalarSubquery(u32),
    PredicateSubquery(u32),
    Cte(u32),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum SqlMvUseLocation {
    Output(u32),
    Filter,
    GroupKey(u32),
    Having,
    OrderBy(u32),
    JoinCondition,
    ScalarProbe(u32),
    RelationMarkPredicate(u32),
    PredicateProbe(u32),
    UnnestArgument(u32),
    ValuesItem(u32),
}

/// Ordered sources distinguish derived arguments and UNION branches.
/// An empty argument occupies its original position and contributes no leaf.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum SqlMvFieldSources {
    #[default]
    Empty,
    Field {
        occurrence: SqlMvRelationOccurrenceId,
        path: SqlMvFieldPath,
    },
    Arguments(AstVec<Arc<Self>>),
    UnionAll([Arc<Self>; 2]),
}

impl SqlMvFieldSources {
    #[recursive::recursive]
    fn map_fields(&self, transform: &impl Fn(&mut SqlMvFieldPath)) -> Arc<SqlMvFieldSources> {
        Arc::new(match self {
            Self::Empty => Self::Empty,
            Self::Field { occurrence, path } => {
                let mut path = path.clone();
                transform(&mut path);
                Self::Field {
                    occurrence: *occurrence,
                    path,
                }
            }
            Self::Arguments(children) => Self::Arguments(
                children
                    .iter()
                    .map(|child| child.map_fields(transform))
                    .collect(),
            ),
            Self::UnionAll([left, right]) => {
                Self::UnionAll([left.map_fields(transform), right.map_fields(transform)])
            }
        })
    }

    #[recursive::recursive]
    fn collect_fields<'a>(
        &'a self,
        seen: &mut BTreeSet<*const Self>,
        fields: &mut BTreeSet<(SqlMvRelationOccurrenceId, &'a SqlMvFieldPath)>,
    ) {
        if !seen.insert(std::ptr::from_ref(self)) {
            return;
        }
        match self {
            Self::Empty => {}
            Self::Field { occurrence, path } => {
                fields.insert((*occurrence, path));
            }
            Self::Arguments(children) => {
                for child in children {
                    child.collect_fields(seen, fields);
                }
            }
            Self::UnionAll(children) => {
                for child in children {
                    child.collect_fields(seen, fields);
                }
            }
        }
    }
}

/// SQL binding facts for one referenced field within one occurrence.
///
/// `field_ordinal` is an exact CREATE-time join key into the matching observed
/// schema. It is not a durable field identity and must not be persisted as one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SqlMvPersistenceSourceFieldFacts {
    field_ordinal: u32,
    name: String,
}

impl SqlMvPersistenceSourceFieldFacts {
    pub fn field_ordinal(&self) -> u32 {
        self.field_ordinal
    }

    pub fn name(&self) -> &str {
        &self.name
    }
}

/// One source-field use qualified by a syntactic relation occurrence.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SqlMvPersistenceSourceFieldReference {
    occurrence_id: SqlMvRelationOccurrenceId,
    field_ordinal: u32,
    field_name: String,
}

impl SqlMvPersistenceSourceFieldReference {
    pub fn occurrence_id(&self) -> SqlMvRelationOccurrenceId {
        self.occurrence_id
    }

    pub fn field_ordinal(&self) -> u32 {
        self.field_ordinal
    }

    pub fn field_name(&self) -> &str {
        &self.field_name
    }
}

/// One visible output in SQL result order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SqlMvPersistenceOutputFacts {
    output_ordinal: u32,
    name: String,
    value_type: FunctionValueType,
    source_fields: Vec<SqlMvPersistenceSourceFieldReference>,
    direct_source: Option<SqlMvPersistenceSourceFieldReference>,
    canonical_bytes: Vec<u8>,
}

impl SqlMvPersistenceOutputFacts {
    pub fn output_ordinal(&self) -> u32 {
        self.output_ordinal
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn data_type(&self) -> &DataType {
        self.value_type.data_type()
    }

    pub fn nullable(&self) -> bool {
        self.value_type.nullable()
    }

    pub fn value_type(&self) -> &ValueTypeRef {
        self.value_type.value_type()
    }

    pub fn function_value_type(&self) -> &FunctionValueType {
        &self.value_type
    }

    pub fn canonical_bytes(&self) -> &[u8] {
        &self.canonical_bytes
    }

    pub fn direct_source(&self) -> Option<&SqlMvPersistenceSourceFieldReference> {
        self.direct_source.as_ref()
    }

    pub fn source_fields(&self) -> &[SqlMvPersistenceSourceFieldReference] {
        &self.source_fields
    }
}

/// One analyzed aggregate call in branch/output traversal order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SqlMvPersistenceAggregateFacts {
    aggregate_ordinal: u32,
    branch_ordinal: Option<u32>,
    output_ordinal: Option<u32>,
    function_identity: String,
    semantic_contract: PersistentAggregateContract,
    signature: novarocks_scalar_types::FunctionArgumentTypes,
    logical_argument_count: usize,
    result_type: FunctionValueType,
    selection: AggregateBindingSelection,
    canonical_bytes: Vec<u8>,
    source_fields: Vec<SqlMvPersistenceSourceFieldReference>,
}

impl SqlMvPersistenceAggregateFacts {
    pub fn aggregate_ordinal(&self) -> u32 {
        self.aggregate_ordinal
    }

    pub fn branch_ordinal(&self) -> Option<u32> {
        self.branch_ordinal
    }

    pub fn output_ordinal(&self) -> Option<u32> {
        self.output_ordinal
    }

    pub fn function_identity(&self) -> &str {
        &self.function_identity
    }

    pub fn semantic_contract(&self) -> &PersistentAggregateContract {
        &self.semantic_contract
    }

    pub fn function_id(&self) -> &novarocks_scalar_types::FunctionId {
        &self.semantic_contract.function
    }

    pub fn overload_id(&self) -> &novarocks_scalar_types::FunctionOverloadId {
        &self.semantic_contract.overload
    }

    pub fn argument_types(&self) -> &[FunctionArgumentType] {
        &self.signature[..self.logical_argument_count]
    }

    pub fn result_type(&self) -> &FunctionValueType {
        &self.result_type
    }

    pub fn selection(&self) -> &AggregateBindingSelection {
        &self.selection
    }

    /// Exact selected binding, independent of the call's position and source.
    pub fn canonical_bytes(&self) -> &[u8] {
        &self.canonical_bytes
    }

    pub fn source_fields(&self) -> &[SqlMvPersistenceSourceFieldReference] {
        &self.source_fields
    }
}

/// Membership of one ordered UNION ALL leaf.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SqlMvPersistenceUnionBranchFacts {
    branch_ordinal: u32,
    relation_occurrence_ids: Vec<SqlMvRelationOccurrenceId>,
    output_ordinals: Vec<u32>,
}

impl SqlMvPersistenceUnionBranchFacts {
    pub fn branch_ordinal(&self) -> u32 {
        self.branch_ordinal
    }

    pub fn relation_occurrence_ids(&self) -> &[SqlMvRelationOccurrenceId] {
        &self.relation_occurrence_ids
    }

    pub fn output_ordinals(&self) -> &[u32] {
        &self.output_ordinals
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct FieldUse {
    occurrence_id: SqlMvRelationOccurrenceId,
    path: SqlMvFieldPath,
}

type FieldUses = BTreeSet<FieldUse>;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct ColumnLineage {
    fields: FieldUses,
    sources: Arc<SqlMvFieldSources>,
    passthrough: bool,
}

#[derive(Default)]
struct ProjectionBuilder {
    registry: CTERegistry,
    unknown: Vec<SqlMvUnknownSourceKind>,
    occurrences: Vec<SqlMvPersistenceRelationOccurrenceFacts>,
    source_fields_by_column_id: BTreeMap<ColumnId, ColumnLineage>,
    referenced_fields: FieldUses,
    aggregates: Vec<SqlMvPersistenceAggregateFacts>,
    // The keys are only compared within this borrowed tree and never dereferenced.
    scan_occurrences: BTreeMap<*const crate::analysis::ScanRelation, SqlMvRelationOccurrenceId>,
}

pub(super) fn project_aggregate_state_table_layout(
    query: &ResolvedQuery,
    names: &[String],
    overflow: DecimalOverflowPolicy,
) -> Result<Option<SqlMvAggregateStateTableLayout>, AnalyzeError> {
    let mut leaves = Vec::new();
    let Some(is_union) = collect_union_leaves(query, &mut leaves) else {
        return Ok(None);
    };
    let branches = leaves
        .iter()
        .filter_map(|leaf| match &leaf.body {
            QueryBody::Select(select) if select.has_aggregation => Some(select),
            _ => None,
        })
        .collect::<Vec<_>>();
    let Some(select) = branches.first().copied() else {
        return Ok(None);
    };
    if branches.len() != leaves.len() {
        return Err(unsupported_private_state(
            "aggregate state requires an aggregate on every UNION ALL branch",
        ));
    }
    if branches.iter().any(|branch| branch.repeat.is_some()) {
        return Err(unsupported_private_state(
            "aggregate state does not support grouping sets",
        ));
    }
    if branches
        .iter()
        .any(|branch| branch.group_by.len() != select.group_by.len())
    {
        return Err(unsupported_private_state(
            "aggregate UNION ALL branches have different grouping widths",
        ));
    }
    let mut binding = ProjectionBuilder::default();
    register_query(query, &mut binding)?;
    let fan_in = if is_union {
        None
    } else {
        AggregateFanIn::from_select(select, &binding)?
    };
    let visible_columns = query
        .output_columns
        .iter()
        .filter(|column| !column.is_internal)
        .zip(names)
        .map(|(column, name)| {
            state_column(
                name.clone(),
                column
                    .value_type
                    .with_nullable(true)
                    .map_err(|error| AnalyzeError::internal(error.to_string()))?,
            )
            .map(|field| field.ddl)
        })
        .collect::<Result<Vec<_>, _>>()?;
    if visible_columns.len() != names.len() {
        return Err(AnalyzeError::internal(
            "aggregate state definition lost visible columns",
        ));
    }
    let hash = PartitionHashAlgorithm::for_grouping_keys(
        select
            .group_by
            .iter()
            .map(|group| group.value_type.data_type()),
    );
    if select
        .group_by
        .iter()
        .any(|group| !hash.supports_partition_value_type(&group.value_type))
    {
        return Err(unsupported_private_state(
            "aggregate grouping type cannot be stored or hashed",
        ));
    }
    let relation_id_column = 0;
    let group_hash_column = 1;
    let row_count_column = 2;
    let mut state_columns = vec![
        state_column(
            "_mv_relation_id".into(),
            FunctionValueType::new(DataType::Int32, false),
        )?,
        state_column(
            "_mv_group_hash".into(),
            FunctionValueType::new(DataType::Int64, false),
        )?,
        state_column(
            "_mv_group_count".into(),
            FunctionValueType::new(DataType::Int64, false),
        )?,
    ];
    let mut group_keys = Vec::with_capacity(select.group_by.len() + usize::from(is_union));
    if is_union {
        group_keys.push(SqlMvAggregateStateGroupKey {
            column: state_columns.len(),
            expression_identity: aggregate_union_branch_identity(branches.len()),
        });
        state_columns.push(state_column(
            AGGREGATE_UNION_BRANCH_COLUMN.into(),
            FunctionValueType::new(DataType::Int32, false),
        )?);
    }
    for (ordinal, group) in select.group_by.iter().enumerate() {
        let mut identity = CanonicalFactWriter::new("novarocks.sql.mv-group-expression", 2);
        let mut slots = BTreeMap::new();
        identity.sequence(branches.len());
        for branch in &branches {
            let branch_group = &branch.group_by[ordinal];
            if branch_group.value_type.data_type() != group.value_type.data_type()
                || branch_group.value_type.value_type().kind()
                    != group.value_type.value_type().kind()
            {
                return Err(unsupported_private_state(
                    "aggregate UNION ALL branches have different grouping types",
                ));
            }
            if let Some(fan_in) = &fan_in
                && fan_in.write_group_identity(branch_group, &binding, &mut identity, &mut slots)?
            {
                continue;
            }
            write_group_expression_identity(branch_group, &binding, &mut identity, &mut slots)?;
        }
        group_keys.push(SqlMvAggregateStateGroupKey {
            column: state_columns.len(),
            expression_identity: identity.finish(),
        });
        let value_type = group
            .value_type
            .with_nullable(true)
            .map_err(|error| AnalyzeError::internal(error.to_string()))?;
        state_columns.push(state_column(format!("_mv_key_{ordinal}"), value_type)?);
    }
    let selected_calls = bound_maintenance_calls(select, overflow)?;
    for branch in &branches[1..] {
        if bound_maintenance_calls(branch, overflow)? != selected_calls {
            return Err(unsupported_private_state(
                "aggregate UNION ALL branches have different state contracts",
            ));
        }
    }
    let mut calls = Vec::with_capacity(selected_calls.len());
    for (ordinal, call) in selected_calls.into_iter().enumerate() {
        let BoundMaintenanceCall {
            binding_signature,
            ordinary,
            contract,
            sketch_accuracy,
        } = call;
        let first = state_columns.len();
        for (index, component) in contract.components().iter().enumerate() {
            state_columns.push(state_column(
                format!("_mv_state_{ordinal}_{index}"),
                component.value_type.clone(),
            )?);
        }
        calls.push(SqlMvAggregateStateCall {
            binding_signature,
            ordinary,
            columns: (first..state_columns.len()).collect(),
            contract,
            sketch_accuracy,
        });
    }
    Ok(Some(SqlMvAggregateStateTableLayout {
        visible_columns,
        state_columns,
        relation_id_column,
        group_hash_column,
        relations: vec![SqlMvAggregateStateRelation {
            relation_id: 0,
            group_keys,
            calls,
            row_count_column,
        }],
        hash,
    }))
}

#[derive(PartialEq)]
struct BoundMaintenanceCall {
    ordinary: PersistentAggregateContract,
    binding_signature: Vec<u8>,
    contract: AggregateMaintenanceContract,
    sketch_accuracy: Option<crate::planning::mv_aggregate_layout::SqlMvAggregateSketchAccuracy>,
}

fn bound_maintenance_calls(
    select: &crate::analysis::ResolvedSelect,
    overflow: DecimalOverflowPolicy,
) -> Result<Vec<BoundMaintenanceCall>, AnalyzeError> {
    let mut calls = Vec::new();
    let mut seen = BTreeSet::new();
    for expression in select
        .projection
        .iter()
        .map(|item| &item.expr)
        .chain(select.having.iter())
    {
        walk_expression(expression, &mut |node| {
            let ExprKind::AggregateCall {
                occurrence,
                resolved,
                args,
                distinct,
                ..
            } = &node.kind
            else {
                return Ok(true);
            };
            if !seen.insert(occurrence.identity()) {
                return Ok(false);
            }
            let binding = resolved.resolved();
            let accuracy = args
                .get(1)
                .and_then(|value| match &unwrap_nested(value).kind {
                    ExprKind::Constant(constant) => Some(FunctionArgument::Value {
                        value_type: value.value_type.clone(),
                        constant: Some(constant.clone()),
                    }),
                    _ => None,
                });
            let contract = AggregateMaintenanceContract::for_binding(
                binding,
                *distinct,
                overflow,
                accuracy.as_ref(),
            )
            .map_err(|error| unsupported_private_state(error.to_string()))?;
            let sketch_accuracy = if matches!(
                binding.aggregate_semantics(),
                Some(novarocks_functions::AggregateSemantics::ApproximateDistinct { .. })
            ) {
                match accuracy {
                    Some(FunctionArgument::Value { value_type, constant: Some(value) }) => Some(
                        crate::planning::mv_aggregate_layout::SqlMvAggregateSketchAccuracy::try_new(value_type, value)
                            .map_err(unsupported_private_state)?,
                    ),
                    _ => None,
                }
            } else {
                None
            };
            calls.push(BoundMaintenanceCall {
                ordinary: PersistentAggregateContract::from_binding(binding).ok_or_else(|| {
                    AnalyzeError::internal("MV aggregate lacks its selected state contract")
                })?,
                binding_signature: aggregate_binding_signature(binding)?,
                contract,
                sketch_accuracy,
            });
            Ok(false)
        })?;
    }
    if calls.is_empty() {
        return Err(unsupported_private_state(
            "aggregate state requires a bound aggregate call",
        ));
    }
    Ok(calls)
}

fn state_column(
    name: String,
    value_type: FunctionValueType,
) -> Result<SqlMvAggregateStateColumn, AnalyzeError> {
    SqlMvAggregateStateColumn::new(name, value_type).map_err(unsupported_private_state)
}

fn unsupported_private_state(message: impl Into<String>) -> AnalyzeError {
    AnalyzeError::unsupported_query_shape(message, novarocks_sql_parser::SYNTHETIC)
}

/// A UNION ALL below one aggregate contributes to the same group across
/// leaves. Keep each leaf's original binding without adding a branch key.
struct AggregateFanIn<'a> {
    outputs: &'a [crate::analysis::AnalyzedOutputField],
    leaves: Vec<(&'a ResolvedQuery, Vec<bool>)>,
}

impl<'a> AggregateFanIn<'a> {
    fn from_select(
        select: &'a crate::analysis::ResolvedSelect,
        binding: &ProjectionBuilder,
    ) -> Result<Option<Self>, AnalyzeError> {
        let Some(Relation::Subquery {
            query,
            output_columns,
            ..
        }) = &select.from
        else {
            return Ok(None);
        };
        if !matches!(query.body, QueryBody::SetOperation(_)) {
            return Ok(None);
        }
        let mut leaves = Vec::new();
        if collect_union_leaves(query, &mut leaves) != Some(true) {
            return Ok(None);
        }
        let Some(sources) = replacement_sources(query, &leaves, binding) else {
            return Ok(None);
        };
        Ok(Some(Self {
            outputs: output_columns,
            leaves: leaves
                .into_iter()
                .zip(sources.into_iter().map(|(_, direct)| direct))
                .collect(),
        }))
    }

    fn write_group_identity(
        &self,
        group: &TypedExpr,
        binding: &ProjectionBuilder,
        identity: &mut CanonicalFactWriter,
        slots: &mut BTreeMap<FieldUse, u64>,
    ) -> Result<bool, AnalyzeError> {
        let group = unwrap_nested(group);
        let ExprKind::ColumnRef { column_id, .. } = &group.kind else {
            return Ok(false);
        };
        let Some(ordinal) = self
            .outputs
            .iter()
            .filter(|output| !output.is_internal)
            .position(|output| output.column_id == *column_id)
        else {
            return Ok(false);
        };
        let inexact = || {
            unsupported_private_state(
                "aggregate UNION ALL grouping column has no exact direct source on every input",
            )
        };
        let group_type = group.value_type.typed_binding().borrowed();
        identity.value_type(group.value_type.value_type());
        identity.u32(8);
        identity.sequence(self.leaves.len());
        for (leaf, direct) in &self.leaves {
            let output = leaf
                .output_columns
                .iter()
                .filter(|output| !output.is_internal)
                .nth(ordinal)
                .ok_or_else(inexact)?;
            if direct.get(ordinal) != Some(&true)
                || output.value_type.nullable() && !group.value_type.nullable()
                || !output
                    .value_type
                    .typed_binding()
                    .borrowed()
                    .same_physical_binding_ignoring_root_nullability_observed(group_type, || {
                        Ok::<_, AnalyzeError>(())
                    })?
            {
                return Err(inexact());
            }
            let field = column_lineage(output.column_id, binding)?
                .fields
                .first()
                .ok_or_else(inexact)?;
            identity.value_type(output.value_type.value_type());
            write_group_source_identity(field.clone(), identity, slots);
        }
        Ok(true)
    }
}

/// Number paths in first-use order within one grouping key across all inputs.
/// The binding records which field each use reads. The layout only needs to
/// distinguish repeated uses of one field from uses of distinct fields.
fn write_group_source_identity(
    field: FieldUse,
    identity: &mut CanonicalFactWriter,
    slots: &mut BTreeMap<FieldUse, u64>,
) {
    let next = slots.len() as u64;
    identity.u32(1);
    identity.u64(*slots.entry(field).or_insert(next));
}

#[recursive::recursive]
fn write_group_expression_identity(
    expression: &TypedExpr,
    binding: &ProjectionBuilder,
    identity: &mut CanonicalFactWriter,
    slots: &mut BTreeMap<FieldUse, u64>,
) -> Result<(), AnalyzeError> {
    let expression = unwrap_nested(expression);
    identity.value_type(expression.value_type.value_type());
    // Resolve a direct ROW field before visiting its implementation arguments.
    // Only the leaf's value type belongs to this key, including its nullability.
    if let Some(lineage) = path_lineage(expression, binding)?
        && lineage.passthrough
        && lineage.fields.len() == 1
    {
        let field = lineage
            .fields
            .into_iter()
            .next()
            .expect("checked one lineage path");
        write_group_source_identity(field, identity, slots);
        return Ok(());
    }
    match &expression.kind {
        ExprKind::ColumnRef { .. } => {
            return Err(unsupported_private_state(
                "aggregate grouping column has no exact source lineage",
            ));
        }
        ExprKind::FunctionCall {
            binding: function,
            args,
            distinct,
            ..
        } => {
            identity.u32(2);
            identity.text(function.resolved().function_id.as_str());
            identity.text(function.resolved().selected.overload.as_str());
            identity.boolean(*distinct);
            identity.sequence(args.len());
            for arg in args {
                write_group_expression_identity(arg, binding, identity, slots)?;
            }
        }
        ExprKind::Cast {
            expr,
            cast_mode,
            decimal_overflow_policy,
            ..
        } => {
            identity.u32(3);
            identity.u32(match cast_mode {
                None => 0,
                Some(novarocks_scalar_types::TrinoCastMode::Explicit) => 1,
                Some(novarocks_scalar_types::TrinoCastMode::Try) => 2,
                Some(novarocks_scalar_types::TrinoCastMode::Implicit) => 3,
                Some(novarocks_scalar_types::TrinoCastMode::StoreAssignment) => 4,
            });
            identity.boolean(*decimal_overflow_policy == DecimalOverflowPolicy::ReportError);
            write_group_expression_identity(expr, binding, identity, slots)?;
        }
        ExprKind::Literal(value) => {
            identity.u32(4);
            write_group_literal(value, identity);
        }
        ExprKind::BooleanConnective { left, right, op } => {
            identity.u32(5);
            identity.text(op.sql());
            write_group_expression_identity(left, binding, identity, slots)?;
            write_group_expression_identity(right, binding, identity, slots)?;
        }
        ExprKind::IsNull { expr, negated } => {
            identity.u32(6);
            identity.boolean(*negated);
            write_group_expression_identity(expr, binding, identity, slots)?;
        }
        ExprKind::Case {
            operand,
            when_then,
            else_expr,
            ieee_float_equality,
        } => {
            identity.u32(7);
            identity.boolean(*ieee_float_equality);
            identity.boolean(operand.is_some());
            if let Some(operand) = operand {
                write_group_expression_identity(operand, binding, identity, slots)?;
            }
            identity.sequence(when_then.len());
            for (when, then) in when_then {
                write_group_expression_identity(when, binding, identity, slots)?;
                write_group_expression_identity(then, binding, identity, slots)?;
            }
            identity.boolean(else_expr.is_some());
            if let Some(else_expr) = else_expr {
                write_group_expression_identity(else_expr, binding, identity, slots)?;
            }
        }
        _ => {
            return Err(unsupported_private_state(
                "aggregate grouping expression has no persisted identity",
            ));
        }
    }
    Ok(())
}

fn write_group_literal(value: &LiteralValue, identity: &mut CanonicalFactWriter) {
    match value {
        LiteralValue::Null => identity.u32(0),
        LiteralValue::Bool(value) => {
            identity.u32(1);
            identity.boolean(*value);
        }
        LiteralValue::Int(value) => {
            identity.u32(2);
            identity.i64(*value);
        }
        LiteralValue::LargeInt(value) => {
            identity.u32(3);
            identity.bytes(&value.to_be_bytes());
        }
        LiteralValue::Float(value) => {
            identity.u32(4);
            identity.u64(value.to_bits());
        }
        LiteralValue::Decimal(value) => {
            identity.u32(5);
            identity.text(value);
        }
        LiteralValue::String(value) => {
            identity.u32(6);
            identity.text(value);
        }
        LiteralValue::Binary(value) => {
            identity.u32(7);
            identity.bytes(value);
        }
    }
}

pub(super) fn project_create_persistence_facts(
    query: &ResolvedQuery,
    names: &[String],
    view_dependencies: &[SqlMvViewDependency],
    registry: &CTERegistry,
) -> Result<SqlMvCreatePersistenceFacts, AnalyzeError> {
    let mut output_leaves = Vec::new();
    // Branch metadata describes independently maintained UNION ALL leaves.
    // Other set operators still bind and contribute all of their field uses.
    let is_root_union = if let Some(is_union) = collect_union_leaves(query, &mut output_leaves) {
        is_union && registry.entries.is_empty()
    } else {
        output_leaves.clear();
        false
    };
    let mut builder = ProjectionBuilder {
        registry: registry.clone(),
        ..Default::default()
    };
    let mut field_uses = Vec::new();
    let output_lineages = register_query(query, &mut builder)?;

    // Branches are the leaves whose rows reach the target, which is the root
    // UNION and nothing else. A UNION under an aggregate is an input to one
    // aggregate, not a branch: the aggregate merges both leaves into one group
    // per key, so there is no per-branch row to tell apart and no per-branch
    // state to attribute. Recording it as a branch would demand a branch
    // discriminator column the output does not have, and would split one
    // durable aggregate into two that nothing distinguishes.
    let branch_occurrences = if is_root_union && builder.unknown.is_empty() {
        output_leaves
            .iter()
            .map(|leaf| query_relation_occurrence_ids(leaf, &builder))
            .collect::<Result<Vec<_>, AnalyzeError>>()?
    } else {
        Vec::new()
    };

    // A constant UNION leaf has no maintenance identity. Preserve its
    // expression dependencies without manufacturing a branch.
    let branch_occurrences = if branch_occurrences.iter().any(Vec::is_empty) {
        Vec::new()
    } else {
        branch_occurrences
    };
    collect_query_semantics(query, &branch_occurrences, true, &mut builder)?;
    let output_columns = query
        .output_columns
        .iter()
        .filter(|column| !column.is_internal);
    let visible_count = output_columns.clone().count();
    if names.len() != visible_count || output_lineages.len() != visible_count {
        return Err(AnalyzeError::internal(
            "MV persistence output declaration width differs from analyzed output",
        ));
    }
    let outputs = output_columns
        .zip(output_lineages)
        .zip(names)
        .enumerate()
        .map(|(output_index, ((field, lineage), name))| {
            builder
                .referenced_fields
                .extend(lineage.fields.iter().cloned());
            let mut writer = CanonicalFactWriter::new("novarocks.sql.mv-output-type", 1);
            writer.value_type(field.value_type.value_type());
            let source_fields = root_source_fields(&lineage.fields);
            let direct_source = match source_fields.as_slice() {
                [field]
                    if lineage.passthrough
                        && lineage
                            .fields
                            .iter()
                            .all(|used| used.path.fields.len() == 1) =>
                {
                    Some(field.clone())
                }
                _ => None,
            };
            Ok(SqlMvPersistenceOutputFacts {
                output_ordinal: u32_from_usize("MV output ordinal", output_index)?,
                name: name.clone(),
                value_type: field.value_type.clone(),
                source_fields,
                direct_source,
                canonical_bytes: writer.finish(),
            })
        })
        .collect::<Result<Vec<_>, AnalyzeError>>()?;

    for reference in &builder.referenced_fields {
        let occurrence = builder
            .occurrences
            .get_mut(reference.occurrence_id.get() as usize)
            .ok_or_else(|| {
                AnalyzeError::internal("MV persistence field references unknown occurrence")
            })?;
        occurrence.field_paths.push(reference.path.clone());
    }
    for occurrence in &mut builder.occurrences {
        normalize_paths(&mut occurrence.field_paths);
        let mut roots = BTreeSet::new();
        for path in &occurrence.field_paths {
            roots.insert(&path.fields[0]);
        }
        occurrence.referenced_fields = roots
            .into_iter()
            .map(|field| SqlMvPersistenceSourceFieldFacts {
                field_ordinal: field.ordinal,
                name: field.name.clone(),
            })
            .collect();
    }

    let union_branches = if !branch_occurrences.is_empty() {
        branch_occurrences
            .into_iter()
            .enumerate()
            .map(|(branch_index, relation_occurrence_ids)| {
                Ok(SqlMvPersistenceUnionBranchFacts {
                    branch_ordinal: u32_from_usize("UNION branch ordinal", branch_index)?,
                    relation_occurrence_ids,
                    output_ordinals: (0..outputs.len())
                        .map(|index| u32_from_usize("UNION output ordinal", index))
                        .collect::<Result<Vec<_>, AnalyzeError>>()?,
                })
            })
            .collect::<Result<Vec<_>, AnalyzeError>>()?
    } else {
        Vec::new()
    };

    let (partition_replacement_sources, aggregate_partition_isolation) =
        if builder.unknown.is_empty() && registry.entries.is_empty() && !output_leaves.is_empty() {
            (
                replacement_sources(query, &output_leaves, &builder),
                aggregate_partition_isolation(query, &builder)?,
            )
        } else {
            (None, None)
        };
    collect_query_field_uses(query, &[], &builder, &mut field_uses)?;
    let mut seen = BTreeSet::new();
    let mut proof_paths = BTreeSet::new();
    for field_use in &field_uses {
        field_use
            .sources
            .collect_fields(&mut seen, &mut proof_paths);
    }
    for (occurrence, path) in proof_paths {
        let occurrence = builder
            .occurrences
            .get_mut(occurrence.get() as usize)
            .ok_or_else(|| {
                AnalyzeError::internal("MV source usage references an unknown relation")
            })?;
        occurrence.proof_paths.push(path.clone());
    }
    // Versioned occurrence ids remain dense for the existing binding arrays.
    let unknown_sources = builder
        .unknown
        .iter()
        .enumerate()
        .map(|(index, &kind)| {
            Ok(SqlMvUnknownSource {
                occurrence_id: u32_from_usize(
                    "MV unknown source id",
                    builder.occurrences.len() + index,
                )?,
                kind,
            })
        })
        .collect::<Result<Vec<_>, AnalyzeError>>()?;
    Ok(SqlMvCreatePersistenceFacts {
        unknown_sources,
        relation_occurrences: builder.occurrences,
        outputs,
        aggregates: builder.aggregates,
        union_branches,
        partition_replacement_sources,
        aggregate_partition_isolation,
        view_dependencies: view_dependencies.to_vec(),
        field_uses,
    })
}

fn aggregate_partition_isolation(
    query: &ResolvedQuery,
    builder: &ProjectionBuilder,
) -> Result<Option<SqlMvAggregatePartitionIsolation>, AnalyzeError> {
    let QueryBody::Select(select) = &query.body else {
        return Ok(None);
    };
    let Some(Relation::Scan(scan)) = &select.from else {
        return Ok(None);
    };
    if !select.has_aggregation
        || select.group_by.is_empty()
        || select.repeat.is_some()
        || select.distinct
        || select.having.is_some()
        || !select.apply_specs.is_empty()
        || !select.predicate_apply_specs.is_empty()
        || !query.local_cte_ids.is_empty()
        || query.limit.is_some()
        || query.offset.is_some()
    {
        return Ok(None);
    }
    let occurrence_id = *builder
        .scan_occurrences
        .get(&(scan as *const _))
        .ok_or_else(|| {
            AnalyzeError::internal("aggregate partition proof lost its exact scan occurrence")
        })?;
    let mut fields = Vec::new();
    for (ordinal, group) in select.group_by.iter().enumerate() {
        let ExprKind::ColumnRef { column_id, .. } = &unwrap_nested(group).kind else {
            continue;
        };
        let lineage = column_lineage(*column_id, builder)?;
        let Some(field) = lineage.fields.first() else {
            continue;
        };
        let [root] = field.path.fields.as_slice() else {
            continue;
        };
        if !lineage.passthrough || lineage.fields.len() != 1 || field.occurrence_id != occurrence_id
        {
            continue;
        }
        fields.push(SqlMvAggregatePartitionField {
            group_ordinal: u32_from_usize("MV aggregate grouping ordinal", ordinal)?,
            field: SqlMvPersistenceSourceFieldReference {
                occurrence_id,
                field_ordinal: root.ordinal,
                field_name: root.name.clone(),
            },
            value_type: group.value_type.clone(),
        });
    }
    Ok(
        (!fields.is_empty()).then_some(SqlMvAggregatePartitionIsolation {
            occurrence_id,
            fields,
        }),
    )
}

fn replacement_sources(
    query: &ResolvedQuery,
    leaves: &[&ResolvedQuery],
    builder: &ProjectionBuilder,
) -> Option<Vec<(SqlMvRelationOccurrenceId, Vec<bool>)>> {
    fn row_local(expression: &TypedExpr) -> bool {
        walk_expression(expression, &mut |expression| match expression.kind {
            ExprKind::WindowCall { .. } | ExprKind::SubqueryPlaceholder { .. } => Err(()),
            _ => Ok(true),
        })
        .is_ok()
    }

    fn row_preserving(query: &ResolvedQuery) -> bool {
        if query.limit.is_some()
            || query.offset.is_some()
            || !query.local_cte_ids.is_empty()
            || query
                .order_by
                .iter()
                .any(|item| !row_local(&query.sort_key_expr(item)))
        {
            return false;
        }
        match &query.body {
            QueryBody::SetOperation(set) => row_preserving(&set.left) && row_preserving(&set.right),
            QueryBody::Select(select) => {
                matches!(select.from, Some(Relation::Scan(_)))
                    && !select.has_aggregation
                    && !select.distinct
                    && select.group_by.is_empty()
                    && select.having.is_none()
                    && select.apply_specs.is_empty()
                    && select.predicate_apply_specs.is_empty()
                    && select
                        .projection
                        .iter()
                        .map(|projection| &projection.expr)
                        .chain(select.filter.iter())
                        .all(row_local)
            }
            QueryBody::Values(_) => false,
        }
    }

    if !row_preserving(query) {
        return None;
    }
    leaves
        .iter()
        .map(|leaf| {
            let QueryBody::Select(select) = &leaf.body else {
                return None;
            };
            let Some(Relation::Scan(scan)) = &select.from else {
                return None;
            };
            let occurrence = *builder.scan_occurrences.get(&(scan as *const _))?;
            let outputs = leaf
                .output_columns
                .iter()
                .filter(|column| !column.is_internal)
                .zip(
                    query
                        .output_columns
                        .iter()
                        .filter(|column| !column.is_internal),
                )
                .map(|(column, output)| {
                    let Some(lineage) = builder.source_fields_by_column_id.get(&column.column_id)
                    else {
                        return false;
                    };
                    // UNION can make the root nullable while carrying the
                    // same original value from a non-nullable branch.
                    column.value_type.value_type().kind() == output.value_type.value_type().kind()
                        && lineage.passthrough
                        && lineage.fields.len() == 1
                        && lineage.fields.iter().all(|field| {
                            field.occurrence_id == occurrence && field.path.fields.len() == 1
                        })
                })
                .collect();
            Some((occurrence, outputs))
        })
        .collect()
}

/// Return the branch shape only for SELECT leaves and pure UNION ALL trees.
#[recursive::recursive]
fn collect_union_leaves<'a>(
    query: &'a ResolvedQuery,
    leaves: &mut Vec<&'a ResolvedQuery>,
) -> Option<bool> {
    match &query.body {
        QueryBody::SetOperation(set_op) => {
            validate_mv_union_all(set_op).ok()?;
            collect_union_leaves(&set_op.left, leaves)?;
            collect_union_leaves(&set_op.right, leaves)?;
            Some(true)
        }
        QueryBody::Select(_) => {
            leaves.push(query);
            Some(false)
        }
        QueryBody::Values(_) => None,
    }
}

#[recursive::recursive]
fn query_relation_occurrence_ids(
    query: &ResolvedQuery,
    builder: &ProjectionBuilder,
) -> Result<Vec<SqlMvRelationOccurrenceId>, AnalyzeError> {
    match &query.body {
        QueryBody::Select(select) => {
            let mut ids = match &select.from {
                Some(relation) => relation_occurrence_ids(relation, builder)?,
                None => Vec::new(),
            };
            for inner in select
                .apply_specs
                .iter()
                .map(|spec| &spec.inner)
                .chain(select.predicate_apply_specs.iter().map(|spec| &spec.inner))
            {
                ids.extend(query_relation_occurrence_ids(inner, builder)?);
            }
            Ok(ids)
        }
        QueryBody::SetOperation(set_op) => {
            let mut ids = query_relation_occurrence_ids(&set_op.left, builder)?;
            ids.extend(query_relation_occurrence_ids(&set_op.right, builder)?);
            Ok(ids)
        }
        QueryBody::Values(_) => Ok(Vec::new()),
    }
}

#[recursive::recursive]
fn relation_occurrence_ids(
    relation: &Relation,
    builder: &ProjectionBuilder,
) -> Result<Vec<SqlMvRelationOccurrenceId>, AnalyzeError> {
    match relation {
        Relation::Scan(scan) if is_table_changes(scan) => Ok(Vec::new()),
        Relation::Scan(scan) => {
            let occurrence = builder
                .scan_occurrences
                .get(&std::ptr::from_ref(scan))
                .copied()
                .ok_or_else(|| AnalyzeError::internal("MV persistence scan has no occurrence"))?;
            Ok(vec![occurrence])
        }
        Relation::Subquery { query, .. } => query_relation_occurrence_ids(query, builder),
        Relation::Sampled(sampled) => relation_occurrence_ids(&sampled.input, builder),
        Relation::RowPattern(pattern) => relation_occurrence_ids(&pattern.input, builder),
        Relation::Join(join) => {
            let mut ids = relation_occurrence_ids(&join.left, builder)?;
            ids.extend(relation_occurrence_ids(&join.right, builder)?);
            Ok(ids)
        }
        Relation::SystemTable { .. }
        | Relation::IcebergMetadataScan(_)
        | Relation::GenerateSeries(_)
        | Relation::Unnest(_)
        | Relation::CTEConsume { .. } => Ok(Vec::new()),
        Relation::IcebergDeltaScan(_) => Err(AnalyzeError::unsupported_expression_without_span(
            "Internal delta scans cannot be persisted in an MV definition",
        )),
    }
}

impl ProjectionBuilder {
    fn declaration(
        &self,
        id: crate::analysis::cte::CteId,
    ) -> Result<Arc<crate::analysis::cte::CTEEntry>, AnalyzeError> {
        self.registry
            .entries
            .get(id as usize)
            .filter(|entry| entry.kind == CteDefinitionKind::Named)
            .cloned()
            .ok_or_else(|| AnalyzeError::internal("MV query lost its named CTE declaration"))
    }
}

#[recursive::recursive]
fn register_query(
    query: &ResolvedQuery,
    builder: &mut ProjectionBuilder,
) -> Result<Vec<ColumnLineage>, AnalyzeError> {
    // Walk declarations at their original query positions, including unused
    // CTEs. Private recursive inputs only remap the anchor's column ids.
    for &id in &query.local_cte_ids {
        let declaration = builder.declaration(id)?;
        for output in register_query(&declaration.resolved_query, builder)? {
            builder.referenced_fields.extend(output.fields);
        }
    }
    let lineages = match &query.body {
        QueryBody::Select(select) => {
            if let Some(relation) = &select.from {
                register_relation(relation, builder)?;
            }
            register_applies(select, builder)?;
            register_grouping_masks(select, builder)?;
            select
                .projection
                .iter()
                .map(|item| expression_lineage(&item.expr, builder))
                .collect::<Result<Vec<_>, AnalyzeError>>()?
        }
        QueryBody::SetOperation(set_op) => {
            let left = register_query(&set_op.left, builder)?;
            let right = register_query(&set_op.right, builder)?;
            merge_output_lineages(left, right, validate_mv_union_all(set_op).is_ok())?
        }
        QueryBody::Values(values) => {
            let mut columns = vec![Vec::new(); values.output_columns.len()];
            for row in &values.rows {
                if row.len() != columns.len() {
                    return Err(AnalyzeError::internal(
                        "VALUES row differs from analyzed width",
                    ));
                }
                for (column, item) in columns.iter_mut().zip(row) {
                    column.push(expression_lineage(item, builder)?);
                }
            }
            columns.into_iter().map(argument_lineage).collect()
        }
    };
    bind_output_lineages(&query.output_columns, &lineages, builder)?;
    Ok(lineages)
}

fn register_grouping_masks(
    select: &crate::analysis::ResolvedSelect,
    builder: &mut ProjectionBuilder,
) -> Result<(), AnalyzeError> {
    let Some(repeat) = &select.repeat else {
        return Ok(());
    };
    // Analysis appends the mask references after the original grouping keys.
    // Repeat key ColumnIds are only filled by logical planning, after this
    // projection. Use the analyzer's shared key tokens to join to its typed keys.
    let (keys, masks) = select
        .group_by
        .split_at_checked(repeat.all_rollup_columns.len())
        .ok_or_else(|| AnalyzeError::internal("MV grouping keys do not match Repeat analysis"))?;
    if masks.len() != repeat.grouping_fn_ids.len() || masks.len() != repeat.grouping_fn_args.len() {
        return Err(AnalyzeError::internal(
            "MV grouping masks do not match Repeat analysis",
        ));
    }
    let key_indices = repeat
        .all_rollup_columns
        .iter()
        .zip(keys)
        .collect::<BTreeMap<_, _>>();
    for ((name, id), (argument_name, arguments)) in
        repeat.grouping_fn_ids.iter().zip(&repeat.grouping_fn_args)
    {
        if name != argument_name {
            return Err(AnalyzeError::internal(
                "MV grouping mask arguments do not match their analyzed output",
            ));
        }
        let mut fields = FieldUses::new();
        let mut sources = Vec::with_capacity(arguments.len());
        for argument in arguments {
            let key = key_indices.get(argument).ok_or_else(|| {
                AnalyzeError::internal("MV grouping mask argument is not an analyzed grouping key")
            })?;
            let lineage = expression_lineage(key, builder)?;
            fields.extend(lineage.fields);
            sources.push(lineage.sources);
        }
        bind_column_lineage(
            *id,
            ColumnLineage {
                fields,
                sources: Arc::new(SqlMvFieldSources::Arguments(sources.into())),
                passthrough: false,
            },
            builder,
        )?;
    }
    Ok(())
}

fn register_applies(
    select: &crate::analysis::ResolvedSelect,
    builder: &mut ProjectionBuilder,
) -> Result<(), AnalyzeError> {
    for spec in &select.apply_specs {
        let lineages = register_query(&spec.inner, builder)?;
        let mut fields = lineages
            .iter()
            .flat_map(|lineage| lineage.fields.iter().cloned())
            .collect::<FieldUses>();
        let mut sources = lineages
            .into_iter()
            .map(|lineage| lineage.sources)
            .collect::<Vec<_>>();
        if let Some(probe) = &spec.mark_probe {
            let lineage = expression_lineage(probe, builder)?;
            fields.extend(lineage.fields.iter().cloned());
            sources.push(Arc::clone(&lineage.sources));
            if let Some(mark) = &spec.relation_mark {
                bind_column_lineage(mark.probe_column.column_id, lineage, builder)?;
            }
        }
        if let Some(mark) = &spec.relation_mark {
            let predicate = expression_lineage(&mark.predicate, builder)?;
            fields.extend(predicate.fields);
            sources.push(predicate.sources);
        }
        bind_column_lineage(
            spec.output_column.column_id,
            ColumnLineage {
                fields,
                sources: Arc::new(SqlMvFieldSources::Arguments(sources.into())),
                passthrough: false,
            },
            builder,
        )?;
    }
    for spec in &select.predicate_apply_specs {
        let lineages = register_query(&spec.inner, builder)?;
        let mut fields = lineages
            .iter()
            .flat_map(|lineage| lineage.fields.iter().cloned())
            .collect::<FieldUses>();
        let mut sources = lineages
            .into_iter()
            .map(|lineage| lineage.sources)
            .collect::<Vec<_>>();
        if let Some(probe) = &spec.in_lhs {
            let lineage = expression_lineage(probe, builder)?;
            fields.extend(lineage.fields);
            sources.push(lineage.sources);
        }
        builder.referenced_fields.extend(fields.iter().cloned());
        bind_column_lineage(
            spec.output_column.column_id,
            ColumnLineage {
                fields,
                sources: Arc::new(SqlMvFieldSources::Arguments(sources.into())),
                passthrough: false,
            },
            builder,
        )?;
    }
    Ok(())
}

fn is_table_changes(scan: &crate::analysis::ScanRelation) -> bool {
    let ScanSource::Sql(source) = &scan.table.source;
    matches!(
        source.kind,
        SqlScanKind::TableFunction | SqlScanKind::TableChanges { .. }
    )
}

fn argument_lineage(inputs: Vec<ColumnLineage>) -> ColumnLineage {
    ColumnLineage {
        fields: inputs
            .iter()
            .flat_map(|input| input.fields.iter().cloned())
            .collect(),
        sources: Arc::new(SqlMvFieldSources::Arguments(
            inputs
                .into_iter()
                .map(|input| input.sources)
                .collect::<Vec<_>>()
                .into(),
        )),
        passthrough: false,
    }
}

#[recursive::recursive]
fn register_relation(
    relation: &Relation,
    builder: &mut ProjectionBuilder,
) -> Result<(), AnalyzeError> {
    match relation {
        Relation::Scan(scan) if is_table_changes(scan) => {
            builder.unknown.push(SqlMvUnknownSourceKind::TableChanges);
            for &id in &scan.column_ids {
                bind_column_lineage(id, ColumnLineage::default(), builder)?;
            }
            Ok(())
        }
        Relation::Scan(scan) => {
            let occurrence_id = SqlMvRelationOccurrenceId::new(u32_from_usize(
                "MV relation occurrence id",
                builder.occurrences.len(),
            )?);
            let ScanSource::Sql(source) = &scan.table.source;
            let fields = scan
                .table
                .columns
                .iter()
                .chain(scan.table.iceberg_row_lineage_metadata_columns.iter())
                .collect::<Vec<_>>();
            if fields.len() != scan.column_ids.len() {
                return Err(AnalyzeError::internal(format!(
                    "MV persistence scan field count mismatch for {}.{}.{}: fields={}, column_ids={}",
                    source.table.catalog,
                    source.table.namespace,
                    source.table.table,
                    fields.len(),
                    scan.column_ids.len()
                )));
            }
            for (field_ordinal, (column_id, field)) in
                scan.column_ids.iter().zip(fields).enumerate()
            {
                let reference = FieldUse {
                    occurrence_id,
                    path: SqlMvFieldPath {
                        fields: vec![SqlMvFieldCoordinate {
                            ordinal: u32_from_usize("MV source field ordinal", field_ordinal)?,
                            name: field.name.clone(),
                        }],
                        whole_subtree: is_container(&field.data_type),
                    },
                };
                bind_column_lineage(
                    *column_id,
                    ColumnLineage {
                        sources: Arc::new(SqlMvFieldSources::Field {
                            occurrence: reference.occurrence_id,
                            path: reference.path.clone(),
                        }),
                        fields: BTreeSet::from([reference]),
                        passthrough: true,
                    },
                    builder,
                )?;
            }
            builder
                .scan_occurrences
                .insert(std::ptr::from_ref(scan), occurrence_id);
            builder
                .occurrences
                .push(SqlMvPersistenceRelationOccurrenceFacts {
                    occurrence_id,
                    catalog: source.table.catalog.clone(),
                    namespace: source.table.namespace.clone(),
                    relation: source.table.table.clone(),
                    qualifier: scan
                        .alias
                        .clone()
                        .unwrap_or_else(|| source.table.table.clone()),
                    binding: source.binding,
                    choice: source.mv_read_choice()?,
                    view_path: source.mv_view_path.clone(),
                    field_paths: Vec::new(),
                    proof_paths: Vec::new(),
                    referenced_fields: Vec::new(),
                });
            Ok(())
        }
        Relation::Sampled(sampled) => register_relation(&sampled.input, builder),
        Relation::RowPattern(_) => Err(AnalyzeError::unsupported_expression_without_span(
            "MATCH_RECOGNIZE is not supported in a materialized view definition",
        )),
        Relation::Join(join) => {
            register_relation(&join.left, builder)?;
            register_relation(&join.right, builder)?;
            for column in join.using.iter().filter(|column| column.is_computed()) {
                let lineage = expression_lineage(&column.value, builder)?;
                bind_column_lineage(column.column_id, lineage, builder)?;
            }
            Ok(())
        }
        Relation::Subquery {
            query,
            output_columns,
            ..
        } => {
            let lineages = register_query(query, builder)?;
            bind_output_lineages(output_columns, &lineages, builder)
        }
        Relation::SystemTable { output_columns, .. } => {
            builder.unknown.push(SqlMvUnknownSourceKind::System);
            for field in output_columns {
                bind_column_lineage(field.column_id, ColumnLineage::default(), builder)?;
            }
            Ok(())
        }
        Relation::IcebergMetadataScan(scan) => {
            builder
                .unknown
                .push(SqlMvUnknownSourceKind::IcebergMetadata);
            for &id in &scan.column_ids {
                bind_column_lineage(id, ColumnLineage::default(), builder)?;
            }
            Ok(())
        }
        Relation::GenerateSeries(series) => {
            bind_column_lineage(series.output_column_id, ColumnLineage::default(), builder)
        }
        Relation::Unnest(unnest) => {
            let inputs = unnest
                .args
                .iter()
                .map(|arg| expression_lineage(arg, builder))
                .collect::<Result<Vec<_>, _>>()?;
            let lineage = argument_lineage(inputs);
            builder
                .referenced_fields
                .extend(lineage.fields.iter().cloned());
            for field in unnest.expanded_columns() {
                bind_column_lineage(field.column_id, lineage.clone(), builder)?;
            }
            for item in unnest.computed_items() {
                let lineage = expression_lineage(&item.expr, builder)?;
                bind_column_lineage(item.output_column_id, lineage, builder)?;
            }
            Ok(())
        }
        Relation::CTEConsume {
            producer_column_ids,
            output_columns,
            ..
        } => {
            let lineages = producer_column_ids
                .iter()
                .map(|&id| column_lineage(id, builder).cloned())
                .collect::<Result<Vec<_>, _>>()?;
            bind_output_lineages(output_columns, &lineages, builder)
        }
        Relation::IcebergDeltaScan(_) => Err(AnalyzeError::unsupported_expression_without_span(
            "Internal delta scans cannot be persisted in an MV definition",
        )),
    }
}

fn merge_output_lineages(
    left: Vec<ColumnLineage>,
    right: Vec<ColumnLineage>,
    union_all: bool,
) -> Result<Vec<ColumnLineage>, AnalyzeError> {
    if left.len() != right.len() {
        return Err(AnalyzeError::internal(
            "MV persistence set operation output lineage arity mismatch",
        ));
    }
    Ok(left
        .into_iter()
        .zip(right)
        .map(|(mut left, right)| {
            if !union_all {
                return argument_lineage(vec![left, right]);
            }
            left.fields.extend(right.fields);
            left.sources = Arc::new(SqlMvFieldSources::UnionAll([left.sources, right.sources]));
            left.passthrough &= right.passthrough;
            left
        })
        .collect())
}

fn bind_output_lineages(
    outputs: &[crate::analysis::AnalyzedOutputField],
    lineages: &[ColumnLineage],
    builder: &mut ProjectionBuilder,
) -> Result<(), AnalyzeError> {
    let visible = outputs.iter().filter(|output| !output.is_internal);
    if visible.clone().count() != lineages.len() {
        return Err(AnalyzeError::internal(
            "MV persistence analyzed output lineage arity mismatch",
        ));
    }
    for (output, lineage) in visible.zip(lineages) {
        bind_column_lineage(output.column_id, lineage.clone(), builder)?;
    }
    Ok(())
}

fn bind_column_lineage(
    column_id: ColumnId,
    lineage: ColumnLineage,
    builder: &mut ProjectionBuilder,
) -> Result<(), AnalyzeError> {
    match builder.source_fields_by_column_id.get(&column_id) {
        Some(existing) if existing != &lineage => Err(AnalyzeError::internal(format!(
            "MV persistence analysis reused column identity {column_id} with different source lineage"
        ))),
        Some(_) => Ok(()),
        None => {
            builder
                .source_fields_by_column_id
                .insert(column_id, lineage);
            Ok(())
        }
    }
}

fn column_lineage(
    column_id: ColumnId,
    builder: &ProjectionBuilder,
) -> Result<&ColumnLineage, AnalyzeError> {
    builder
        .source_fields_by_column_id
        .get(&column_id)
        .ok_or_else(|| {
            AnalyzeError::internal(format!(
                "MV persistence column {column_id} has no base occurrence lineage"
            ))
        })
}

fn append_field_use(
    expression: &TypedExpr,
    location: SqlMvUseLocation,
    query_path: &[SqlMvQueryPathStep],
    builder: &ProjectionBuilder,
    uses: &mut Vec<SqlMvFieldUse>,
) -> Result<(), AnalyzeError> {
    uses.push(SqlMvFieldUse {
        query_path: query_path.to_vec(),
        location,
        sources: expression_sources(expression, builder)?,
    });
    Ok(())
}

#[recursive::recursive]
fn collect_query_field_uses(
    query: &ResolvedQuery,
    query_path: &[SqlMvQueryPathStep],
    builder: &ProjectionBuilder,
    uses: &mut Vec<SqlMvFieldUse>,
) -> Result<(), AnalyzeError> {
    use SqlMvQueryPathStep as Step;
    use SqlMvUseLocation as Location;

    let position = |index| u32_from_usize("MV source use ordinal", index);
    let child_path = |step| [query_path, &[step]].concat();
    for (index, &id) in query.local_cte_ids.iter().enumerate() {
        let declaration = builder.declaration(id)?;
        collect_query_field_uses(
            &declaration.resolved_query,
            &child_path(Step::Cte(position(index)?)),
            builder,
            uses,
        )?;
    }
    for (index, item) in query.order_by.iter().enumerate() {
        let key = query.sort_key_expr(item);
        append_field_use(
            &key,
            Location::OrderBy(position(index)?),
            query_path,
            builder,
            uses,
        )?;
    }
    let mut use_expression =
        |expr, location| append_field_use(expr, location, query_path, builder, uses);
    match &query.body {
        QueryBody::Select(select) => {
            for (index, item) in select.projection.iter().enumerate() {
                use_expression(&item.expr, Location::Output(position(index)?))?;
            }
            if let Some(filter) = &select.filter {
                use_expression(filter, Location::Filter)?;
            }
            for (index, key) in select.group_by.iter().enumerate() {
                use_expression(key, Location::GroupKey(position(index)?))?;
            }
            if let Some(having) = &select.having {
                use_expression(having, Location::Having)?;
            }
            for (index, spec) in select.apply_specs.iter().enumerate() {
                let index = position(index)?;
                if let Some(probe) = &spec.mark_probe {
                    use_expression(probe, Location::ScalarProbe(index))?;
                }
                if let Some(mark) = &spec.relation_mark {
                    use_expression(&mark.predicate, Location::RelationMarkPredicate(index))?;
                }
            }
            for (index, spec) in select.predicate_apply_specs.iter().enumerate() {
                if let Some(probe) = &spec.in_lhs {
                    use_expression(probe, Location::PredicateProbe(position(index)?))?;
                }
            }
            if let Some(relation) = &select.from {
                collect_relation_field_uses(relation, &child_path(Step::From), builder, uses)?;
            }
            for (index, spec) in select.apply_specs.iter().enumerate() {
                collect_query_field_uses(
                    &spec.inner,
                    &child_path(Step::ScalarSubquery(position(index)?)),
                    builder,
                    uses,
                )?;
            }
            for (index, spec) in select.predicate_apply_specs.iter().enumerate() {
                collect_query_field_uses(
                    &spec.inner,
                    &child_path(Step::PredicateSubquery(position(index)?)),
                    builder,
                    uses,
                )?;
            }
        }
        QueryBody::SetOperation(set) => {
            collect_query_field_uses(&set.left, &child_path(Step::UnionLeft), builder, uses)?;
            collect_query_field_uses(&set.right, &child_path(Step::UnionRight), builder, uses)?;
        }
        QueryBody::Values(values) => {
            for (index, item) in values.rows.iter().flatten().enumerate() {
                use_expression(item, Location::ValuesItem(position(index)?))?;
            }
        }
    }
    Ok(())
}

#[recursive::recursive]
fn collect_relation_field_uses(
    relation: &Relation,
    query_path: &[SqlMvQueryPathStep],
    builder: &ProjectionBuilder,
    uses: &mut Vec<SqlMvFieldUse>,
) -> Result<(), AnalyzeError> {
    match relation {
        Relation::Join(join) => {
            if let Some(condition) = &join.condition {
                append_field_use(
                    condition,
                    SqlMvUseLocation::JoinCondition,
                    query_path,
                    builder,
                    uses,
                )?;
            }
            for (child, step) in [
                (&join.left, SqlMvQueryPathStep::JoinLeft),
                (&join.right, SqlMvQueryPathStep::JoinRight),
            ] {
                collect_relation_field_uses(child, &[query_path, &[step]].concat(), builder, uses)?;
            }
        }
        Relation::Subquery { query, .. } => {
            collect_query_field_uses(query, query_path, builder, uses)?;
        }
        Relation::Sampled(sampled) => {
            collect_relation_field_uses(&sampled.input, query_path, builder, uses)?;
        }
        Relation::Unnest(unnest) => {
            // Computed columns read the same occurrence. Their positions
            // continue after its arguments.
            let computed = unnest.computed_items().map(|item| &item.expr);
            for (index, arg) in unnest.args.iter().chain(computed).enumerate() {
                append_field_use(
                    arg,
                    SqlMvUseLocation::UnnestArgument(u32_from_usize("UNNEST argument", index)?),
                    query_path,
                    builder,
                    uses,
                )?;
            }
        }
        _ => {}
    }
    Ok(())
}

#[recursive::recursive]
fn collect_query_semantics(
    query: &ResolvedQuery,
    branch_occurrences: &[Vec<SqlMvRelationOccurrenceId>],
    target_projection: bool,
    builder: &mut ProjectionBuilder,
) -> Result<(), AnalyzeError> {
    for &id in &query.local_cte_ids {
        let declaration = builder.declaration(id)?;
        collect_query_semantics(&declaration.resolved_query, &[], false, builder)?;
    }
    match &query.body {
        QueryBody::Select(select) => {
            let query_occurrences = query_relation_occurrence_ids(query, builder)?;
            let branch_ordinal =
                branch_ordinal_for_occurrences(&query_occurrences, branch_occurrences)?;
            for (output_index, item) in select.projection.iter().enumerate() {
                if select.distinct {
                    collect_expression_references(&item.expr, builder)?;
                }
                let output_ordinal = target_projection
                    .then(|| u32_from_usize("MV aggregate output ordinal", output_index))
                    .transpose()?;
                collect_aggregates(&item.expr, branch_ordinal, output_ordinal, builder)?;
            }
            for expression in select
                .filter
                .iter()
                .chain(select.group_by.iter())
                .chain(select.having.iter())
            {
                collect_expression_references(expression, builder)?;
                collect_aggregates(expression, branch_ordinal, None, builder)?;
            }
            for inner in select
                .apply_specs
                .iter()
                .map(|spec| &spec.inner)
                .chain(select.predicate_apply_specs.iter().map(|spec| &spec.inner))
            {
                collect_query_semantics(inner, branch_occurrences, false, builder)?;
            }
            if let Some(relation) = &select.from {
                collect_relation_semantics(relation, branch_occurrences, builder)?;
                collect_relation_expression_references(relation, branch_ordinal, builder)?;
            }
        }
        QueryBody::SetOperation(set_op) => {
            collect_query_semantics(&set_op.left, branch_occurrences, target_projection, builder)?;
            collect_query_semantics(
                &set_op.right,
                branch_occurrences,
                target_projection,
                builder,
            )?;
        }
        QueryBody::Values(values) => {
            for item in values.rows.iter().flatten() {
                collect_expression_references(item, builder)?;
            }
        }
    }
    for item in &query.order_by {
        let query_occurrences = query_relation_occurrence_ids(query, builder)?;
        let branch_ordinal =
            branch_ordinal_for_occurrences(&query_occurrences, branch_occurrences)?;
        let key = query.sort_key_expr(item);
        collect_expression_references(&key, builder)?;
        collect_aggregates(&key, branch_ordinal, None, builder)?;
    }
    Ok(())
}

#[recursive::recursive]
fn collect_relation_semantics(
    relation: &Relation,
    branch_occurrences: &[Vec<SqlMvRelationOccurrenceId>],
    builder: &mut ProjectionBuilder,
) -> Result<(), AnalyzeError> {
    match relation {
        Relation::Subquery { query, .. } => {
            collect_query_semantics(query, branch_occurrences, false, builder)
        }
        Relation::Sampled(sampled) => {
            collect_relation_semantics(&sampled.input, branch_occurrences, builder)
        }
        Relation::RowPattern(pattern) => {
            collect_relation_semantics(&pattern.input, branch_occurrences, builder)
        }
        Relation::Join(join) => {
            collect_relation_semantics(&join.left, branch_occurrences, builder)?;
            collect_relation_semantics(&join.right, branch_occurrences, builder)
        }
        Relation::SystemTable { .. }
        | Relation::Scan(_)
        | Relation::IcebergMetadataScan(_)
        | Relation::IcebergDeltaScan(_)
        | Relation::GenerateSeries(_)
        | Relation::Unnest(_)
        | Relation::CTEConsume { .. } => Ok(()),
    }
}

fn branch_ordinal_for_occurrences(
    query_occurrences: &[SqlMvRelationOccurrenceId],
    branch_occurrences: &[Vec<SqlMvRelationOccurrenceId>],
) -> Result<Option<u32>, AnalyzeError> {
    if query_occurrences.is_empty() {
        return Ok(None);
    }
    let matches = branch_occurrences
        .iter()
        .enumerate()
        .filter(|(_, branch)| {
            query_occurrences
                .iter()
                .all(|occurrence| branch.contains(occurrence))
        })
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    match matches.as_slice() {
        [] => Ok(None),
        [index] => Ok(Some(u32_from_usize("UNION branch ordinal", *index)?)),
        _ => Err(AnalyzeError::internal(
            "MV persistence query belongs to multiple UNION branches",
        )),
    }
}

#[recursive::recursive]
fn collect_relation_expression_references(
    relation: &Relation,
    branch_ordinal: Option<u32>,
    builder: &mut ProjectionBuilder,
) -> Result<(), AnalyzeError> {
    if let Relation::Sampled(sampled) = relation {
        return collect_relation_expression_references(&sampled.input, branch_ordinal, builder);
    }
    if let Relation::Join(join) = relation {
        collect_relation_expression_references(&join.left, branch_ordinal, builder)?;
        collect_relation_expression_references(&join.right, branch_ordinal, builder)?;
        if let Some(condition) = &join.condition {
            collect_expression_references(condition, builder)?;
            collect_aggregates(condition, branch_ordinal, None, builder)?;
        }
        for column in &join.using {
            collect_expression_references(&column.value, builder)?;
        }
    }
    Ok(())
}

/// A projection can carry a source path without consuming the surrounding
/// struct. A computation keeps the paths it reads but cannot propagate a
/// later field coordinate back through its result.
fn expression_lineage(
    expression: &TypedExpr,
    builder: &ProjectionBuilder,
) -> Result<ColumnLineage, AnalyzeError> {
    if let Some(lineage) = path_lineage(expression, builder)? {
        return Ok(lineage);
    }
    Ok(ColumnLineage {
        fields: expression_source_field_set(expression, builder)?,
        sources: expression_sources(expression, builder)?,
        passthrough: false,
    })
}

#[recursive::recursive]
fn expression_sources(
    expression: &TypedExpr,
    builder: &ProjectionBuilder,
) -> Result<Arc<SqlMvFieldSources>, AnalyzeError> {
    if let Some(lineage) = path_lineage(expression, builder)? {
        return Ok(lineage.sources);
    }
    if matches!(&expression.kind, ExprKind::SubqueryPlaceholder { .. }) {
        return Err(AnalyzeError::internal(
            "MV persistence has an unresolved subquery placeholder",
        ));
    }
    let mut children = Vec::new();
    visit_expression_children(expression, &mut |child| {
        children.push(expression_sources(child, builder)?);
        Ok::<(), AnalyzeError>(())
    })?;
    Ok(Arc::new(if children.is_empty() {
        SqlMvFieldSources::Empty
    } else {
        SqlMvFieldSources::Arguments(children.into())
    }))
}

#[recursive::recursive]
fn path_lineage(
    expression: &TypedExpr,
    builder: &ProjectionBuilder,
) -> Result<Option<ColumnLineage>, AnalyzeError> {
    let expression = unwrap_nested(expression);
    match &expression.kind {
        ExprKind::ColumnRef { column_id, .. } => {
            Ok(Some(column_lineage(*column_id, builder)?.clone()))
        }
        ExprKind::FunctionCall { args, binding, .. }
            if binding.function_id.as_str() == "builtin.scalar/__row_field/v1" =>
        {
            let [base, ordinal] = args.as_slice() else {
                return Err(AnalyzeError::internal(
                    "bound ROW field access has invalid arity",
                ));
            };
            let ExprKind::Literal(LiteralValue::Int(ordinal)) = &ordinal.kind else {
                return Err(AnalyzeError::internal(
                    "bound ROW field access has no positional identity",
                ));
            };
            let ordinal = usize::try_from(*ordinal)
                .map_err(|_| AnalyzeError::internal("bound ROW field ordinal is out of range"))?;
            let Some(mut lineage) = path_lineage(base, builder)? else {
                return Ok(None);
            };
            if !lineage.passthrough {
                return Ok(Some(lineage));
            }
            let DataType::Struct(fields) = base.value_type.data_type() else {
                return Err(AnalyzeError::internal(
                    "bound ROW field access has no ROW layout",
                ));
            };
            let field = fields.get(ordinal).ok_or_else(|| {
                AnalyzeError::internal("bound ROW field is absent from the original layout")
            })?;
            let coordinate = SqlMvFieldCoordinate {
                ordinal: u32_from_usize("MV nested source field ordinal", ordinal)?,
                name: field.name().clone(),
            };
            let extend_path = |path: &mut SqlMvFieldPath| {
                path.fields.push(coordinate.clone());
                path.whole_subtree = is_container(field.data_type());
            };
            lineage.fields = lineage
                .fields
                .into_iter()
                .map(|mut use_| {
                    extend_path(&mut use_.path);
                    use_
                })
                .collect();
            lineage.sources = lineage.sources.map_fields(&extend_path);
            Ok(Some(lineage))
        }
        _ => Ok(None),
    }
}

fn is_container(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Struct(_)
            | DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::Map(_, _)
    )
}

fn expression_source_field_set(
    expression: &TypedExpr,
    builder: &ProjectionBuilder,
) -> Result<FieldUses, AnalyzeError> {
    let mut references = FieldUses::new();
    walk_expression(expression, &mut |node| match path_lineage(node, builder)? {
        Some(lineage) => {
            references.extend(lineage.fields);
            Ok(false)
        }
        None if matches!(&node.kind, ExprKind::SubqueryPlaceholder { .. }) => Err(
            AnalyzeError::internal("MV persistence has an unresolved subquery placeholder"),
        ),
        None => Ok(true),
    })?;
    Ok(references)
}

fn collect_expression_references(
    expression: &TypedExpr,
    builder: &mut ProjectionBuilder,
) -> Result<(), AnalyzeError> {
    let references = expression_source_field_set(expression, builder)?;
    builder.referenced_fields.extend(references);
    Ok(())
}

fn root_source_fields(references: &FieldUses) -> Vec<SqlMvPersistenceSourceFieldReference> {
    references
        .iter()
        .map(|reference| {
            let root = &reference.path.fields[0];
            SqlMvPersistenceSourceFieldReference {
                occurrence_id: reference.occurrence_id,
                field_ordinal: root.ordinal,
                field_name: root.name.clone(),
            }
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

fn normalize_paths(paths: &mut Vec<SqlMvFieldPath>) {
    paths.sort_unstable();
    let mut normalized: Vec<SqlMvFieldPath> = Vec::with_capacity(paths.len());
    for path in paths.drain(..) {
        // In lexicographic path order all descendants of a consumed subtree are
        // contiguous, so the most recent retained path is sufficient.
        if normalized.last().is_some_and(|previous| {
            previous == &path
                || (previous.whole_subtree && path.fields.starts_with(&previous.fields))
        }) {
            continue;
        }
        normalized.push(path);
    }
    *paths = normalized;
}

fn collect_aggregates(
    expression: &TypedExpr,
    branch_ordinal: Option<u32>,
    output_ordinal: Option<u32>,
    builder: &mut ProjectionBuilder,
) -> Result<(), AnalyzeError> {
    walk_expression(expression, &mut |node| {
        let ExprKind::AggregateCall { name, resolved, .. } = &node.kind else {
            return Ok(true);
        };
        let binding = resolved.resolved();
        let semantic_contract =
            PersistentAggregateContract::from_binding(binding).ok_or_else(|| {
                AnalyzeError::internal("MV aggregate lacks its selected state contract")
            })?;
        let Some(selection) = binding.selected.aggregate.as_ref() else {
            return Err(AnalyzeError::internal(
                "MV aggregate has no selected intermediate state",
            ));
        };
        let FunctionResultType::Scalar(result_type) = &binding.selected.result_type else {
            return Err(AnalyzeError::internal(
                "MV aggregate has no selected scalar result",
            ));
        };
        let aggregate_ordinal = u32_from_usize("MV aggregate ordinal", builder.aggregates.len())?;
        let source_fields = root_source_fields(&expression_source_field_set(node, builder)?);
        builder.aggregates.push(SqlMvPersistenceAggregateFacts {
            aggregate_ordinal,
            branch_ordinal,
            output_ordinal,
            function_identity: name.to_ascii_lowercase(),
            semantic_contract,
            signature: binding.selected.argument_types.clone(),
            logical_argument_count: binding.logical_argument_count,
            result_type: result_type.clone(),
            selection: selection.clone(),
            canonical_bytes: aggregate_binding_signature(binding)?,
            source_fields,
        });
        Ok(true)
    })
}

fn aggregate_binding_signature(binding: &ResolvedFunctionBinding) -> Result<Vec<u8>, AnalyzeError> {
    let selection =
        binding.selected.aggregate.as_ref().ok_or_else(|| {
            AnalyzeError::internal("MV aggregate has no selected intermediate state")
        })?;
    let FunctionResultType::Scalar(result_type) = &binding.selected.result_type else {
        return Err(AnalyzeError::internal(
            "MV aggregate has no selected scalar result",
        ));
    };
    let logical_arguments = binding
        .selected
        .argument_types
        .get(..binding.logical_argument_count)
        .ok_or_else(|| AnalyzeError::internal("MV aggregate logical argument count is invalid"))?;
    let mut writer = CanonicalFactWriter::new("novarocks.sql.mv-aggregate-binding", 1);
    writer.text(binding.function_id.as_str());
    writer.text(binding.selected.overload.as_str());
    writer.sequence(logical_arguments.len());
    for argument in logical_arguments {
        match argument {
            FunctionArgumentType::Value(value) => {
                writer.u32(1);
                writer.value_type(value.value_type());
            }
            FunctionArgumentType::CandidateGroup { .. } => {
                return Err(AnalyzeError::internal(
                    "MV aggregate selected a grouped IN argument",
                ));
            }
            FunctionArgumentType::Lambda {
                parameter_types,
                result_type,
            } => {
                writer.u32(2);
                writer.sequence(parameter_types.len());
                for parameter in parameter_types.iter() {
                    writer.value_type(parameter.value_type());
                }
                writer.value_type(result_type.value_type());
            }
        }
    }
    writer.value_type(result_type.value_type());
    writer.u32(match selection.state_argument_contract {
        AggregateStateArgumentContract::ExactSignature => 1,
        AggregateStateArgumentContract::ValueRootNullabilityIndependent => 2,
    });
    writer.value_type(selection.intermediate_type.value_type());
    writer.text(selection.state_format.as_str());
    Ok(writer.finish())
}

#[recursive::recursive]
fn walk_expression<'a, E>(
    expression: &'a TypedExpr,
    visitor: &mut impl FnMut(&'a TypedExpr) -> Result<bool, E>,
) -> Result<(), E> {
    if visitor(expression)? {
        visit_expression_children(expression, &mut |child| walk_expression(child, visitor))?;
    }
    Ok(())
}

fn visit_expression_children<'a, E>(
    expression: &'a TypedExpr,
    visitor: &mut impl FnMut(&'a TypedExpr) -> Result<(), E>,
) -> Result<(), E> {
    match &expression.kind {
        ExprKind::BooleanConnective { left, right, .. }
        | ExprKind::Let {
            initializer: left,
            body: right,
            ..
        } => {
            visitor(left)?;
            visitor(right)
        }
        ExprKind::Cast { expr, .. }
        | ExprKind::IsNull { expr, .. }
        | ExprKind::Nested(expr)
        | ExprKind::Lambda { body: expr, .. }
        | ExprKind::LambdaFunction { body: expr, .. } => visitor(expr),
        ExprKind::FunctionCall { args, .. } => args.iter().try_for_each(visitor),
        ExprKind::AggregateCall {
            args,
            order_by,
            filter,
            ..
        } => {
            if let Some(filter) = filter {
                visitor(filter)?;
            }
            args.iter().try_for_each(&mut *visitor)?;
            order_by.iter().try_for_each(|item| visitor(&item.expr))
        }
        ExprKind::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => {
            if let Some(operand) = operand {
                visitor(operand)?;
            }
            for (when, then) in when_then {
                visitor(when)?;
                visitor(then)?;
            }
            if let Some(else_expr) = else_expr {
                visitor(else_expr)?;
            }
            Ok(())
        }
        ExprKind::WindowCall {
            args,
            function_order_by,
            partition_by,
            order_by,
            window_frame,
            ..
        } => crate::analysis::window_group_inputs(
            args,
            function_order_by,
            partition_by,
            order_by,
            window_frame.as_deref(),
        )
        .try_for_each(visitor),
        ExprKind::ColumnRef { .. }
        | ExprKind::StaticMark
        | ExprKind::LocalValue(_)
        | ExprKind::LambdaParamRef { .. }
        | ExprKind::Literal(_)
        | ExprKind::Constant(_)
        | ExprKind::SubqueryPlaceholder { .. } => Ok(()),
    }
}

fn unwrap_nested(mut expression: &TypedExpr) -> &TypedExpr {
    while let ExprKind::Nested(inner) = &expression.kind {
        expression = inner;
    }
    expression
}

fn u32_from_usize(label: &str, value: usize) -> Result<u32, AnalyzeError> {
    u32::try_from(value).map_err(|_| AnalyzeError::internal(format!("{label} exceeds u32")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{PlannerTableProvider, ResolvedAnalyzerTable};
    use crate::planner::table::{
        ScanSource, SqlScanKind, SqlScanSource, SqlTableIdentity, SqlTableVersionSelector, TableDef,
    };
    use crate::planning::mv::SqlResolvedMvRefreshInput;
    use novarocks_catalog_types::schema::ColumnDef;

    struct TestCatalog(DataType, bool);

    impl PlannerTableProvider for TestCatalog {
        fn resolve_table_changes(
            &self,
            invocation: &novarocks_sql_parser::ast::TableFunctionInvocation,
            _: Option<&str>,
            _: Option<&novarocks_catalog_types::naming::TableIdentity>,
            _: &crate::compiler::CheckContext,
            _: &crate::compiler::CheckSubject,
        ) -> Result<ResolvedAnalyzerTable, AnalyzeError> {
            let mut changes = self
                .resolve_table_for_analysis(Some("ice"), "sales", "east")
                .unwrap();
            let ScanSource::Sql(source) = &mut changes.planner.source;
            source.kind = SqlScanKind::TableChanges {
                occurrence: invocation.span,
                start_snapshot_id: 10,
                end_snapshot_id: 11,
            };
            Ok(changes)
        }

        fn resolve_table_for_analysis(
            &self,
            catalog: Option<&str>,
            database: &str,
            table: &str,
        ) -> Result<ResolvedAnalyzerTable, String> {
            let mut planner = TableDef {
                name: table.to_string(),
                columns: vec![
                    column("id", DataType::Int64, false),
                    column("region", self.0.clone(), true),
                    column("amount", DataType::Int64, true),
                    column(
                        "attrs",
                        DataType::Struct(
                            vec![
                                arrow::datatypes::Field::new("id", DataType::Int64, false),
                                arrow::datatypes::Field::new("name", self.0.clone(), true),
                                arrow::datatypes::Field::new(
                                    "tags",
                                    DataType::List(std::sync::Arc::new(
                                        arrow::datatypes::Field::new("item", DataType::Int64, true),
                                    )),
                                    true,
                                ),
                            ]
                            .into(),
                        ),
                        true,
                    ),
                ],
                iceberg_row_lineage_metadata_columns: Vec::new(),
                source: ScanSource::Sql(SqlScanSource::new(
                    crate::compiler::mv_rewrite::test_target_binding(),
                    SqlTableIdentity {
                        catalog: catalog.unwrap_or("ice").to_string(),
                        namespace: database.to_string(),
                        table: table.to_string(),
                    },
                    SqlScanKind::Data {
                        version: SqlTableVersionSelector::Current,
                    },
                )),
            };
            if self.1 {
                planner.columns.swap(0, 2);
            }
            Ok(ResolvedAnalyzerTable::from_planner(
                catalog, database, planner,
            ))
        }
    }

    fn column(name: &str, data_type: DataType, nullable: bool) -> ColumnDef {
        ColumnDef {
            name: name.to_string(),
            data_type,
            nullable,
            write_default: None,
            logical_type: None,
        }
    }

    fn input(sql: &str) -> SqlResolvedMvRefreshInput {
        input_with_layout(sql, DataType::Utf8)
    }

    fn input_with_layout(sql: &str, carrier: DataType) -> SqlResolvedMvRefreshInput {
        let query = &novarocks_sql_parser::parser::parse_query(sql).expect("parse query");
        let (resolved, _, _) = crate::analyzer::analyze(
            sql_catalog![Numeric, Collection, Value, Aggregate],
            query,
            &TestCatalog(carrier, false),
            "sales",
        )
        .expect("analyze query");
        SqlResolvedMvRefreshInput::checked_for_test(resolved).expect("named MV output declaration")
    }

    fn facts(sql: &str) -> SqlMvCreatePersistenceFacts {
        input(sql)
            .create_persistence_facts()
            .expect("persistence facts")
    }

    fn declared(sql: &str) -> SqlResolvedMvRefreshInput {
        let catalog = sql_catalog![Numeric, Collection, Value, Aggregate, Window, Mv]
            .snapshot_with_execution(installed![
                Numeric, Collection, Value, Aggregate, Window, Mv
            ]);
        let functions = catalog.as_ref();
        let query = novarocks_sql_parser::parser::parse_query(sql).expect("valid SQL");
        let definition = crate::analyzer::analyze_mv_definition(
            &query,
            &TestCatalog(DataType::Utf8, false),
            "sales",
            crate::compiler::CheckSubject::Statement,
            functions,
            crate::constant::test_constant_policy(),
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap_or_else(|error| panic!("analyze {sql}: {error}"));
        SqlResolvedMvRefreshInput::from_admitted_definition(functions, definition, &query)
            .unwrap_or_else(|error| panic!("admit {sql}: {error}"))
    }

    #[test]
    fn full_computation_survives_unavailable_incremental_shapes() {
        for sql in [
            "SELECT DISTINCT region FROM east",
            "SELECT region FROM east ORDER BY region",
        ] {
            let input = declared(sql);
            assert!(input.full_only());
            let control = crate::optimizer::test_optimizer_control();
            assert!(matches!(
                input.refresh_property(control).unwrap().identity,
                crate::planning::mv::TargetIdentity::FullOnly
            ));
            assert!(input.refresh_contract(control).is_err());
        }
    }

    #[test]
    fn mv_reopened_cte_shadowing_and_unused_sources_keep_original_positions() {
        let sql = "WITH east AS (SELECT id, region FROM ice.sales.west WHERE amount > 0),
                   unused AS (SELECT id FROM audit)
                   SELECT x.id FROM east x WHERE false";
        let first = declared(sql);
        assert!(first.full_only());
        assert!(!first.simple_scan());
        let facts = first.create_persistence_facts().unwrap();
        let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
        let stored = novarocks_sql_parser::printer::print_query(&query).unwrap();
        assert_eq!(facts, declared(&stored).create_persistence_facts().unwrap());
        assert_eq!(
            facts
                .relation_occurrences()
                .iter()
                .map(|source| source.relation())
                .collect::<Vec<_>>(),
            ["west", "audit"]
        );
        assert_eq!(refs(&facts.outputs()[0]), [(0, 0, "id")]);
        assert_eq!(
            paths(&facts.relation_occurrences()[1]),
            [(vec!["id"], false)]
        );
        assert!(
            facts
                .field_uses()
                .iter()
                .any(|u| u.query_path == [SqlMvQueryPathStep::Cte(1)])
        );
        let simple =
            declared("WITH east AS (SELECT id FROM west) SELECT x.id FROM (SELECT id FROM east) x");
        assert!(simple.simple_scan());
        let property = simple
            .refresh_property(&crate::compiler::SqlCompileControl::unbounded())
            .unwrap();
        assert_eq!(
            property.identity,
            crate::planning::mv::TargetIdentity::BaseRowId
        );
        assert_eq!(property.base_refs[0].table, "west");
    }

    #[test]
    fn mv_ordinary_queries_do_not_need_an_apply_key_or_private_state() {
        for (sql, sources) in [
            ("SELECT 1 AS id", 0),
            ("SELECT id FROM (VALUES (1), (2)) x(id)", 0),
            ("SELECT x FROM TABLE(sequence(1, 3)) s(x)", 0),
            ("SELECT x FROM TABLE(sequence(1 + 1, 3)) s(x)", 0),
            ("SELECT DISTINCT id FROM east", 1),
            ("SELECT id FROM east UNION ALL SELECT 1", 1),
            ("SELECT id FROM east UNION SELECT id FROM west", 2),
            ("SELECT id FROM east INTERSECT SELECT id FROM west", 2),
            ("SELECT a.id FROM east a LEFT JOIN east b ON a.id = b.id", 2),
            (
                "SELECT id FROM east ORDER BY amount OFFSET 1 ROWS LIMIT 2",
                1,
            ),
            (
                "SELECT row_number() OVER (PARTITION BY region ORDER BY amount) AS n FROM east",
                1,
            ),
            ("SELECT id FROM east WHERE id IN (SELECT id FROM west)", 2),
            ("SELECT count(*) AS n FROM east HAVING count(*) > 1", 1),
        ] {
            let input = declared(sql);
            assert!(input.full_only(), "{sql}");
            let facts = input
                .create_persistence_facts()
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
            assert_eq!(facts.relation_occurrences().len(), sources, "{sql}");
            assert!(facts.unknown_sources().is_empty());
            assert_eq!(facts.outputs().len(), 1);
            let control = crate::compiler::SqlCompileControl::unbounded();
            let property = input.refresh_property(&control).unwrap();
            assert_eq!(
                property.identity,
                crate::planning::mv::TargetIdentity::FullOnly,
                "{sql}"
            );
            property
                .validate_stateless_create_contract(&control)
                .unwrap();
            assert!(
                input
                    .aggregate_state_table_layout(DecimalOverflowPolicy::ReportError)
                    .unwrap()
                    .is_none()
            );
        }
        let window = declared(
            "SELECT row_number() OVER (PARTITION BY region ORDER BY amount) AS n FROM east",
        )
        .create_persistence_facts()
        .unwrap();
        assert_eq!(
            refs(&window.outputs()[0]),
            [(0, 1, "region"), (0, 2, "amount")]
        );
    }

    #[test]
    fn mv_recursive_declaration_registers_anchor_and_step_once() {
        let sql = "WITH RECURSIVE reach(x) AS (SELECT id FROM seed UNION ALL
                   SELECT e.id FROM reach r JOIN edges e ON r.x = e.amount) SELECT x FROM reach";
        let input = declared(sql);
        let declaration = input.create_persistence_facts().unwrap();
        assert!(input.full_only());
        assert_eq!(
            declaration
                .relation_occurrences()
                .iter()
                .map(|source| source.relation())
                .collect::<Vec<_>>(),
            ["seed", "edges"]
        );
        for depth in [2, 3] {
            let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
            let settings =
                crate::sql_mode::SqlSemanticSettings::default().with_recursive_cte_max_depth(depth);
            let (resolved, registry, _) =
                crate::analyzer::analyze_with_function_catalog_and_sql_semantics(
                    &query,
                    &TestCatalog(DataType::Utf8, false),
                    "sales",
                    sql_catalog![Numeric, Value],
                    &settings,
                    crate::constant::test_constant_policy(),
                    &crate::compiler::SqlCompileControl::unbounded(),
                )
                .unwrap();
            let body = &registry
                .get(resolved.local_cte_ids[0])
                .unwrap()
                .resolved_query
                .body;
            let QueryBody::SetOperation(set) = body else {
                panic!("recursive expansion")
            };
            assert_eq!(set.right_recursion_probe_depth.unwrap().get(), depth as u32);
            assert_eq!(
                resolved.output_columns[0].value_type.data_type(),
                declaration.outputs()[0].data_type()
            );
            assert_eq!(
                declared(sql).create_persistence_facts().unwrap(),
                declaration
            );
        }
    }

    #[test]
    fn mv_only_join_delta_expressions_demand_mixed_rows() {
        let safe = declared("SELECT a.id FROM east a JOIN east b ON a.id = b.id");
        assert!(!safe.full_only());
        assert!(!safe.may_evaluate_on_extra_rows());
        let single = declared("SELECT 100 / amount AS v FROM east");
        assert!(single.simple_scan());
        assert!(!single.may_evaluate_on_extra_rows());
        for sql in [
            "SELECT 100 / (a.amount + b.amount) AS v FROM east a JOIN east b ON a.id = b.id",
            "SELECT a.id FROM east a JOIN east b ON a.id = b.id WHERE 100 / (a.amount + b.amount) > 1",
            "SELECT sum(100 / (a.amount + b.amount)) AS n FROM east a JOIN east b ON a.id = b.id",
        ] {
            assert!(declared(sql).may_evaluate_on_extra_rows(), "{sql}");
        }
    }

    #[test]
    fn mv_table_changes_is_distinct_from_the_same_tables_current_scan() {
        let input = declared(
            "SELECT c.id FROM TABLE(ice.system.table_changes('sales', 'east', 10, 11)) c
             JOIN east e ON c.id = e.id",
        );
        let facts = input.create_persistence_facts().unwrap();
        assert!(input.full_only());
        assert_eq!(facts.relation_occurrences().len(), 1);
        assert_eq!(facts.relation_occurrences()[0].relation(), "east");
        assert_eq!(
            facts.unknown_sources(),
            &[SqlMvUnknownSource {
                occurrence_id: 1,
                kind: SqlMvUnknownSourceKind::TableChanges,
            }]
        );
    }

    #[test]
    fn mv_layout_requires_both_complete_and_incremental_algorithms() {
        for (query, eligible) in [
            ("SELECT count(*) AS n FROM east", true),
            ("SELECT count(*) AS n FROM east LIMIT 1", false),
            (
                "SELECT region, max(region) AS n FROM east GROUP BY region",
                false,
            ),
        ] {
            let input = declared(query);
            assert_eq!(input.full_only(), !eligible, "{query}");
            assert_eq!(
                input
                    .aggregate_state_table_layout(DecimalOverflowPolicy::ReportError)
                    .unwrap()
                    .is_some(),
                eligible,
                "{query}"
            );
        }
    }

    #[test]
    fn same_sql_retains_argument_order_after_source_ordinal_rebinding() {
        fn predicate_source_names(sql: &str, reordered: bool) -> Vec<String> {
            let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
            let (resolved, _, _) = crate::analyzer::analyze(
                sql_catalog![Value],
                &query,
                &TestCatalog(DataType::Utf8, reordered),
                "sales",
            )
            .unwrap();
            let proof = project_create_persistence_facts(
                &resolved,
                &["output".to_string()],
                &[],
                &CTERegistry::default(),
            )
            .unwrap();
            let filter = proof
                .field_uses()
                .iter()
                .find(|use_| use_.location == SqlMvUseLocation::Filter)
                .unwrap();
            let SqlMvFieldSources::Arguments(args) = filter.sources.as_ref() else {
                panic!("expected two ordered comparison arguments");
            };
            args.iter()
                .map(|arg| {
                    let SqlMvFieldSources::Field { path, .. } = arg.as_ref() else {
                        panic!("expected a direct field source");
                    };
                    path.fields()[0].name().to_owned()
                })
                .collect()
        }

        let positional = "SELECT x FROM orders AS q(x, r, y, a) WHERE x < y";
        assert_eq!(predicate_source_names(positional, false), ["id", "amount"]);
        assert_eq!(predicate_source_names(positional, true), ["amount", "id"]);

        let named = "SELECT id FROM orders WHERE id < amount";
        assert_eq!(predicate_source_names(named, false), ["id", "amount"]);
        assert_eq!(predicate_source_names(named, true), ["id", "amount"]);
    }

    #[test]
    fn definition_use_keeps_branch_arguments_and_repeated_leaves() {
        fn leaves(sources: &SqlMvFieldSources) -> Vec<(u32, &str)> {
            match sources {
                SqlMvFieldSources::Empty => Vec::new(),
                SqlMvFieldSources::Field { occurrence, path } => {
                    vec![(occurrence.get(), path.fields().last().unwrap().name())]
                }
                SqlMvFieldSources::Arguments(children) => {
                    children.iter().flat_map(|child| leaves(child)).collect()
                }
                SqlMvFieldSources::UnionAll(children) => {
                    children.iter().flat_map(|child| leaves(child)).collect()
                }
            }
        }
        let proof = facts(
            "SELECT delta, id-id AS repeated FROM (
               SELECT id, amount-id AS delta FROM first_orders
               UNION ALL
               SELECT id, id-amount AS delta FROM other_orders
             ) q WHERE id > 0",
        );
        let root = |location| {
            &proof
                .field_uses()
                .iter()
                .find(|use_| use_.query_path.is_empty() && use_.location == location)
                .unwrap()
                .sources
        };
        let SqlMvFieldSources::UnionAll([left, right]) = root(SqlMvUseLocation::Output(0)).as_ref()
        else {
            panic!("derived UNION output lost ordered input branches");
        };
        assert_eq!(leaves(left), [(0, "amount"), (0, "id")]);
        assert_eq!(leaves(right), [(1, "id"), (1, "amount")]);
        assert_eq!(
            leaves(root(SqlMvUseLocation::Output(1))),
            [(0, "id"), (1, "id"), (0, "id"), (1, "id")]
        );
        assert_eq!(
            leaves(root(SqlMvUseLocation::Filter)),
            [(0, "id"), (1, "id")]
        );
        assert!(proof.field_uses().iter().any(|use_| {
            use_.query_path == [SqlMvQueryPathStep::From, SqlMvQueryPathStep::UnionRight]
                && use_.location == SqlMvUseLocation::Output(1)
        }));
    }

    #[test]
    fn partition_replacement_keeps_direct_lineage_per_union_occurrence() {
        let direct = facts("SELECT id AS k FROM t UNION ALL SELECT id AS k FROM t");
        let sources = direct.partition_replacement_sources().unwrap();
        assert_eq!(sources.len(), 2);
        assert_ne!(sources[0].0, sources[1].0);
        assert_eq!(sources[0].1, [true]);
        assert_eq!(sources[1].1, [true]);
        assert!(direct.outputs()[0].direct_source().is_none());

        let computed = facts("SELECT id AS k FROM t UNION ALL SELECT id + 1 AS k FROM t");
        let sources = computed.partition_replacement_sources().unwrap();
        assert_eq!(sources[0].1, [true]);
        assert_eq!(sources[1].1, [false]);

        let nullable = facts("SELECT id AS k FROM t UNION ALL SELECT amount AS k FROM t");
        let sources = nullable.partition_replacement_sources().unwrap();
        assert_eq!(sources[0].1, [true]);
        assert_eq!(sources[1].1, [true]);
    }

    #[test]
    fn aggregate_state_table_keeps_unprojected_keys_and_exact_call_lanes() {
        use novarocks_functions::AggregateMaintenanceEncoding;
        let input = input("SELECT count(*) AS n, sum(amount) AS total FROM t GROUP BY id");
        let layout = input
            .aggregate_state_table_layout(DecimalOverflowPolicy::ReportError)
            .unwrap()
            .unwrap();
        assert_eq!(
            layout
                .visible_columns
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
            ["n", "total"]
        );
        let [relation] = layout.relations.as_slice() else {
            panic!("expected one aggregate state relation");
        };
        assert_eq!(relation.group_keys.len(), 1);
        assert_eq!(
            layout.state_columns[relation.group_keys[0].column].ddl.name,
            "_mv_key_0"
        );
        let [count, sum] = relation.calls.as_slice() else {
            panic!("expected COUNT and SUM state contracts");
        };
        let facts = input.create_persistence_facts().unwrap();
        assert_eq!(
            count.binding_signature,
            facts.aggregates()[0].canonical_bytes()
        );
        assert_eq!(
            sum.binding_signature,
            facts.aggregates()[1].canonical_bytes()
        );
        assert_eq!(
            sum.contract.components()[0].encoding,
            AggregateMaintenanceEncoding::WideSumI128V1
        );
        assert_eq!(
            layout.state_columns[sum.columns[0]].value_type.data_type(),
            &DataType::FixedSizeBinary(16)
        );
        let witness = facts.aggregate_partition_isolation().unwrap();
        assert_eq!(witness.fields.len(), 1);
        assert_eq!(witness.fields[0].group_ordinal, 0);
        assert_eq!(witness.fields[0].field.field_name(), "id");
        assert!(facts.partition_replacement_sources().is_none());
    }

    #[test]
    fn aggregate_group_isolation_cannot_use_a_projected_measure_or_a_computed_key() {
        let different_key = facts("SELECT count(id) AS n FROM t GROUP BY amount");
        let witness = different_key.aggregate_partition_isolation().unwrap();
        assert_eq!(witness.fields.len(), 1);
        assert_eq!(witness.fields[0].field.field_name(), "amount");
        let computed = facts("SELECT count(*) AS n FROM t GROUP BY id + 1");
        assert!(computed.aggregate_partition_isolation().is_none());
        let global = input("SELECT count(*) AS n FROM t")
            .aggregate_state_table_layout(DecimalOverflowPolicy::ReportError)
            .unwrap()
            .unwrap();
        assert!(global.relations[0].group_keys.is_empty());
        assert_eq!(global.hash, PartitionHashAlgorithm::ExchangeV1);
    }

    fn refs(output: &SqlMvPersistenceOutputFacts) -> Vec<(u32, u32, &str)> {
        output
            .source_fields()
            .iter()
            .map(|field| {
                (
                    field.occurrence_id().get(),
                    field.field_ordinal(),
                    field.field_name(),
                )
            })
            .collect()
    }

    #[test]
    fn ordinary_execution_views_keep_mv_output_binding_and_refresh_facts() {
        let query = "SELECT region, max(region) AS max_region FROM orders GROUP BY region";
        let offsets = input_with_layout(query, DataType::Utf8);
        let views = input_with_layout(query, DataType::Utf8View);
        let offset_facts = offsets.create_persistence_facts().unwrap();
        let view_facts = views.create_persistence_facts().unwrap();

        for (offset, view) in offset_facts.outputs().iter().zip(view_facts.outputs()) {
            assert_eq!(offset.data_type(), &DataType::Utf8);
            assert_eq!(view.data_type(), &DataType::Utf8View);
            assert_eq!(offset.canonical_bytes(), view.canonical_bytes());
            assert_eq!(offset.direct_source(), view.direct_source());
            assert_eq!(refs(offset), refs(view));
        }
        let [offset] = offset_facts.aggregates() else {
            panic!("original max aggregate")
        };
        let [view] = view_facts.aggregates() else {
            panic!("view max aggregate")
        };
        assert_ne!(offset.argument_types(), view.argument_types());
        assert_eq!(offset.function_id(), view.function_id());
        assert_eq!(offset.overload_id(), view.overload_id());
        assert_eq!(
            offset.selection().intermediate_type,
            view.selection().intermediate_type
        );
        assert_eq!(
            offset.selection().state_format,
            view.selection().state_format
        );
        assert_eq!(offset.canonical_bytes(), view.canonical_bytes());
        assert_eq!(
            offset_facts.relation_occurrences()[0].canonical_bytes(),
            view_facts.relation_occurrences()[0].canonical_bytes(),
        );
        let control = crate::compiler::SqlCompileControl::unbounded();
        assert_eq!(
            offsets.refresh_contract(&control).unwrap(),
            views.refresh_contract(&control).unwrap()
        );

        let changed = input_with_layout(
            "SELECT region, min(region) AS max_region FROM orders GROUP BY region",
            DataType::Utf8View,
        )
        .create_persistence_facts()
        .unwrap();
        assert_ne!(
            changed.aggregates()[0].canonical_bytes(),
            view.canonical_bytes()
        );
    }

    #[test]
    fn projection_preserves_output_order_type_and_filter_fields() {
        let facts = facts(
            "SELECT id AS order_id, amount + 1 AS adjusted FROM orders WHERE region IS NOT NULL",
        );
        assert_eq!(facts.relation_occurrences().len(), 1);
        assert_eq!(facts.outputs()[0].name(), "order_id");
        assert_eq!(facts.outputs()[0].output_ordinal(), 0);
        assert_eq!(facts.outputs()[0].data_type(), &DataType::Int64);
        let mut expected = CanonicalFactWriter::new("novarocks.sql.mv-output-type", 1);
        expected.value_type(FunctionValueType::new(DataType::Int64, false).value_type());
        assert_eq!(facts.outputs()[0].canonical_bytes(), expected.finish());
        assert_eq!(refs(&facts.outputs()[0]), vec![(0, 0, "id")]);
        assert_eq!(facts.outputs()[1].name(), "adjusted");
        assert_eq!(refs(&facts.outputs()[1]), vec![(0, 2, "amount")]);
        assert_eq!(
            facts.relation_occurrences()[0]
                .referenced_fields()
                .iter()
                .map(SqlMvPersistenceSourceFieldFacts::name)
                .collect::<Vec<_>>(),
            vec!["id", "region", "amount"]
        );
    }

    #[test]
    fn join_preserves_both_occurrences_and_qualifies_output_and_predicate_fields() {
        let facts = facts("SELECT l.region, r.amount FROM orders l JOIN orders r ON l.id = r.id");

        assert_eq!(facts.relation_occurrences().len(), 2);
        assert_eq!(facts.relation_occurrences()[0].occurrence_id().get(), 0);
        assert_eq!(facts.relation_occurrences()[0].qualifier(), "l");
        assert_eq!(facts.relation_occurrences()[1].occurrence_id().get(), 1);
        assert_eq!(facts.relation_occurrences()[1].qualifier(), "r");
        assert_eq!(refs(&facts.outputs()[0]), vec![(0, 1, "region")]);
        assert_eq!(refs(&facts.outputs()[1]), vec![(1, 2, "amount")]);
        assert_eq!(
            facts.relation_occurrences()[0]
                .referenced_fields()
                .iter()
                .map(SqlMvPersistenceSourceFieldFacts::name)
                .collect::<Vec<_>>(),
            vec!["id", "region"]
        );
        assert_eq!(
            facts.relation_occurrences()[1]
                .referenced_fields()
                .iter()
                .map(SqlMvPersistenceSourceFieldFacts::name)
                .collect::<Vec<_>>(),
            vec!["id", "amount"]
        );
    }

    #[test]
    fn aggregate_calls_keep_output_order_function_and_source_occurrence() {
        let facts = facts(
            "SELECT region, sum(amount) AS total, count(*) AS rows FROM orders GROUP BY region",
        );

        assert_eq!(facts.aggregates().len(), 2);
        assert_eq!(facts.aggregates()[0].aggregate_ordinal(), 0);
        assert_eq!(facts.aggregates()[0].output_ordinal(), Some(1));
        assert_eq!(facts.aggregates()[0].function_identity(), "sum");
        assert_eq!(
            facts.aggregates()[0]
                .source_fields()
                .iter()
                .map(|field| (field.occurrence_id().get(), field.field_name()))
                .collect::<Vec<_>>(),
            vec![(0, "amount")]
        );
        assert_eq!(facts.aggregates()[1].output_ordinal(), Some(2));
        assert_eq!(facts.aggregates()[1].function_identity(), "count");
        assert!(facts.aggregates()[1].source_fields().is_empty());
        assert_eq!(facts.aggregates()[0].argument_types().len(), 1);
        assert_eq!(
            facts.aggregates()[0].function_id().as_str(),
            "builtin.aggregate/sum/v1"
        );
        assert!(!facts.aggregates()[0].canonical_bytes().is_empty());
    }

    #[test]
    fn union_all_preserves_leaf_order_membership_and_combines_output_references() {
        let facts = facts(
            "SELECT id, amount FROM east UNION ALL SELECT id, amount FROM west UNION ALL SELECT id, amount FROM central",
        );

        assert_eq!(facts.relation_occurrences().len(), 3);
        assert_eq!(
            facts
                .relation_occurrences()
                .iter()
                .map(SqlMvPersistenceRelationOccurrenceFacts::relation)
                .collect::<Vec<_>>(),
            vec!["east", "west", "central"]
        );
        assert_eq!(facts.union_branches().len(), 3);
        assert_eq!(
            facts.union_branches()[0].relation_occurrence_ids(),
            &[SqlMvRelationOccurrenceId::new(0)]
        );
        assert_eq!(
            facts.union_branches()[1].relation_occurrence_ids(),
            &[SqlMvRelationOccurrenceId::new(1)]
        );
        assert_eq!(
            facts.union_branches()[2].relation_occurrence_ids(),
            &[SqlMvRelationOccurrenceId::new(2)]
        );
        assert_eq!(facts.union_branches()[2].output_ordinals(), &[0, 1]);
        assert_eq!(
            refs(&facts.outputs()[0]),
            vec![(0, 0, "id"), (1, 0, "id"), (2, 0, "id")]
        );
    }

    #[test]
    fn union_aggregate_calls_retain_their_ordered_branch_membership() {
        let facts = facts(
            "SELECT region, sum(amount) AS total FROM east GROUP BY region UNION ALL SELECT region, sum(amount) AS total FROM west GROUP BY region",
        );

        assert_eq!(facts.aggregates().len(), 2);
        assert_eq!(facts.aggregates()[0].aggregate_ordinal(), 0);
        assert_eq!(facts.aggregates()[0].branch_ordinal(), Some(0));
        assert_eq!(facts.aggregates()[0].output_ordinal(), Some(1));
        assert_eq!(facts.aggregates()[1].aggregate_ordinal(), 1);
        assert_eq!(facts.aggregates()[1].branch_ordinal(), Some(1));
        assert_eq!(facts.aggregates()[1].output_ordinal(), Some(1));
        assert_eq!(
            facts.aggregates()[0].source_fields()[0]
                .occurrence_id()
                .get(),
            0
        );
        assert_eq!(
            facts.aggregates()[1].source_fields()[0]
                .occurrence_id()
                .get(),
            1
        );
    }

    #[test]
    fn aggregate_over_union_fan_in_resolves_derived_columns_to_leaf_occurrences() {
        let facts = facts(
            "SELECT k, sum(v) AS total FROM (SELECT id AS k, amount AS v FROM east UNION ALL SELECT id AS k, amount AS v FROM west) u GROUP BY k",
        );

        assert_eq!(facts.relation_occurrences().len(), 2);
        // A UNION under an aggregate is an input to one aggregate, not a
        // branch. The aggregate merges both leaves into one group per key, so
        // there is no per-branch row to tell apart and nothing for a branch
        // discriminator to hold. Both leaves are still separate occurrences,
        // which is what the lineage below is resolved against.
        assert!(facts.union_branches().is_empty());
        assert_eq!(refs(&facts.outputs()[0]), vec![(0, 0, "id"), (1, 0, "id")]);
        assert_eq!(
            refs(&facts.outputs()[1]),
            vec![(0, 2, "amount"), (1, 2, "amount")]
        );
        assert_eq!(facts.aggregates().len(), 1);
        assert_eq!(facts.aggregates()[0].branch_ordinal(), None);
        assert_eq!(facts.aggregates()[0].output_ordinal(), Some(1));
        assert_eq!(
            facts.aggregates()[0]
                .source_fields()
                .iter()
                .map(|field| (field.occurrence_id().get(), field.field_name()))
                .collect::<Vec<_>>(),
            vec![(0, "amount"), (1, "amount")]
        );
    }

    #[test]
    fn aggregate_state_fan_in_keys_store_ordered_direct_fields_and_union_nullability() {
        let layout =
            |sql| input(sql).aggregate_state_table_layout(DecimalOverflowPolicy::ReportError);
        let first = layout(
            "SELECT k, count(*) AS n FROM (SELECT id AS k FROM east UNION ALL SELECT amount AS k FROM west) u GROUP BY k",
        )
        .unwrap()
        .unwrap();
        let swapped = layout(
            "SELECT k, count(*) AS n FROM (SELECT amount AS k FROM east UNION ALL SELECT id AS k FROM west) u GROUP BY k",
        )
        .unwrap()
        .unwrap();
        let [relation] = first.relations.as_slice() else {
            panic!("the outer aggregate has one state relation");
        };
        let [key] = relation.group_keys.as_slice() else {
            panic!("the outer aggregate has one grouping key");
        };
        assert_eq!(first.state_columns[key.column].ddl.name, "_mv_key_0");
        assert!(first.state_columns[key.column].value_type.nullable());
        assert_ne!(
            key.expression_identity,
            swapped.relations[0].group_keys[0].expression_identity
        );
        assert!(
            layout(
                "SELECT k, count(*) AS n FROM (SELECT id AS k FROM east UNION ALL SELECT amount + 1 AS k FROM west) u GROUP BY k"
            )
            .unwrap().is_none()
        );
    }

    #[test]
    fn nested_union_fan_in_keeps_left_to_right_leaf_and_lineage_order() {
        let facts = facts(
            "SELECT k, sum(v) AS total FROM (SELECT id AS k, amount AS v FROM east UNION ALL SELECT id AS k, amount AS v FROM west UNION ALL SELECT id AS k, amount AS v FROM central) u GROUP BY k",
        );

        assert_eq!(
            facts
                .relation_occurrences()
                .iter()
                .map(SqlMvPersistenceRelationOccurrenceFacts::relation)
                .collect::<Vec<_>>(),
            vec!["east", "west", "central"]
        );
        // Three leaves feeding one aggregate are three occurrences and no
        // branches; their left-to-right order is carried by the occurrences
        // and by the output lineage below.
        assert!(facts.union_branches().is_empty());
        assert_eq!(
            refs(&facts.outputs()[1]),
            vec![(0, 2, "amount"), (1, 2, "amount"), (2, 2, "amount")]
        );
    }

    fn paths(occurrence: &SqlMvPersistenceRelationOccurrenceFacts) -> Vec<(Vec<&str>, bool)> {
        occurrence
            .field_paths()
            .iter()
            .map(|path| {
                (
                    path.fields()
                        .iter()
                        .map(SqlMvFieldCoordinate::name)
                        .collect(),
                    path.whole_subtree(),
                )
            })
            .collect()
    }

    #[test]
    fn struct_paths_keep_the_original_layout_across_passthroughs() {
        let direct = facts("SELECT attrs.id AS a FROM orders");
        let positional = facts("SELECT attrs[1] AS a FROM orders");
        assert_eq!(
            positional.relation_occurrences()[0].canonical_bytes(),
            direct.relation_occurrences()[0].canonical_bytes()
        );
        let aliased =
            facts("SELECT payload.id AS a FROM (SELECT attrs AS payload, amount FROM orders) q");
        let occurrence = &aliased.relation_occurrences()[0];
        assert_eq!(paths(occurrence), vec![(vec!["attrs", "id"], false)]);
        let fields = occurrence.field_paths()[0].fields();
        assert_eq!((fields[0].ordinal(), fields[1].ordinal()), (3, 0));
        assert_eq!(occurrence.read_selection(), SqlMvReadSelection::Current);
        assert_eq!(
            occurrence.binding(),
            crate::compiler::mv_rewrite::test_target_binding()
        );
        assert_eq!(
            occurrence.canonical_bytes(),
            direct.relation_occurrences()[0].canonical_bytes()
        );
        assert_eq!(
            aliased.outputs()[0].canonical_bytes(),
            direct.outputs()[0].canonical_bytes()
        );
    }

    #[test]
    fn collections_and_whole_structs_cover_their_complete_consumed_subtree() {
        let indexed = facts("SELECT attrs.tags[id] AS item FROM orders");
        assert_eq!(
            paths(&indexed.relation_occurrences()[0]),
            vec![(vec!["id"], false), (vec!["attrs", "tags"], true)]
        );
        let whole_struct = facts("SELECT attrs AS payload, attrs.id AS subfield FROM orders");
        assert_eq!(
            paths(&whole_struct.relation_occurrences()[0]),
            vec![(vec!["attrs"], true)]
        );
    }

    #[test]
    fn grouping_sets_and_scalar_subqueries_contribute_source_paths() {
        let grouped = facts(
            "SELECT region, sum(amount) AS total FROM orders GROUP BY GROUPING SETS ((region, id), (region))",
        );
        assert_eq!(
            paths(&grouped.relation_occurrences()[0]),
            vec![
                (vec!["id"], false),
                (vec!["region"], false),
                (vec!["amount"], false)
            ]
        );
        let scalar = facts("SELECT id, (SELECT max(amount) FROM east) AS maximum FROM orders");
        assert_eq!(scalar.relation_occurrences().len(), 2);
        assert_eq!(
            paths(&scalar.relation_occurrences()[0]),
            vec![(vec!["id"], false)]
        );
        assert_eq!(
            paths(&scalar.relation_occurrences()[1]),
            vec![(vec!["amount"], false)]
        );
        assert_eq!(scalar.aggregates()[0].output_ordinal(), None);
    }

    #[test]
    fn aggregate_binding_keeps_every_byte_of_a_long_selected_key() {
        use novarocks_functions::{FunctionBindingRequest, FunctionKind, binding_test_control};
        let mut bound = test_metadata![Aggregate]
            .resolve_bound_user(
                "count",
                FunctionKind::Aggregate,
                FunctionBindingRequest {
                    arguments: &[],
                    logical_argument_count: 0,
                    expected_result_type: None,
                },
                binding_test_control(),
            )
            .unwrap();
        bound.aggregate_meaning = None;
        let long = novarocks_functions::aggregate_overload_id(
            "count",
            &format!("({})->i64", "x".repeat(1025)),
        )
        .unwrap();
        bound.selected.overload = long.clone();
        let signature = aggregate_binding_signature(&bound).unwrap();
        let mut expected = CanonicalFactWriter::new("novarocks.sql.mv-aggregate-binding", 1);
        expected.text(bound.function_id.as_str());
        expected.text(long.as_str());
        expected.sequence(0);
        let FunctionResultType::Scalar(result) = &bound.selected.result_type else {
            panic!("scalar count")
        };
        expected.value_type(result.value_type());
        expected.u32(2);
        let selection = bound.selected.aggregate.as_ref().unwrap();
        expected.value_type(selection.intermediate_type.value_type());
        expected.text(selection.state_format.as_str());
        assert_eq!(signature, expected.finish());
    }

    #[test]
    fn count_overload_preserves_each_original_call_signature() {
        let input = input("SELECT count(*) AS n, count(amount) AS nz FROM t GROUP BY id");
        let facts = input.create_persistence_facts().unwrap();
        let layout = input
            .aggregate_state_table_layout(DecimalOverflowPolicy::ReportError)
            .unwrap()
            .unwrap();
        let [relation] = layout.relations.as_slice() else {
            panic!("one relation")
        };
        let [star, value] = facts.aggregates() else {
            panic!("two calls")
        };
        assert_eq!(star.overload_id(), value.overload_id());
        assert_ne!(star.canonical_bytes(), value.canonical_bytes());
        assert_eq!(relation.calls.len(), 2);
        for (ordinal, fact) in facts.aggregates().iter().enumerate() {
            assert_eq!(fact.aggregate_ordinal() as usize, ordinal);
            assert_eq!(fact.argument_types().len(), ordinal);
            assert_eq!(
                fact.overload_id().as_str(),
                "builtin.aggregate/count/()->i64 | (any)->i64"
            );
            let call = &relation.calls[ordinal];
            assert_eq!(&call.ordinary, fact.semantic_contract());
            let mut expected = CanonicalFactWriter::new("novarocks.sql.mv-aggregate-binding", 1);
            expected.text(fact.function_id().as_str());
            expected.text(fact.overload_id().as_str());
            expected.sequence(ordinal);
            for argument in fact.argument_types() {
                let FunctionArgumentType::Value(value) = argument else {
                    panic!("COUNT value")
                };
                expected.u32(1);
                expected.value_type(value.value_type());
            }
            expected.value_type(fact.result_type().value_type());
            assert_eq!(
                fact.selection().state_argument_contract,
                AggregateStateArgumentContract::ValueRootNullabilityIndependent
            );
            expected.u32(2);
            expected.value_type(fact.selection().intermediate_type.value_type());
            expected.text(fact.selection().state_format.as_str());
            assert_eq!(fact.canonical_bytes(), expected.finish());
            assert_eq!(call.binding_signature, fact.canonical_bytes());
        }
    }

    #[test]
    fn aggregate_binding_excludes_filter_and_retains_distinct_call_addresses() {
        let calls = facts(
            "SELECT sum(id) AS a, sum(amount) FILTER (WHERE region IS NOT NULL) AS b FROM orders WHERE amount IS NOT NULL",
        );
        assert_eq!(calls.aggregates()[0].output_ordinal(), Some(0));
        assert_eq!(calls.aggregates()[1].output_ordinal(), Some(1));
        assert_eq!(
            calls.aggregates()[0].overload_id(),
            calls.aggregates()[1].overload_id()
        );
        assert_eq!(calls.aggregates()[0].argument_types().len(), 1);
        assert_eq!(calls.aggregates()[1].argument_types().len(), 1);
        assert_eq!(
            calls.aggregates()[0].selection().state_format,
            calls.aggregates()[1].selection().state_format
        );
        let without_filter = facts("SELECT sum(amount) AS a FROM orders");
        assert_eq!(
            calls.aggregates()[1].canonical_bytes(),
            without_filter.aggregates()[0].canonical_bytes()
        );
        assert!(paths(&calls.relation_occurrences()[0]).contains(&(vec!["region"], false)));
    }

    /// The refresh contract names each base relation by the occurrence id the
    /// CREATE documents mint, and it can only do that because both are the
    /// same walk over the same query. Neither side derives its order from the
    /// other, so nothing but this test would notice if one of them changed.
    ///
    /// A fact recorded against occurrence 1 at CREATE and read at occurrence 1
    /// during refresh has to be the same relation, or the refresh reads one
    /// table's pin against another table's rows.
    #[test]
    fn relation_mark_lineage_tracks_the_user_expression_and_comparison_inputs() {
        use SqlMvUseLocation as Location;
        let proof = facts(
            "SELECT CASE WHEN amount > 0 THEN ARRAY[id] IN (SELECT ARRAY[id] FROM east) ELSE false END AS matched FROM orders WHERE id > 0",
        );
        let uses = proof.field_uses();
        for location in [
            Location::Output(0),
            Location::Filter,
            Location::ScalarProbe(0),
            Location::RelationMarkPredicate(0),
        ] {
            assert!(
                uses.iter()
                    .any(|item| item.query_path.is_empty() && item.location == location),
                "{location:?}"
            );
        }
        assert!(uses.iter().any(
            |item| item.query_path == [SqlMvQueryPathStep::ScalarSubquery(0)]
                && item.location == Location::Output(0)
        ));
        assert_eq!(uses.len(), 5);
    }

    #[test]
    fn persistence_and_refresh_agree_on_relation_occurrences() {
        for sql in [
            "SELECT id, amount FROM orders",
            "SELECT l.region, r.amount FROM orders l JOIN east r ON l.id = r.id",
            "SELECT region, sum(amount) AS total FROM orders GROUP BY region",
            "SELECT id, amount FROM east UNION ALL SELECT id, amount FROM west UNION ALL SELECT \
             id, amount FROM central",
            "SELECT k, sum(v) AS total FROM (SELECT id AS k, amount AS v FROM east UNION ALL \
             SELECT id AS k, amount AS v FROM west) u GROUP BY k",
            "SELECT region, sum(amount) AS total FROM orders GROUP BY region UNION ALL SELECT \
             region, sum(amount) AS total FROM west GROUP BY region",
        ] {
            let input = input(sql);
            let documents = input.create_persistence_facts().expect("persistence facts");
            let refresh = input
                .refresh_contract(&crate::compiler::SqlCompileControl::unbounded())
                .expect("refresh contract");

            let documented = documents
                .relation_occurrences()
                .iter()
                .map(|occurrence| {
                    (
                        occurrence.occurrence_id(),
                        format!(
                            "{}.{}.{}",
                            occurrence.catalog(),
                            occurrence.namespace(),
                            occurrence.relation()
                        ),
                    )
                })
                .collect::<Vec<_>>();
            let planned = refresh
                .base_refs
                .iter()
                .map(|base| (base.occurrence_id, base.table.fqn()))
                .collect::<Vec<_>>();

            assert_eq!(documented, planned, "{sql}");
        }
    }

    #[test]
    fn repeated_unaliased_union_occurrences_are_never_coalesced_by_fqn() {
        let facts = facts("SELECT id FROM orders UNION ALL SELECT id FROM orders");

        assert_eq!(facts.relation_occurrences().len(), 2);
        let first = &facts.relation_occurrences()[0];
        let second = &facts.relation_occurrences()[1];
        assert_eq!(first.catalog(), second.catalog());
        assert_eq!(first.namespace(), second.namespace());
        assert_eq!(first.relation(), second.relation());
        assert_eq!(first.qualifier(), "orders");
        assert_eq!(second.qualifier(), "orders");
        assert_ne!(first.occurrence_id().get(), second.occurrence_id().get());
        assert_eq!(refs(&facts.outputs()[0]), vec![(0, 0, "id"), (1, 0, "id")]);
    }
}
