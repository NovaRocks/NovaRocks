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

use novarocks_connector_types::ConnectorRowMutationEffect as MergeEffect;
use novarocks_sql::column_value_type::ColumnValueType;
use novarocks_sql::planning::dml::DmlMergeClause;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
#[cfg(test)]
use std::sync::Mutex;

use arrow::datatypes::DataType;

use crate::kernel::DmlExecutionKernel;
use crate::planning::WriteBindings;
use crate::write_session::ConnectorWriteSession;
use novarocks_connector_api::connector::{
    ConnectorRowMutationStrategy as Strategy, keyed_dml::KeyedChange,
};
use novarocks_query::admitted_query_context::QueryExecutionContext;
use novarocks_query::preparation::write_sink::{
    admit_session_connector_write_target, dml_write_plan_input_for_admitted_target,
};
use novarocks_sql::planning::dml::{
    DmlChangeStreamCompileRequest, DmlChangeStreamKind, DmlChangeStreamRoute, DmlMatchColumn,
    DmlMatchLayout, DmlPreExpandKeyedAssert, DmlWriteSinkMode,
    dml_change_stream_optimizer_settings,
};
use novarocks_sql::planning::query_execution::FrozenConnectorScanIdentity;
use novarocks_sql::semantic::ObjectName;
use novarocks_sql_parser::{SYNTHETIC, ast, build};

#[allow(
    dead_code,
    reason = "Retained for staged query-execution DML recovery and connector wiring."
)]
fn deletion_vector_input_request() -> novarocks_connector_api::connector::ConnectorWriteInputRequest
{
    use novarocks_connector_api::connector::ConnectorWriteInputRequest;
    use novarocks_connector_types::ConnectorWriteFieldRequest;

    ConnectorWriteInputRequest::DeletionVector {
        identity_fields: vec![
            ConnectorWriteFieldRequest::new(arrow::datatypes::Field::new(
                novarocks_sql::planning::dml::ICEBERG_FILE_PATH_COLUMN,
                DataType::Utf8,
                false,
            )),
            ConnectorWriteFieldRequest::new(arrow::datatypes::Field::new(
                novarocks_sql::planning::dml::ICEBERG_ROW_POSITION_COLUMN,
                DataType::Int64,
                false,
            )),
        ],
        // The Iceberg Connector derives frozen partition-source fields from
        // the exact admitted metadata. SQL never reconstructs them.
        partition_source_fields: Vec::new(),
    }
}

/// Logical change-stream branches remain a mutation-kernel decision. SQL owns
/// their physical layout binding and the Iceberg connector owns terminal
/// handles and aggregate report routing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DmlRowMutationEffectSet {
    #[allow(
        dead_code,
        reason = "Retained for staged query-execution DML recovery and connector wiring."
    )]
    UpdateMor,
    Merge {
        matched_update: bool,
        matched_delete: bool,
        not_matched_insert: bool,
    },
}

/// Connector-signed row-mutation admission retained before stage.
///
/// It is pure: signing it decides the physical strategy and the base/written
/// versions this statement runs against, and nothing external happens until the
/// statement opens its write session.
#[derive(Clone)]
pub struct DmlChangeStreamPreparations {
    _write: novarocks_connector_api::connector::ConnectorWrite,
    preparation: novarocks_connector_api::connector::ConnectorRowMutationPreparation,
    match_observation: Option<novarocks_connector_api::connector::ConnectorTableMetadata>,
}

impl DmlChangeStreamPreparations {
    fn prepare(
        target: &crate::write_target::ConnectorWriteTargetBinding,
        target_ref: &str,
        effect_set: DmlRowMutationEffectSet,
        changes: &[KeyedChange],
        context: novarocks_connector_api::connector::ConnectorRequestContext,
        operation_id: novarocks_connector_types::ConnectorWriteOperationId,
    ) -> Result<Self, crate::dml::error::DmlExecutionError> {
        use novarocks_connector_api::connector::ConnectorRowMutationIntent;

        let intent = match effect_set {
            DmlRowMutationEffectSet::UpdateMor => ConnectorRowMutationIntent::Update,
            DmlRowMutationEffectSet::Merge { .. } => ConnectorRowMutationIntent::Merge {
                effects: effect_set.effects(),
            },
        };
        let (lease, preparation) =
            target.prepare_changes(target_ref, operation_id, intent, context, changes)?;
        Ok(Self::from_signed(lease, preparation, target.metadata()))
    }

    /// Wrap a preparation this statement already obtained.
    ///
    /// A statement signs exactly one row-mutation preparation. Callers that read
    /// the strategy off it during admission reuse that same value here rather
    /// than asking the connector again, so one statement never carries two base
    /// versions or two digests.
    fn from_signed(
        lease: novarocks_connector_api::connector::ConnectorWrite,
        preparation: novarocks_connector_api::connector::ConnectorRowMutationPreparation,
        observation: &novarocks_connector_api::connector::ConnectorTableMetadata,
    ) -> Self {
        let match_observation = matches!(
            preparation.strategy(),
            Strategy::MergeOnRead | Strategy::PrimaryKey
        )
        .then(|| observation.clone());
        Self {
            _write: lease,
            preparation,
            match_observation,
        }
    }
}

impl DmlRowMutationEffectSet {
    fn effects(self) -> Vec<novarocks_connector_types::ConnectorRowMutationEffect> {
        use novarocks_connector_types::ConnectorRowMutationEffect;

        match self {
            Self::UpdateMor => vec![ConnectorRowMutationEffect::Replace],
            Self::Merge {
                matched_update,
                matched_delete,
                not_matched_insert,
            } => {
                let mut effects = Vec::with_capacity(3);
                if matched_update || matched_delete {
                    effects.push(ConnectorRowMutationEffect::Delete);
                }
                if matched_update {
                    effects.push(ConnectorRowMutationEffect::Replace);
                }
                if not_matched_insert {
                    effects.push(ConnectorRowMutationEffect::Insert);
                }
                effects
            }
        }
    }
}

/// The connector signs the locator, optional lineage pair and source partition.
#[derive(Clone)]
enum MutationIdentity {
    Keys(Vec<String>),
    Position,
    Lineage,
}

impl MutationIdentity {
    fn from_preparation(
        signed: &novarocks_connector_api::connector::ConnectorRowMutationPreparation,
    ) -> Result<Self, String> {
        if signed.strategy() == Strategy::PrimaryKey {
            return Ok(Self::Keys(
                signed
                    .match_contract()
                    .identity_fields()
                    .iter()
                    .map(|k| k.field().name().clone())
                    .collect(),
            ));
        }
        Self::from_contract(signed.match_contract())
    }
    fn from_contract(
        signed: &novarocks_connector_api::connector::ConnectorMutationMatchContract,
    ) -> Result<Self, String> {
        let names = signed
            .identity_fields()
            .iter()
            .map(|f| f.field().name().as_str())
            .collect::<Vec<_>>();
        match names.as_slice() {
            ["_file", "_pos", "_spec_id", "_partition"] => Ok(Self::Position),
            [
                "_file",
                "_pos",
                "_row_id",
                "_last_updated_sequence_number",
                "_spec_id",
                "_partition",
            ] => Ok(Self::Lineage),
            _ => Err(format!("Unsupported Iceberg mutation identity {names:?}")),
        }
    }

    fn project(
        &self,
        mut item: impl FnMut(&str, &str) -> Result<ast::SelectItem, String>,
    ) -> Result<(Vec<ast::SelectItem>, DmlMatchLayout), String> {
        let mut projection = Vec::new();
        let mut push = |name: &str| -> Result<usize, String> {
            let ordinal = projection.len();
            projection.push(item(name, &format!("__nr{name}"))?);
            Ok(ordinal)
        };
        if let Self::Keys(keys) = self {
            for name in keys {
                projection.push(item(name, name)?);
            }
            return Ok((
                projection,
                DmlMatchLayout {
                    file: 0,
                    position: 0,
                    row_id: None,
                    file_metadata: None,
                    action: None,
                    columns: Vec::new(),
                },
            ));
        }
        let file = push("_file")?;
        let position = push("_pos")?;
        let row_id = if matches!(self, Self::Lineage) {
            let id = push("_row_id")?;
            push("_last_updated_sequence_number")?;
            Some(id)
        } else {
            None
        };
        let file_metadata = Some([push("_spec_id")?, push("_partition")?]);
        Ok((
            projection,
            DmlMatchLayout {
                file,
                position,
                row_id,
                file_metadata,
                action: None,
                columns: Vec::new(),
            },
        ))
    }
}

fn project_target_values(
    projection: &mut Vec<ast::SelectItem>,
    layout: &mut DmlMatchLayout,
    target_columns: &[novarocks_catalog_types::schema::ColumnDef],
    mut old: impl FnMut(&str) -> Result<ast::Expr, String>,
    updates: Vec<(ast::Ident, ast::Expr)>,
    inserts: Vec<(ast::Ident, ast::Expr)>,
) -> Result<(), String> {
    for column in target_columns {
        layout.columns.push(DmlMatchColumn {
            before: projection.len(),
            update: None,
            insert: None,
        });
        projection.push(build::item(
            old(&column.name)?,
            Some(build::ident(&column.name, true)),
        ));
    }
    for (insert, values) in [(false, updates), (true, inserts)] {
        for (column, expr) in values {
            let target = target_columns
                .iter()
                .position(|c| c.name == column.value)
                .ok_or_else(|| format!("Unknown mutation target column {}", column.value))?;
            let binding = &mut layout.columns[target];
            let prefix = if insert {
                binding.insert = Some(projection.len());
                "__nr_ins_"
            } else {
                binding.update = Some(projection.len());
                "__nr_new_"
            };
            projection.push(build::item(
                expr,
                Some(build::ident_at(
                    format!("{prefix}{}", column.value),
                    false,
                    column.span,
                )),
            ));
        }
    }
    Ok(())
}

fn mor_change_stream_input_request(
    target_columns: &[novarocks_catalog_types::schema::ColumnDef],
    signed: &novarocks_connector_api::connector::ConnectorMutationMatchContract,
) -> Result<novarocks_connector_api::connector::ConnectorWriteInputRequest, String> {
    use novarocks_connector_api::connector::ConnectorWriteInputRequest;
    use novarocks_connector_types::ConnectorWriteFieldRequest;
    use novarocks_sql::planning::dml::{ICEBERG_FILE_PATH_COLUMN, ICEBERG_ROW_POSITION_COLUMN};

    use novarocks_scalar_types::FunctionValueType;
    let field =
        |name: &str, value: FunctionValueType| -> Result<ConnectorWriteFieldRequest, String> {
            ConnectorWriteFieldRequest::try_new_typed(
                arrow::datatypes::Field::new(name, value.data_type().clone(), value.nullable()),
                value,
            )
            .map_err(|error| error.to_string())
        };
    if signed.after_fields().len() != target_columns.len() {
        return Err("MOR write input width differs from its original signed target".into());
    }
    let mut data_fields = target_columns
        .iter()
        .zip(signed.after_fields())
        .map(|(column, signed)| {
            let input = signed
                .execution_type()
                .ok_or_else(|| "MOR target lacks its complete write input".to_string())?;
            if column.name != *signed.field().name()
                || column
                    .declared_value_type()
                    .map_err(|error| error.to_string())?
                    != *input
            {
                return Err("MOR write input differs from its original signed target".into());
            }
            let request =
                ConnectorWriteFieldRequest::try_new_typed(signed.field().clone(), input.clone())
                    .map_err(|error| error.to_string())?;
            match signed.storage_type() {
                Some(storage) => request
                    .with_storage_type(storage.clone())
                    .map_err(|error| error.to_string()),
                None => Ok(request),
            }
        })
        .collect::<Result<Vec<_>, String>>()?;
    if matches!(
        MutationIdentity::from_contract(signed)?,
        MutationIdentity::Lineage
    ) {
        for source in &signed.identity_fields()[2..4] {
            let value = source
                .execution_type()
                .ok_or("MOR lineage lacks its signed type")?;
            data_fields.push(field(source.field().name(), value.clone())?);
        }
    }
    Ok(ConnectorWriteInputRequest::RowLineage {
        data_fields,
        row_identity_fields: vec![
            field(
                ICEBERG_FILE_PATH_COLUMN,
                FunctionValueType::new(DataType::Utf8, false),
            )?,
            field(
                ICEBERG_ROW_POSITION_COLUMN,
                FunctionValueType::new(DataType::Int64, false),
            )?,
        ],
    })
}

/// One logical write target of a row-mutation session paired with the routing
/// facts the connector signed for it.
pub type ChangeStreamRoutedTarget<'a> = (
    &'a novarocks_connector_api::connector::write_stack::ConnectorWriteTargetPlan,
    &'a novarocks_connector_api::connector::write_stack::ConnectorWriteRouteFacts,
);

/// The router's branches, in the order their write target ordinals put them.
///
/// Two facts are established here rather than assumed by the caller. A
/// row-mutation session routes every branch, so a branch that arrived without
/// routing facts is a contract violation and fails closed instead of being
/// defaulted into one. And the branch order *is* the write target order, so the
/// branches are sorted by their sealed ordinal rather than taken in whatever
/// order the connector happened to hand them over -- the router gives branch `i`
/// the writer holding ordinal `i`, so a permuted list would silently feed one
/// branch another branch's rows.
fn change_stream_routed_targets(
    write_session: &ConnectorWriteSession,
) -> Result<Vec<ChangeStreamRoutedTarget<'_>>, String> {
    routed_write_targets(write_session.targets())
}

pub fn routed_write_targets(
    targets: &[novarocks_connector_api::connector::write_stack::ConnectorWriteTargetPlan],
) -> Result<Vec<ChangeStreamRoutedTarget<'_>>, String> {
    let mut routed = Vec::new();
    for target in targets {
        if let Some(group) = target.position_materialization() {
            routed.extend(group.routes().iter().map(|route| (target, route)));
        } else {
            let route = target.route().ok_or_else(|| {
                format!(
                    "row-mutation write target {} carries no connector routing facts",
                    target.ordinal().get()
                )
            })?;
            routed.push((target, route));
        }
    }
    routed.sort_by_key(|(target, _)| target.ordinal());
    Ok(routed)
}

pub fn signed_change_stream_route(
    target: &novarocks_connector_api::connector::write_stack::ConnectorWriteTargetPlan,
    route: &novarocks_connector_api::connector::write_stack::ConnectorWriteRouteFacts,
    sink: novarocks_sql::planning::dml::DmlWritePlanInput,
) -> DmlChangeStreamRoute {
    let sink = match target.position_materialization() {
        Some(group) => sink.with_position_materialization(group.clone()),
        None => sink,
    };
    DmlChangeStreamRoute {
        route_id: route.route_id(),
        write_target_ordinal: target.ordinal(),
        accepted_effects: route.accepted_effects().to_vec(),
        input_ordinals: route.input_ordinals().to_vec(),
        requirements: route.requirements().clone(),
        sink,
    }
}

pub fn bind_change_stream_routes(
    target: &novarocks_catalog::resolver::ResolvedTableTarget,
    write_session: &ConnectorWriteSession,
    write_planning_pin: &novarocks_connector_api::connector::ConnectorControlPlanningPin,
    table_bindings: &WriteBindings,
) -> Result<
    (
        Vec<DmlChangeStreamRoute>,
        Vec<novarocks_sql::planning::dml::DmlChangeStreamStatisticsTarget>,
    ),
    String,
> {
    use novarocks_connector_types::ConnectorWriteInputShape;
    let routed_targets = change_stream_routed_targets(write_session)?;
    let mut routes = Vec::with_capacity(routed_targets.len());
    let mut statistics_targets = Vec::with_capacity(routed_targets.len());
    let mut last_sink: Option<(
        novarocks_connector_types::WriteTargetOrdinal,
        novarocks_sql::planning::dml::DmlWritePlanInput,
    )> = None;
    for (write_target, route) in routed_targets {
        if let Some((ordinal, sink)) = &last_sink
            && *ordinal == write_target.ordinal()
        {
            routes.push(signed_change_stream_route(
                write_target,
                route,
                sink.clone(),
            ));
            continue;
        }
        let target_binding = admit_session_connector_write_target(
            table_bindings,
            FrozenConnectorScanIdentity::new(
                target.catalog.clone(),
                target.namespace.clone(),
                target.table.clone(),
            ),
            write_target,
            write_planning_pin.clone(),
        )?;
        let mode = match write_target.input() {
            ConnectorWriteInputShape::Data { .. } => DmlWriteSinkMode::Data,
            ConnectorWriteInputShape::RowLineage { .. } => DmlWriteSinkMode::RowLineageData,
            ConnectorWriteInputShape::PositionDelete { .. } => DmlWriteSinkMode::PositionDeletes,
            ConnectorWriteInputShape::DeletionVector { .. } => DmlWriteSinkMode::DeletionVectors,
            ConnectorWriteInputShape::EqualityDelete { .. } => DmlWriteSinkMode::EqualityDeletes,
        };
        let sink = dml_write_plan_input_for_admitted_target(
            table_bindings,
            target_binding,
            mode,
            novarocks_sql::planning::dml::ConnectorWriteInputBinding::RootOutputByOrdinal,
        )
        .map_err(|error| format!("build row-mutation route sink: {error}"))?;

        routes.push(signed_change_stream_route(
            write_target,
            route,
            sink.clone(),
        ));
        last_sink = Some((write_target.ordinal(), sink));
        statistics_targets.push(
            novarocks_sql::planning::dml::DmlChangeStreamStatisticsTarget {
                write_target_ordinal: write_target.ordinal(),
                requirements: write_session
                    .statistics_requirements(write_target.ordinal())
                    .map_err(|error| error.to_string())?
                    .to_vec(),
            },
        );
    }
    Ok((routes, statistics_targets))
}

fn finish_change_stream_write(
    state: &DmlExecutionKernel,
    completion: novarocks_sql::planning::dml::DmlChangeStreamCompletion,
    facts: Vec<novarocks_sql::compiler::ConnectorReadFact>,
    access: novarocks_query::preparation::FinalPlanRuntimeAccess<
        novarocks_query::preparation::attempt_access::FrozenConnectorReadAccess,
    >,
    write_session: &Arc<ConnectorWriteSession>,
    query_options: Option<novarocks_execution_types::query_options::QueryOptions>,
    completion_control: &novarocks_sql::compiler::SqlCompileControl,
    statement: &novarocks_query::preparation::physical_encoding::StatementEncoding,
) -> Result<crate::compiler::PreparedDmlWriteAssembly, crate::dml::error::DmlExecutionError> {
    let targets = novarocks_sql::planning::dml::DmlFinalizedWriteTargetSet::try_new(
        write_session
            .targets()
            .iter()
            .map(|target| {
                Ok(novarocks_sql::planning::dml::DmlFinalizedWriteTarget {
                    ordinal: target.ordinal(),
                    handle: write_session
                        .writer_payload(target.ordinal())
                        .map_err(|error| error.to_string())?,
                })
            })
            .collect::<Result<Vec<_>, String>>()?,
    )?;
    let reads = novarocks_sql::planning::dml::DmlFinalizedConnectorReadSet::try_new(facts)?;
    let version = novarocks_query::preparation::physical_encoding::mint_plan_version();
    let finalized = completion.finish(version, reads, targets, completion_control)?;
    let (plan, _) = finalized.into_parts();
    let candidate = novarocks_query::preparation::CompletedPhysicalPlanCandidate::for_sql_program(
        plan,
        completion_control,
    )
    .and_then(|candidate| {
        candidate.freeze_root_output(novarocks_result_types::FrozenRootOutput::InternalFacts(
            novarocks_result_types::InternalResultDomain::PreparedWriteCommitV1,
        ))
    })
    .map_err(crate::dml::error::DmlExecutionError::from_completion)?;
    let paired = novarocks_query::preparation::CompletedPlanWithAccess::try_pair(candidate, access)
        .map_err(|(error, _returned)| error.to_string())?;
    let encoded = novarocks_query::preparation::physical_encoding::encode_completed_plan(
        paired,
        state.static_plan_carrier(),
        Some(
            &novarocks_query::preparation::physical_encoding::WriteTargetFacts {
                session: write_session.as_ref(),
            },
        ),
        completion_control,
        statement,
    )?;
    Ok(crate::compiler::PreparedDmlWriteAssembly::new(
        encoded,
        version,
        query_options,
        Arc::clone(write_session),
    )?)
}

/// Admitted syntax is the sole mutation input.
#[derive(Clone, Debug)]
pub struct PreparedUpdateStatement {
    /// A keyed DELETE shares the single-target predicate producer with UPDATE.
    pub(crate) delete: bool,
    pub table: super::mutation::RowMutationTarget,
    pub alias: Option<novarocks_sql_parser::ast::Ident>,
    pub assignments: Vec<PreparedMutationAssignment>,
    pub source: Option<PreparedMutationSource>,
    pub selection: Option<novarocks_sql_parser::ast::Expr>,
}
#[derive(Clone, Debug)]
pub struct PreparedMergeStatement {
    pub table: super::mutation::RowMutationTarget,
    pub target_alias: Option<novarocks_sql_parser::ast::Ident>,
    pub source: ast::Relation,
    pub on: novarocks_sql_parser::ast::Expr,
    pub clauses: Vec<PreparedMergeClause>,
}
#[derive(Clone, Debug)]
pub struct PreparedMutationAssignment {
    pub column: String,
    pub column_span: novarocks_sql_parser::Span,
    pub value: novarocks_sql_parser::ast::Expr,
}
#[derive(Clone, Debug)]
pub enum PreparedMutationSource {
    Table {
        span: novarocks_sql_parser::Span,
        name: ObjectName,
        alias: Option<novarocks_sql_parser::ast::Ident>,
    },
    Query {
        query: Box<novarocks_sql_parser::ast::Query>,
        alias: Option<novarocks_sql_parser::ast::Ident>,
    },
}
#[derive(Clone, Debug)]
pub struct PreparedMergeClause {
    pub span: novarocks_sql_parser::Span,
    pub predicate: Option<novarocks_sql_parser::ast::Expr>,
    pub action: PreparedMergeAction,
}
#[derive(Clone, Debug)]
pub enum PreparedMergeAction {
    Insert(PreparedMergeNotMatchedAction),
    Update {
        assignments: Vec<PreparedMutationAssignment>,
    },
    Delete,
}
#[derive(Clone, Debug)]
pub struct PreparedMergeNotMatchedAction {
    pub columns: Vec<ast::Ident>,
    pub values: Vec<novarocks_sql_parser::ast::Expr>,
}

pub struct PreparedUpdateMutation {
    pub stmt: PreparedUpdateStatement,
    pub current_catalog: Option<String>,
    pub target: novarocks_catalog::resolver::ResolvedTableTarget,
    pub target_columns: Vec<novarocks_catalog_types::schema::ColumnDef>,
    pub target_ref: String,
    /// The one exact connector generation admitted with this statement.
    pub planning_pin: novarocks_connector_api::connector::ConnectorControlPlanningPin,
    /// The one write lease this statement will use, derived once here.
    ///
    /// `derive_write_lease` mints a fresh fence cell on every call, so deriving
    /// it again inside staging would fence a lease that nothing later commits
    /// through. Deriving once at preparation lets the coordinator establish the
    /// external fence before any writer is dispatched, and staging reuses the
    /// same authority.
    pub write: novarocks_connector_api::connector::ConnectorWrite,
    pub mor_preparations: Option<DmlChangeStreamPreparations>,
    /// The physical route the connector signed for this statement. Kept as the
    /// neutral strategy rather than re-encoded into the connector's own write-mode
    /// enum, so nothing downstream re-decides it.
    pub mode: novarocks_connector_api::connector::ConnectorRowMutationStrategy,
    pub execution: QueryExecutionContext,
    pub connector_context: novarocks_connector_api::connector::ConnectorRequestContext,
}

pub struct PreparedMergeMutation {
    pub stmt: PreparedMergeStatement,
    pub target: novarocks_catalog::resolver::ResolvedTableTarget,
    pub target_columns: Vec<novarocks_catalog_types::schema::ColumnDef>,
    pub target_ref: String,
    /// See [`PreparedUpdateMutation::mode`].
    pub table_write_mode: novarocks_connector_api::connector::ConnectorRowMutationStrategy,
    /// The one exact connector generation admitted with this statement.
    pub planning_pin: novarocks_connector_api::connector::ConnectorControlPlanningPin,
    /// The one write lease this statement will use, derived once here.
    ///
    /// `derive_write_lease` mints a fresh fence cell on every call, so deriving
    /// it again inside staging would fence a lease that nothing later commits
    /// through. Deriving once at preparation lets the coordinator establish the
    /// external fence before any writer is dispatched, and staging reuses the
    /// same authority.
    pub write: novarocks_connector_api::connector::ConnectorWrite,
    pub mor_preparations: Option<DmlChangeStreamPreparations>,
    pub execution: QueryExecutionContext,
    pub connector_context: novarocks_connector_api::connector::ConnectorRequestContext,
}

pub(super) fn resolve_update_target(
    state: &DmlExecutionKernel,
    stmt: &PreparedUpdateStatement,
    current_catalog: Option<&str>,
    current_database: &str,
) -> Result<
    (novarocks_catalog::resolver::ResolvedTableTarget, String),
    novarocks_catalog::resolver::TargetResolutionError,
> {
    let (table_name, target_ref) = stmt
        .table
        .table_and_reference()
        .map_err(novarocks_catalog::resolver::TargetResolutionError::from)?;
    let target = novarocks_catalog::resolver::resolve_existing_table_target(
        state,
        table_name,
        current_catalog,
        current_database,
    )?;

    Ok((target, target_ref.to_owned()))
}

fn finish_update_mutation_preparation(
    stmt: &PreparedUpdateStatement,
    current_catalog: Option<&str>,
    target: novarocks_catalog::resolver::ResolvedTableTarget,
    target_ref: String,
    target_binding: crate::write_target::ConnectorWriteTargetBinding,
    execution: &QueryExecutionContext,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    operation_id: novarocks_connector_types::ConnectorWriteOperationId,
) -> Result<PreparedUpdateMutation, crate::dml::error::DmlExecutionError> {
    let planning_pin = target_binding.planning_pin().clone();
    // Validate assignments against the Connector's exact target declaration.
    // Partition columns are ordinary target values: the signed strategy keeps
    // old-file deletion separate from partitioning the replacement after-image.
    // Branch/format and transform admission stay with the Connector.
    // The physical strategy is whatever the connector signs for this table state.
    let strategy_operation_id = operation_id;
    let target_columns = target_binding.dml_target_columns()?;
    let assignments = validate_update_assignments(&stmt.assignments, &target_columns)
        .map_err(crate::dml::error::DmlExecutionError::Analyze)?;
    use novarocks_connector_api::connector::ConnectorRowMutationIntent as Intent;
    let (strategy_lease, strategy_preparation) = target_binding.prepare_changes(
        &target_ref,
        strategy_operation_id,
        if stmt.delete {
            Intent::Delete
        } else {
            Intent::Update
        },
        connector_context.clone(),
        &[if stmt.delete {
            KeyedChange::Delete
        } else {
            KeyedChange::Update(assignments)
        }],
    )?;
    // UPDATE consumes the Connector's signed merge-on-read route.
    let mode = match strategy_preparation.strategy() {
        strategy @ (Strategy::MergeOnRead | Strategy::PrimaryKey) => strategy,
        other => {
            return Err(
                format!("UPDATE cannot be served by row-mutation strategy {other:?}").into(),
            );
        }
    };

    let signed_preparations = DmlChangeStreamPreparations::from_signed(
        strategy_lease,
        strategy_preparation,
        target_binding.metadata(),
    );
    // Retain the exact preparation that signed the original strategy and base.
    let mor_preparations = Some(signed_preparations);
    let write = planning_pin
        .derive_write_lease()
        .map_err(|error| format!("derive UPDATE write lease: {error}"))?;
    Ok(PreparedUpdateMutation {
        stmt: stmt.clone(),
        current_catalog: current_catalog.map(str::to_string),
        target,
        target_columns,
        target_ref,
        planning_pin,
        write,
        mor_preparations,
        mode,
        execution: execution.clone(),
        connector_context: connector_context.clone(),
    })
}

/// Resolve and validate MERGE without materializing source rows, registering a
/// cohort, or creating a staging artifact. It retains one exact planning pin
/// for every later read or writer admission.
pub(super) fn resolve_merge_target(
    state: &DmlExecutionKernel,
    stmt: &PreparedMergeStatement,
    current_catalog: Option<&str>,
    current_database: &str,
) -> Result<
    (novarocks_catalog::resolver::ResolvedTableTarget, String),
    novarocks_catalog::resolver::TargetResolutionError,
> {
    let (table_name, target_ref) = stmt
        .table
        .table_and_reference()
        .map_err(novarocks_catalog::resolver::TargetResolutionError::from)?;
    let target = novarocks_catalog::resolver::resolve_existing_table_target(
        state,
        table_name,
        current_catalog,
        current_database,
    )?;
    Ok((target, target_ref.to_owned()))
}

fn merge_effect_set(stmt: &PreparedMergeStatement) -> DmlRowMutationEffectSet {
    DmlRowMutationEffectSet::Merge {
        matched_update: stmt
            .clauses
            .iter()
            .any(|c| matches!(c.action, PreparedMergeAction::Update { .. })),
        matched_delete: stmt
            .clauses
            .iter()
            .any(|c| matches!(c.action, PreparedMergeAction::Delete)),
        not_matched_insert: stmt
            .clauses
            .iter()
            .any(|c| matches!(c.action, PreparedMergeAction::Insert(_))),
    }
}

fn merge_changes(
    stmt: &PreparedMergeStatement,
    columns: &[novarocks_catalog_types::schema::ColumnDef],
) -> Result<Vec<KeyedChange>, crate::dml::error::DmlExecutionError> {
    stmt.clauses
        .iter()
        .map(|clause| {
            Ok(match &clause.action {
                PreparedMergeAction::Insert(_) => KeyedChange::Insert,
                PreparedMergeAction::Delete => KeyedChange::Delete,
                PreparedMergeAction::Update { assignments } => KeyedChange::Update(
                    validate_update_assignments(assignments, columns)
                        .map_err(crate::dml::error::DmlExecutionError::Analyze)?,
                ),
            })
        })
        .collect()
}

fn finish_merge_mutation_preparation(
    stmt: &PreparedMergeStatement,
    target: novarocks_catalog::resolver::ResolvedTableTarget,
    target_ref: String,
    target_binding: crate::write_target::ConnectorWriteTargetBinding,
    execution: &QueryExecutionContext,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    operation_id: novarocks_connector_types::ConnectorWriteOperationId,
) -> Result<PreparedMergeMutation, crate::dml::error::DmlExecutionError> {
    let planning_pin = target_binding.planning_pin().clone();
    // The clause composition is a statement fact. The Connector consumes this
    // exact effect set when admitting the merge-on-read mutation.
    let target_columns = target_binding.dml_target_columns()?;
    let changes = merge_changes(stmt, &target_columns)?;
    let effect_set = merge_effect_set(stmt);
    let preparations = DmlChangeStreamPreparations::prepare(
        &target_binding,
        &target_ref,
        effect_set,
        &changes,
        connector_context.clone(),
        operation_id,
    )?;
    // MERGE consumes the same signed merge-on-read route as UPDATE.
    let table_write_mode = match preparations.preparation.strategy() {
        strategy @ (Strategy::MergeOnRead | Strategy::PrimaryKey) => strategy,
        other => {
            return Err(
                format!("MERGE cannot be served by row-mutation strategy {other:?}").into(),
            );
        }
    };
    let mor_preparations = Some(preparations);
    let write = planning_pin
        .derive_write_lease()
        .map_err(|error| format!("derive MERGE write lease: {error}"))?;
    Ok(PreparedMergeMutation {
        stmt: stmt.clone(),
        target,
        target_columns,
        target_ref,
        table_write_mode,
        planning_pin,
        write,
        mor_preparations,
        execution: execution.clone(),
        connector_context: connector_context.clone(),
    })
}

fn generated_name(parts: &[&str], quoted: bool) -> Result<ast::ObjectName, String> {
    build::object_name(
        parts
            .iter()
            .map(|part| build::ident(*part, quoted))
            .collect(),
    )
    .map_err(|error| error.to_string())
}

fn mutation_target_relation(
    target: &novarocks_catalog::resolver::ResolvedTableTarget,
    alias: ast::Ident,
    target_ref: &str,
) -> Result<ast::Relation, String> {
    let version = (target_ref != "main").then(|| ast::QueryPeriod {
        range_type: ast::QueryPeriodRangeType::Version,
        start: None,
        end: Some(ast::AstBox::new(build::string(target_ref))),
        span: SYNTHETIC,
    });
    Ok(build::alias(
        build::table(
            generated_name(&[&target.catalog, &target.namespace, &target.table], true)?,
            version,
            None,
        ),
        alias,
        None,
    ))
}

fn mutation_source_table_name(
    resolved: &novarocks_catalog_types::naming::TableIdentity,
    target: &novarocks_catalog::resolver::ResolvedTableTarget,
) -> Result<ast::ObjectName, String> {
    let parts = if resolved.catalog != target.catalog {
        vec![
            resolved.catalog.as_str(),
            resolved.namespace.as_str(),
            resolved.table.as_str(),
        ]
    } else if resolved.namespace != target.namespace {
        vec![resolved.namespace.as_str(), resolved.table.as_str()]
    } else {
        vec![resolved.table.as_str()]
    };
    generated_name(&parts, false)
}

fn mutation_source_relation(
    source: &PreparedMutationSource,
    current_catalog: Option<&str>,
    target: &novarocks_catalog::resolver::ResolvedTableTarget,
) -> Result<ast::Relation, String> {
    match source {
        PreparedMutationSource::Table { name, span, alias } => {
            let resolved = novarocks_catalog_types::naming::resolve_catalog_table_name(
                &name.parts,
                current_catalog,
                &target.namespace,
            )?;
            let mut name = mutation_source_table_name(&resolved, target)?;
            name.span = *span;
            let relation = build::table(name, None, None);
            Ok(match alias {
                Some(alias) => build::alias(
                    relation,
                    build::ident_at(&alias.value, false, alias.span),
                    None,
                ),
                None => relation,
            })
        }
        PreparedMutationSource::Query { query, alias } => {
            let alias = alias
                .as_ref()
                .ok_or_else(|| "MERGE/UPDATE subquery source requires an alias".to_owned())?;
            Ok(build::alias(
                build::derived(query.as_ref().clone()),
                build::ident_at(&alias.value, false, alias.span),
                None,
            ))
        }
    }
}

fn update_assignment_projection(
    assignments: &[PreparedMutationAssignment],
    target_columns: &[novarocks_catalog_types::schema::ColumnDef],
) -> Result<Vec<(ast::Ident, ast::Expr)>, String> {
    assignments
        .iter()
        .map(|assignment| {
            let column = target_columns
                .iter()
                .find(|column| column.name.eq_ignore_ascii_case(&assignment.column))
                .ok_or_else(|| {
                    format!(
                        "UPDATE assignment references unknown target column `{}`",
                        assignment.column
                    )
                })?;
            Ok((
                build::ident_at(&column.name, false, assignment.column_span),
                assignment.value.clone(),
            ))
        })
        .collect()
}

fn build_update_match_query(
    target: ast::Relation,
    target_alias: ast::Ident,
    source: Option<ast::Relation>,
    assignments: Vec<(ast::Ident, ast::Expr)>,
    selection: Option<ast::Expr>,
    target_columns: &[novarocks_catalog_types::schema::ColumnDef],
    identity: MutationIdentity,
) -> Result<(ast::Query, DmlMatchLayout), String> {
    let (mut projection, mut layout) = identity.project(|name, alias| {
        Ok(build::item(
            build::column(target_alias.clone(), build::ident(name, false)),
            Some(build::ident(alias, false)),
        ))
    })?;
    project_target_values(
        &mut projection,
        &mut layout,
        target_columns,
        |name| {
            Ok(build::column(
                target_alias.clone(),
                build::ident(name, true),
            ))
        },
        assignments,
        Vec::new(),
    )?;
    let mut from = target;
    if let Some(source) = source {
        from = build::join(
            from,
            novarocks_sql_parser::ast::JoinType::Cross,
            source,
            None,
        );
    }
    let select = build::select(projection, Some(from), selection, None)
        .map_err(|error| error.to_string())?;
    Ok((
        build::query(ast::SetExpr::Select(
            novarocks_sql_parser::ast::AstBox::new(select),
        )),
        layout,
    ))
}

fn build_update_mor_producer(
    target: &novarocks_catalog::resolver::ResolvedTableTarget,
    stmt: &PreparedUpdateStatement,
    current_catalog: Option<&str>,
    target_columns: &[novarocks_catalog_types::schema::ColumnDef],
    target_ref: &str,
    identity: MutationIdentity,
) -> Result<
    (
        ast::Query,
        DmlChangeStreamKind,
        Option<DmlPreExpandKeyedAssert>,
    ),
    String,
> {
    let alias = stmt
        .alias
        .clone()
        .unwrap_or_else(|| build::ident("__nr_t", false));
    let alias = build::ident_at(alias.value, false, alias.span);
    let (query, layout) = build_update_match_query(
        mutation_target_relation(target, alias.clone(), target_ref)?,
        alias,
        stmt.source
            .as_ref()
            .map(|source| mutation_source_relation(source, current_catalog, target))
            .transpose()?,
        update_assignment_projection(&stmt.assignments, target_columns)?,
        stmt.selection.clone(),
        target_columns,
        identity.clone(),
    )?;
    if let MutationIdentity::Keys(keys) = identity {
        let effect = if stmt.delete {
            MergeEffect::Delete
        } else {
            MergeEffect::Replace
        };
        let clause = DmlMergeClause {
            effect,
            values: Vec::new(),
        };
        return Ok((
            query,
            DmlChangeStreamKind::Keyed {
                layout,
                target_columns: target_columns.to_vec(),
                keys: keys.len(),
                clauses: vec![clause],
            },
            None,
        ));
    }
    let keys = vec![
        (layout.file, "_file".into()),
        (layout.position, "_pos".into()),
    ];
    Ok((
        query,
        DmlChangeStreamKind::Update {
            layout,
            target_columns: target_columns.to_vec(),
        },
        Some(DmlPreExpandKeyedAssert {
            partition_key_count: None,
            declared_violation: Some(
                novarocks_failure_types::sql_reason::UPDATE_TARGET_ROW_MULTIPLE_MATCHES,
            ),
            applicability_output_ordinal: None,
            key_columns: keys,
            message_prefix: "MOR UPDATE matched target row".into(),
        }),
    ))
}

struct MergeProjection {
    predicate: Option<ast::Expr>,
    effect: MergeEffect,
    values: Vec<(usize, ast::Expr)>,
}

// Design: ADR-0458 (docs/adr/ADR-0458-route-ordered-merge-actions-by-target-position.md)
fn build_merge_match_query(
    target: ast::Relation,
    target_alias: ast::Ident,
    source: ast::Relation,
    on: ast::Expr,
    target_columns: &[novarocks_catalog_types::schema::ColumnDef],
    clauses: Vec<MergeProjection>,
    identity: MutationIdentity,
) -> Result<(ast::Query, DmlMatchLayout, Vec<DmlMergeClause>), String> {
    let locator = match &identity {
        MutationIdentity::Keys(names) => names.first().ok_or("Missing primary key")?.as_str(),
        _ => "_file",
    };
    let qualify = |name: &str| build::column(target_alias.clone(), build::ident(name, true));
    let nullable = |name: &str| {
        build::case_when(
            vec![(build::is_null(qualify(locator), true), qualify(name))],
            Some(build::null()),
        )
        .map_err(|error| error.to_string())
    };
    // Zero represents an ON match without an applicable WHEN. All other
    // values identify the actual WHEN occurrence, even for equal effects.
    let mut choices = Vec::with_capacity(clauses.len());
    for (index, clause) in clauses.iter().enumerate() {
        let ordinal = i64::try_from(index + 1).map_err(|_| "MERGE clause ordinal overflow")?;
        let matched = clause.effect != MergeEffect::Insert;
        let guard = build::is_null(qualify(locator), matched);
        let condition = match &clause.predicate {
            Some(predicate) => {
                build::and_all(vec![guard, predicate.clone()]).expect("two predicates")
            }
            None => guard,
        };
        choices.push((condition, build::integer(ordinal)));
    }
    let action = build::case_when(choices, Some(build::integer(0))).map_err(|e| e.to_string())?;
    // The LEFT JOIN already null-extends the file locator and partition.
    // A CASE normalizes strings, including strings nested in the partition
    // tuple, to views. The delete route needs the original storage offsets.
    let (mut projection, mut layout) = identity.project(|name, alias| {
        let expr = if matches!(name, "_file" | "_partition")
            || matches!(&identity, MutationIdentity::Keys(_))
        {
            qualify(name)
        } else {
            nullable(name)?
        };
        Ok(build::item(expr, Some(build::ident(alias, false))))
    })?;
    layout.action = Some(projection.len());
    projection.push(build::item(
        action,
        Some(build::ident("__nr_merge_clause", false)),
    ));
    project_target_values(
        &mut projection,
        &mut layout,
        target_columns,
        nullable,
        Vec::new(),
        Vec::new(),
    )?;
    let mut bindings = Vec::with_capacity(clauses.len());
    for clause in clauses {
        let mut values = Vec::with_capacity(clause.values.len());
        let prefix = if clause.effect == MergeEffect::Insert {
            "__nr_ins_"
        } else {
            "__nr_new_"
        };
        for (target, value) in clause.values {
            let label = format!("{prefix}{}", target_columns[target].name);
            values.push((target, projection.len()));
            projection.push(build::item(value, Some(build::ident(label, false))));
        }
        bindings.push(DmlMergeClause {
            effect: clause.effect,
            values,
        });
    }
    let from = build::join(source, novarocks_sql_parser::ast::JoinType::Left, target, {
        let expression = on;
        Some(novarocks_sql_parser::ast::JoinCriteria::On(
            novarocks_sql_parser::ast::JoinOn {
                span: expression.span(),
                expression,
            },
        ))
    });
    let select =
        build::select(projection, Some(from), None, None).map_err(|error| error.to_string())?;
    Ok((
        build::query(ast::SetExpr::Select(
            novarocks_sql_parser::ast::AstBox::new(select),
        )),
        layout,
        bindings,
    ))
}

fn build_merge_mor_producer(
    target: &novarocks_catalog::resolver::ResolvedTableTarget,
    stmt: &PreparedMergeStatement,
    target_columns: &[novarocks_catalog_types::schema::ColumnDef],
    target_ref: &str,
    identity: MutationIdentity,
) -> Result<
    (
        ast::Query,
        DmlChangeStreamKind,
        Option<DmlPreExpandKeyedAssert>,
    ),
    crate::dml::error::DmlExecutionError,
> {
    let alias = stmt
        .target_alias
        .clone()
        .unwrap_or_else(|| build::ident(&target.table, true));
    let mut clauses = Vec::with_capacity(stmt.clauses.len());
    for clause in &stmt.clauses {
        let (effect, values) = match &clause.action {
            PreparedMergeAction::Delete => (MergeEffect::Delete, Vec::new()),
            PreparedMergeAction::Update { assignments } => {
                let values = validate_update_assignments(assignments, target_columns)
                    .map_err(crate::dml::error::DmlExecutionError::Analyze)?
                    .into_iter()
                    .zip(assignments)
                    .map(|(target, assignment)| (target, assignment.value.clone()))
                    .collect();
                (MergeEffect::Replace, values)
            }
            PreparedMergeAction::Insert(action) => {
                let columns = resolve_merge_insert_columns(action, clause.span, target_columns)
                    .map_err(crate::dml::error::DmlExecutionError::Analyze)?;
                let mut values = Vec::with_capacity(columns.len());
                for (target, index) in columns.into_iter().enumerate() {
                    let column = &target_columns[target];
                    let value = match index {
                        Some(i) => action.values[i].clone(),
                        None if column.write_default.is_some() => {
                            crate::dml::insert::omitted_insert_expr_at(column, clause.span)
                                .map_err(|error| error.to_string())?
                        }
                        // Required columns are checked on selected rows by the writer.
                        None => build::null(),
                    };
                    values.push((target, value));
                }
                (MergeEffect::Insert, values)
            }
        };
        clauses.push(MergeProjection {
            predicate: clause.predicate.clone(),
            effect,
            values,
        });
    }
    let (query, layout, clauses) = build_merge_match_query(
        mutation_target_relation(target, alias.clone(), target_ref)?,
        alias,
        stmt.source.clone(),
        stmt.on.clone(),
        target_columns,
        clauses,
        identity.clone(),
    )?;
    if let MutationIdentity::Keys(keys) = identity {
        let width = keys.len();
        let mut columns = keys.into_iter().enumerate().collect::<Vec<_>>();
        columns.push((
            layout.action.ok_or("MERGE lost its clause ordinal")?,
            "__nr_merge_clause".into(),
        ));
        let assertion = DmlPreExpandKeyedAssert {
            partition_key_count: Some(width),
            declared_violation: Some(
                novarocks_failure_types::sql_reason::MERGE_TARGET_ROW_MULTIPLE_MATCHES,
            ),
            applicability_output_ordinal: None,
            key_columns: columns,
            message_prefix: "MERGE matched target row".into(),
        };
        return Ok((
            query,
            DmlChangeStreamKind::Keyed {
                layout,
                target_columns: target_columns.to_vec(),
                keys: width,
                clauses,
            },
            Some(assertion),
        ));
    }
    let assertion = mor_merge_pre_expand_assertion(&layout)?;
    let ast::SetExpr::Select(select) = query.body.as_ref() else {
        unreachable!()
    };
    let primary = (clauses
        .iter()
        .filter(|c| c.effect != MergeEffect::Insert)
        .count()
        > 1)
    .then_some(select.projection.len());
    Ok((
        query,
        DmlChangeStreamKind::Merge {
            layout,
            target_columns: target_columns.to_vec(),
            clauses,
            primary,
        },
        Some(assertion),
    ))
}

fn validate_update_assignments(
    assignments: &[PreparedMutationAssignment],
    target_columns: &[novarocks_catalog_types::schema::ColumnDef],
) -> Result<Vec<usize>, novarocks_sql::analyze_error::AnalyzeError> {
    resolve_assignment_columns(
        "UPDATE",
        assignments
            .iter()
            .map(|assignment| (assignment.column.as_str(), assignment.column_span)),
        target_columns,
    )
}

// Return target ordinals in SQL order. Names can recur across different
// WHEN clauses, so the duplicate set belongs to one assignment list.
fn resolve_assignment_columns<'a>(
    operation: &str,
    names: impl Iterator<Item = (&'a str, novarocks_sql_parser::Span)>,
    target_columns: &[novarocks_catalog_types::schema::ColumnDef],
) -> Result<Vec<usize>, novarocks_sql::analyze_error::AnalyzeError> {
    use novarocks_sql::analyze_error::AnalyzeError;
    let targets = target_columns
        .iter()
        .enumerate()
        .map(|(index, column)| (column.name.to_ascii_lowercase(), index))
        .collect::<HashMap<_, _>>();
    let mut seen = HashSet::new();
    names
        .map(|(column, span)| {
            let name = column.to_ascii_lowercase();
            if !targets.contains_key(&name)
                && matches!(
                    name.as_str(),
                    "_row_id" | "_last_updated_sequence_number" | "_file" | "_pos"
                )
            {
                return Err(AnalyzeError::unsupported_expression(
                    format!(
                        "{operation} cannot assign reserved Iceberg metadata column `{column}`"
                    ),
                    span,
                ));
            }
            let Some(&index) = targets.get(&name) else {
                return Err(AnalyzeError::unknown_column(
                    format!("{operation} assignment references unknown target column `{column}`"),
                    span,
                ));
            };
            if !seen.insert(index) {
                return Err(AnalyzeError::invalid_argument(
                    format!("{operation} assignment lists target column `{column}` more than once"),
                    span,
                ));
            }
            Ok(index)
        })
        .collect()
}

fn resolve_merge_insert_columns(
    action: &PreparedMergeNotMatchedAction,
    clause: novarocks_sql_parser::Span,
    target_columns: &[novarocks_catalog_types::schema::ColumnDef],
) -> Result<Vec<Option<usize>>, novarocks_sql::analyze_error::AnalyzeError> {
    if action.columns.is_empty() {
        if action.values.len() != target_columns.len() {
            return Err(
                novarocks_sql::analyze_error::AnalyzeError::invalid_argument(
                    format!(
                        "MERGE WHEN NOT MATCHED INSERT VALUES count {} does not match target column count {}",
                        action.values.len(),
                        target_columns.len()
                    ),
                    clause,
                ),
            );
        }
        return Ok((0..target_columns.len()).map(Some).collect());
    }
    let indices = resolve_assignment_columns(
        "MERGE INSERT",
        action
            .columns
            .iter()
            .map(|column| (column.value.as_str(), column.span)),
        target_columns,
    )?;
    let mut by_target = vec![None; target_columns.len()];
    for (value, target) in indices.into_iter().enumerate() {
        by_target[target] = Some(value);
    }
    Ok(by_target)
}

/// Every matched target row participates, including rows for which no WHEN
/// clause applies. Unmatched INSERT rows keep their actual NULL target locator.
// Design: ADR-0219 (docs/adr/ADR-0219-iceberg-v3-lineage-and-planned-duplicate-match-errors.md)
fn mor_merge_pre_expand_assertion(
    layout: &DmlMatchLayout,
) -> Result<DmlPreExpandKeyedAssert, String> {
    Ok(DmlPreExpandKeyedAssert {
        partition_key_count: Some(2),
        declared_violation: Some(
            novarocks_failure_types::sql_reason::MERGE_TARGET_ROW_MULTIPLE_MATCHES,
        ),
        applicability_output_ordinal: None,
        key_columns: vec![
            (layout.file, "_file".into()),
            (layout.position, "_pos".into()),
            (
                layout.action.ok_or("MERGE lost its selected action")?,
                "__nr_merge_clause".into(),
            ),
        ],
        message_prefix: "MOR MERGE matched target row".to_string(),
    })
}

mod prepared_merge_description;
pub use prepared_merge_description::describe_merge;

mod mutation_description;
pub use mutation_description::describe_update;

#[cfg(test)]
mod tests;

#[path = "mutation_async.rs"]
mod async_preparation;
pub use async_preparation::{
    PreparedChange, PreparedMorMutationWrite, PreparedMutationFacts, RoutedMutationWrite,
    compile_routed_mutation_write, prepare_mutation_facts_async,
};
